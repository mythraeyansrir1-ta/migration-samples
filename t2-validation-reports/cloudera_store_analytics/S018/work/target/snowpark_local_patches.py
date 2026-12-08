"""Snowflake functions that Snowpark local testing does not implement, with Snowflake's semantics.

Written by cld2snp. `apply()` registers each patch only when local testing has no implementation of its own
(a newer snowflake-snowpark-python wins), plus null-safe versions of `abs` and `date_trunc`, which fail on a
NULL in local testing. It is called by tests/conftest.py in local mode and by cld2snp's T1 runner; live
Snowflake sessions never use it.

Semantics follow Snowflake: ROUND is half away from zero, TRIM removes blanks, DAYOFWEEK is 0 = Sunday,
DIV0 / DIV0NULL return 0, NULLIFZERO returns NULL, ADD_MONTHS keeps month ends, MONTHS_BETWEEN is whole on the
same day of the month or two month ends and otherwise counts a month as 31 days (time of day included, 6
decimals), WIDTH_BUCKET returns 0 / num_buckets + 1 outside the range. HASH is deterministic but its values are NOT Snowflake's: never assert a
concrete hash value in a test - assert what follows from it (a stable sample, a split ratio, equal keys).

It also fixes engine faults (each only where the installed version has it): mocked functions such as IFF and
SUBSTRING put their results on the wrong rows after an order_by, a filter or a join; equality on DATE columns
holding NULLs raised (np.isnan); FLOAT op NUMBER raised (float + Decimal); a NULL carried as NaN failed a cast to
NUMBER; negating a column holding NULL raised (-None); plus NaN sorting, empty filters, Decimal in VARIANT and
nullability on write. SPLIT and the FLATTEN table function (join_table_function / DataFrame.flatten) are
emulated row by row; LAG/LEAD with no row at the offset anywhere keep the lagged type; a cast of an exact number to
NUMBER(p,s) rounds exactly, half away from zero (it went through a float).
"""
from __future__ import annotations

import calendar
import datetime as _dt
import hashlib
import math
import re
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Callable, List

_APPLIED = False


try:
    import pandas as _pandas

    _NA = (_pandas.NA, _pandas.NaT)
except ImportError:                  # pragma: no cover - snowpark local testing needs pandas
    _NA = ()


def _null(v: Any) -> bool:
    return v is None or any(v is x for x in _NA) or (isinstance(v, float) and math.isnan(v))


def apply() -> List[str]:
    """Register the patches (idempotent). Returns the names patched."""
    global _APPLIED
    if _APPLIED:
        return []
    try:
        from snowflake.snowpark.mock import ColumnEmulator, ColumnType, patch
        from snowflake.snowpark.mock._functions import MockedFunctionRegistry
        from snowflake.snowpark.types import (BooleanType, DateType, DecimalType, DoubleType, LongType,
                                              StringType, TimestampType)
    except ImportError:              # an old or a future snowpark without the mock API: nothing to patch
        return []
    _APPLIED = True
    registry = MockedFunctionRegistry.get_or_create()
    done: List[str] = []

    def missing(name: str) -> bool:
        try:
            return registry.get_function(name) is None
        except Exception:            # noqa: BLE001
            return True

    def reg(name: str, override: bool = False) -> Callable:
        def deco(fn: Callable) -> Callable:
            if override or missing(name):
                patch(name)(fn)
                done.append(name)
            return fn
        return deco

    def col(values: List[Any], like: Any, datatype: Any = None) -> Any:
        out = ColumnEmulator(data=values, index=like.index, dtype=object)
        out.sf_type = ColumnType(datatype, True) if datatype is not None else like.sf_type
        return out

    def vals(arg: Any, n: int) -> List[Any]:
        """A column argument row by row; a literal (scalar or 1-row column) repeated."""
        if isinstance(arg, ColumnEmulator):
            data = list(arg)
            return data if len(data) == n else (data[:1] * n if data else [None] * n)
        return [arg] * n

    def rowwise(fn: Callable, first: Any, *rest: Any, datatype: Any = None, null_in_null_out: bool = True) -> Any:
        """fn over the rows of the column arguments; the longest column gives the rows and the index (a
        literal argument may arrive as a one-row column), the first argument the default type."""
        args = (first,) + rest
        like = max((a for a in args if isinstance(a, ColumnEmulator)), key=len)
        n = len(like)
        out = []
        for row in zip(*[vals(a, n) for a in args]):
            out.append(None if null_in_null_out and any(_null(v) for v in row) else fn(*row))
        res = col(out, like, datatype)
        if datatype is None and isinstance(first, ColumnEmulator):
            res.sf_type = first.sf_type
        return res

    def scalar(arg: Any, default: Any = None) -> Any:
        if arg is None:
            return default
        if isinstance(arg, ColumnEmulator):
            return arg.iloc[0] if len(arg) else default
        return arg

    # ---- strings
    def _trim(how: str) -> Callable:
        def impl(expr, trim_string=None):
            chars = scalar(trim_string, " ")
            return rowwise(lambda v: getattr(str(v), how)(chars), expr)
        return impl

    reg("trim")(_trim("strip"))
    reg("ltrim")(_trim("lstrip"))
    reg("rtrim")(_trim("rstrip"))

    @reg("replace")
    def _replace(subject, pattern, replacement=None):
        return rowwise(lambda s, p, r: str(s).replace(str(p), "" if _null(r) else str(r)), subject, pattern,
                       replacement if replacement is not None else "", datatype=StringType())

    @reg("regexp_replace")
    def _regexp_replace(subject, pattern, replacement=None, position=None, occurrence=None, parameters=None):
        flags = re.I if "i" in str(scalar(parameters, "c")) else 0
        occ = int(scalar(occurrence, 0) or 0)
        pos = int(scalar(position, 1) or 1)

        def one(s, p, r):
            s, r = str(s), re.sub(r"\\(\d)", r"\\g<\1>", "" if _null(r) else str(r))
            return s[:pos - 1] + re.sub(str(p), r, s[pos - 1:], count=occ if occ <= 1 else 0, flags=flags)
        return rowwise(one, subject, pattern, replacement if replacement is not None else "", datatype=StringType())

    @reg("repeat")
    def _repeat(expr, n):
        return rowwise(lambda s, k: str(s) * max(0, int(k)), expr, n, datatype=StringType())

    def _pad(left: bool) -> Callable:
        def impl(base, length, pad=None):
            def one(s, k, p):
                s, k, p = str(s), int(k), " " if _null(p) else str(p)
                if len(s) >= k or not p:
                    return s[:k]
                fill = (p * (k // len(p) + 1))[:k - len(s)]
                return fill + s if left else s + fill
            return rowwise(one, base, length, pad if pad is not None else " ", datatype=StringType())
        return impl

    reg("lpad")(_pad(True))
    reg("rpad")(_pad(False))

    @reg("right")
    def _right(expr, length):
        return rowwise(lambda s, k: str(s)[-int(k):] if int(k) > 0 else "", expr, length, datatype=StringType())

    @reg("left")
    def _left(expr, length):
        return rowwise(lambda s, k: str(s)[:max(0, int(k))], expr, length, datatype=StringType())

    @reg("md5")
    def _md5(expr):
        return rowwise(lambda s: hashlib.md5(str(s).encode()).hexdigest(), expr, datatype=StringType())

    @reg("sha2")
    def _sha2(expr, digest_size=None):
        bits = int(scalar(digest_size, 256) or 256)
        return rowwise(lambda s: hashlib.new(f"sha{bits}", str(s).encode()).hexdigest(), expr, datatype=StringType())

    @reg("hash")
    def _hash(*exprs):
        # deterministic signed 64-bit value; NULL arguments hash too (as Snowflake's HASH does)
        def one(*row):
            h = hashlib.blake2b(repr(tuple(None if _null(v) else v for v in row)).encode(), digest_size=8).digest()
            return int.from_bytes(h, "big", signed=True)
        return rowwise(one, exprs[0], *exprs[1:], datatype=LongType(), null_in_null_out=False)

    # ---- numbers
    @reg("round")
    def _round(expr, scale=None):
        s = int(scalar(scale, 0) or 0)
        q = Decimal(1).scaleb(-s)

        def one(v):
            d = Decimal(str(v)).quantize(q, rounding=ROUND_HALF_UP)
            return float(d) if isinstance(v, float) else (int(d) if isinstance(v, int) and s <= 0 else d)
        return rowwise(one, expr)

    def _floor_ceil(fn: Callable) -> Callable:
        def impl(expr, scale=None):
            s = int(scalar(scale, 0) or 0)

            def one(v):
                r = fn(Decimal(str(v)).scaleb(s)) if s else fn(v)
                r = Decimal(r).scaleb(-s) if s else r
                return float(r) if isinstance(v, float) else (int(r) if not s else r)
            is_float = isinstance(getattr(expr.sf_type, "datatype", None), DoubleType)
            return rowwise(one, expr, datatype=None if (is_float or s) else LongType())
        return impl

    reg("floor")(_floor_ceil(math.floor))
    reg("ceil")(_floor_ceil(math.ceil))

    @reg("sign")
    def _sign(expr):
        return rowwise(lambda v: (v > 0) - (v < 0), expr, datatype=LongType())

    @reg("exp")
    def _exp(expr):
        return rowwise(lambda v: math.exp(float(v)), expr, datatype=DoubleType())

    @reg("log")
    def _log(base, expr):
        return rowwise(lambda v, b: math.log(float(v), float(b)), expr, base, datatype=DoubleType())

    @reg("abs", override=True)
    def _abs(expr):
        return rowwise(abs, expr)

    def _div(on_zero_null: bool, null_divisor_zero: bool) -> Callable:
        def impl(dividend, divisor):
            n = len(dividend)
            out = []
            for a, b in zip(list(dividend), vals(divisor, n)):
                if _null(a):
                    out.append(None)
                elif _null(b):
                    out.append(0 if null_divisor_zero else None)
                elif b == 0:
                    out.append(None if on_zero_null else 0)
                else:
                    out.append(a / b)
            return col(out, dividend, DoubleType())
        return impl

    reg("div0")(_div(on_zero_null=False, null_divisor_zero=False))
    reg("div0null")(_div(on_zero_null=False, null_divisor_zero=True))

    @reg("nullifzero")
    def _nullifzero(expr):
        return rowwise(lambda v: None if v == 0 else v, expr)

    @reg("zeroifnull")
    def _zeroifnull(expr):
        out = col([0 if _null(v) else v for v in expr], expr)
        out.sf_type = ColumnType(expr.sf_type.datatype, False)
        return out

    @reg("nullif")
    def _nullif(expr1, expr2):
        return col([None if (not _null(a) and a == b) else a for a, b in zip(list(expr1), vals(expr2, len(expr1)))],
                   expr1)

    @reg("width_bucket")
    def _width_bucket(expr, min_value, max_value, num_buckets):
        def one(v, lo, hi, k):
            v, lo, hi, k = float(v), float(lo), float(hi), int(k)
            if v < lo:
                return 0
            if v >= hi:
                return k + 1
            return int(math.floor((v - lo) / (hi - lo) * k)) + 1
        return rowwise(one, expr, min_value, max_value, num_buckets, datatype=LongType())

    # ---- dates
    def _part(fn: Callable) -> Callable:
        def impl(expr):
            return rowwise(fn, expr, datatype=LongType())
        return impl

    reg("year")(_part(lambda d: d.year))
    reg("month")(_part(lambda d: d.month))
    reg("quarter")(_part(lambda d: (d.month - 1) // 3 + 1))
    reg("dayofmonth")(_part(lambda d: d.day))
    reg("dayofyear")(_part(lambda d: d.timetuple().tm_yday))
    reg("dayofweek")(_part(lambda d: (d.weekday() + 1) % 7))       # 0 = Sunday .. 6 = Saturday

    def _add_months(d, n):
        n = int(n)
        y, m = divmod(d.month - 1 + n, 12)
        y, m = d.year + y, m + 1
        last_src = calendar.monthrange(d.year, d.month)[1]
        last_dst = calendar.monthrange(y, m)[1]
        day = last_dst if d.day == last_src else min(d.day, last_dst)
        return d.replace(year=y, month=m, day=day)

    @reg("add_months")
    def _add_months_impl(expr, months):
        return rowwise(_add_months, expr, months)

    @reg("last_day")
    def _last_day(expr, part=None):
        p = str(scalar(part, "month") or "month").lower()

        def one(d):
            if p.startswith("year"):
                return d.replace(month=12, day=31)
            if p.startswith("week"):
                return d + _dt.timedelta(days=6 - d.weekday())
            return d.replace(day=calendar.monthrange(d.year, d.month)[1])
        return rowwise(one, expr, datatype=DateType())

    def _months_between(d1, d2):
        # Snowflake: a whole number when both dates fall on the same day of the month or both on the last day of
        # their months; otherwise the day (and time of day) difference counts against a 31-day month
        def month_end(d):
            return d.day == calendar.monthrange(d.year, d.month)[1]

        d1, d2 = (_dt.datetime.fromisoformat(d) if isinstance(d, str) else d for d in (d1, d2))
        months = (d1.year - d2.year) * 12 + (d1.month - d2.month)
        if d1.day == d2.day or (month_end(d1) and month_end(d2)):
            return Decimal(months).quantize(Decimal("0.000001"))

        def seconds(d):
            return (d.hour * 3600 + d.minute * 60 + d.second + d.microsecond / 1e6) if isinstance(d, _dt.datetime) else 0

        frac = Decimal(d1.day - d2.day) / 31 + Decimal(repr(seconds(d1) - seconds(d2))) / (31 * 86400)
        return (Decimal(months) + frac).quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)

    @reg("months_between")
    def _months_between_impl(date1, date2):
        return rowwise(_months_between, date1, date2, datatype=DecimalType(38, 6))

    original_trunc = None
    try:
        original_trunc = registry.get_function("date_trunc")
    except Exception:                # noqa: BLE001
        pass

    @reg("date_trunc", override=True)
    def _date_trunc(part, expr):
        p = str(scalar(part, "day")).lower().rstrip("s")

        def one(d):
            is_ts = isinstance(d, _dt.datetime)
            base = d if is_ts else _dt.datetime(d.year, d.month, d.day)
            if p in ("year", "y", "yy", "yyyy"):
                r = base.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
            elif p in ("quarter", "q"):
                r = base.replace(month=(base.month - 1) // 3 * 3 + 1, day=1, hour=0, minute=0, second=0, microsecond=0)
            elif p in ("month", "mm", "mon"):
                r = base.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            elif p in ("week", "w", "wk"):
                r = (base - _dt.timedelta(days=base.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
            elif p in ("day", "d", "dd"):
                r = base.replace(hour=0, minute=0, second=0, microsecond=0)
            elif p in ("hour", "h", "hh"):
                r = base.replace(minute=0, second=0, microsecond=0)
            elif p in ("minute", "mi", "m"):
                r = base.replace(second=0, microsecond=0)
            elif p in ("second", "sec"):
                r = base.replace(microsecond=0)
            else:
                raise ValueError(f"date_trunc part {part!r} is not emulated")
            return r if is_ts else r.date()
        first = expr
        dtype = getattr(first.sf_type, "datatype", None)
        return rowwise(one, first, datatype=dtype if isinstance(dtype, (DateType, TimestampType)) else None)

    # ---- engine quirks (only where the snowpark version has them)
    try:
        from snowflake.snowpark.mock import _util as _mock_util

        if hasattr(_mock_util, "array_custom_comparator") and \
                not getattr(_mock_util.array_custom_comparator, "_cld2snp", False):
            _cmp = _mock_util.array_custom_comparator

            def _null_safe_cmp(ascend, null_first, a, b):
                # a NULL that became NaN in a string column sorts as a NULL, as in Snowflake
                a = (a[0], None) if _null(a[1]) else a
                b = (b[0], None) if _null(b[1]) else b
                return _cmp(ascend, null_first, a, b)

            _null_safe_cmp._cld2snp = True
            _mock_util.array_custom_comparator = _null_safe_cmp
            done.append("<sort with NaN>")
    except Exception:                # noqa: BLE001
        pass
    try:
        import pandas as _pd
        from snowflake.snowpark.mock._snowflake_data_type import TableEmulator

        if not getattr(TableEmulator.__getitem__, "_cld2snp", False):
            _getitem = TableEmulator.__getitem__

            def _safe_getitem(self, key):
                # filtering an EMPTY table with an empty object mask returned a table with no columns
                if isinstance(key, _pd.Series) and len(key) == 0 and len(self) == 0:
                    return self.iloc[0:0]
                return _getitem(self, key)

            _safe_getitem._cld2snp = True
            TableEmulator.__getitem__ = _safe_getitem
            done.append("<empty filter>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # A VARIANT value (e.g. the result of a CASE over NUMBER columns) holding a Decimal: local testing's JSON
        # encoder raises "Decimal is not JSON serializable"; Snowflake stores it as a number.
        import snowflake.snowpark.mock as _mock

        enc = getattr(_mock, "NumpyEncoder", None)
        if enc is not None and not getattr(enc.default, "_cld2snp", False):
            _default = enc.default

            def _decimal_default(self, o):
                if isinstance(o, Decimal):
                    return int(o) if o == o.to_integral_value() and o.as_tuple().exponent >= 0 else float(o)
                if isinstance(o, (_dt.date, _dt.datetime)):
                    return o.isoformat()
                return _default(self, o)

            _decimal_default._cld2snp = True
            enc.default = _decimal_default
            done.append("<decimal in variant>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # Local testing tracks nullability through joins wrongly (the right side of a LEFT JOIN keeps its
        # source's NOT NULL), then refuses to write the result: "NULL result in a non-nullable column" - also
        # for cache_result()'s temp table. Snowflake only enforces NOT NULL declared on an existing target table,
        # so the check is kept for an APPEND into a table whose column is declared NOT NULL, and relaxed otherwise.
        from snowflake.snowpark.mock import _connection as _mc

        _registry_cls = _mc.MockServerConnection.TabularEntityRegistry
        if not getattr(_registry_cls.write_table, "_cld2snp", False):
            _write_table = _registry_cls.write_table

            def _nullable_write_table(self, name, table, mode, column_names=None):
                try:
                    existing = None
                    if str(getattr(mode, "value", mode)).lower() == "append":
                        qn = _mc.get_fully_qualified_name(name, self.conn._get_current_parameter("schema"),
                                                          self.conn._get_current_parameter("database"))
                        existing = self.table_registry.get(qn)
                    for i, c in enumerate(table.columns):
                        st = table.sf_types.get(c)
                        if st is None or st.nullable or not table[c].isnull().any():
                            continue
                        declared = existing.sf_types.get(c) if existing is not None else None
                        if declared is not None and not declared.nullable:
                            continue                     # a real NOT NULL target column: let it raise
                        table.sf_types[c] = ColumnType(st.datatype, True)
                        by_index = getattr(table, "sf_types_by_col_index", None)
                        if isinstance(by_index, dict) and i in by_index:
                            by_index[i] = ColumnType(by_index[i].datatype, True)
                except Exception:        # noqa: BLE001 - never hide the original write behaviour
                    pass
                return _write_table(self, name, table, mode, column_names)

            _nullable_write_table._cld2snp = True
            _registry_cls.write_table = _nullable_write_table
            done.append("<nullability on write>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # Many mocked functions (iff, substring, ...) build their result with a fresh 0..n-1 row index. After an
        # order_by, a filter or a join the input's index is not 0..n-1, so pandas paired the values with the wrong
        # rows: F.iff(cond, a, b) after order_by gave each row another row's result. When every column argument
        # carries the input's own (non-default) index, call the function on 0..n-1 and put the input's index back
        # on its result. A function that keeps the index gives the same result either way.
        import pandas as _pd2
        from snowflake.snowpark.mock._functions import MockedFunction as _MF

        if not getattr(_MF.__call__, "_cld2snp", False):
            _mf_call = _MF.__call__

            def _row_order_safe_call(self, *args, input_data=None, row_number=None, **kwargs):
                if input_data is None or self._pass_row_index or self._pass_column_index or self._pass_input_data:
                    return _mf_call(self, *args, input_data=input_data, row_number=row_number, **kwargs)
                idx = getattr(input_data, "index", None)
                # full-length column arguments must all carry the input's index; a literal may be a 1-row column
                cols = [a for a in list(args) + list(kwargs.values()) if isinstance(a, ColumnEmulator)]
                full = [c for c in cols if idx is not None and len(c) == len(idx) and len(idx) > 1]
                if idx is None or not full or isinstance(idx, _pd2.RangeIndex) and idx.start == 0 and idx.step == 1 \
                        or not all(c.index.equals(idx) for c in full) \
                        or any(len(c) not in (1, len(idx)) for c in cols):
                    return _mf_call(self, *args, input_data=input_data, row_number=row_number, **kwargs)

                def plain(a):
                    if not isinstance(a, ColumnEmulator):
                        return a
                    b = a.reset_index(drop=True)
                    b.sf_type = a.sf_type
                    return b

                plain_input = input_data.reset_index(drop=True)
                res = _mf_call(self, *[plain(a) for a in args], input_data=plain_input, row_number=row_number,
                               **{k: plain(v) for k, v in kwargs.items()})
                if isinstance(res, ColumnEmulator) and len(res) == len(idx):
                    sf_type = getattr(res, "sf_type", None)
                    res.index = idx
                    res.sf_type = sf_type
                return res

            _row_order_safe_call._cld2snp = True
            _MF.__call__ = _row_order_safe_call
            done.append("<function row order>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # SUBSTRING built its result without the input's row index: after an order_by (or a filter) every value
        # landed on another row - e.g. substring(sha2(key), 1, 16) gave each row another row's hash. Snowflake
        # semantics: 1-based; a start of 0 counts as 1; a negative start counts from the end; no length = to the end.
        from snowflake.snowpark.mock import _functions as _mf

        if not getattr(getattr(_mf, "mock_substring", None), "_cld2snp", False):
            def _substring(base_expr, start_expr, length_expr=None):
                n = len(base_expr)

                def one(s, start, length):
                    if _null(s) or _null(start) or (length is not None and _null(length)):
                        return None
                    s, start = str(s), int(start)
                    b = max(len(s) + start, 0) if start < 0 else max(start - 1, 0)
                    if length is None:
                        return s[b:]
                    return "" if int(length) <= 0 else s[b:b + int(length)]

                out = [one(s, st, ln) for s, st, ln in zip(list(base_expr), vals(start_expr, n),
                                                            vals(length_expr, n) if length_expr is not None
                                                            else [None] * n)]
                return col(out, base_expr, StringType())

            _substring._cld2snp = True
            patch("substring")(_substring)
            patch("substr")(_substring)
            _mf.mock_substring = _substring
            done.append("<substring row order>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # Equality on a DATE/TIMESTAMP/string column holding a NULL ran np.isnan on every value and raised
        # "ufunc 'isnan' not supported for the input types". A value that is not a number is never NaN: on that
        # error only, the expression is evaluated again with a NaN test that says so (numpy is restored after).
        import numpy as _np
        from snowflake.snowpark.mock import _plan as _mp

        if hasattr(_mp, "calculate_expression") and not getattr(_mp.calculate_expression, "_cld2snp", False):
            _calc = _mp.calculate_expression
            _isnan = _np.isnan

            def _safe_isnan(x, *args, **kwargs):
                try:
                    return _isnan(x, *args, **kwargs)
                except TypeError:
                    if _np.ndim(x) == 0:
                        return False
                    return _np.array([isinstance(v, float) and math.isnan(v) for v in _np.ravel(x)],
                                     dtype=bool).reshape(_np.shape(x))

            def _calc_isnan_safe(*args, **kwargs):
                try:
                    return _calc(*args, **kwargs)
                except TypeError as exc:
                    if "ufunc 'isnan'" not in str(exc) or _np.isnan is not _isnan:
                        raise
                    _np.isnan = _safe_isnan
                    try:
                        return _calc(*args, **kwargs)
                    finally:
                        _np.isnan = _isnan

            _calc_isnan_safe._cld2snp = True
            _mp.calculate_expression = _calc_isnan_safe
            done.append("<isnan on non-numbers>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # FLOAT op NUMBER with a Decimal value raised "unsupported operand type(s) for +: 'float' and
        # 'decimal.Decimal'". Snowflake computes FLOAT op NUMBER as FLOAT: retry on floats.
        from snowflake.snowpark.mock._snowflake_data_type import ColumnEmulator as _CE

        def _as_float(v):
            if isinstance(v, _CE):
                out = v.apply(lambda x: float(x) if isinstance(x, Decimal) else x)
                out.sf_type = v.sf_type
                return out
            return float(v) if isinstance(v, Decimal) else v

        def _mixed(op_name: str):
            orig = getattr(_CE, op_name)
            if getattr(orig, "_cld2snp", False):
                return

            def fn(self, other):
                try:
                    return orig(self, other)
                except TypeError as exc:
                    if "decimal.Decimal" not in str(exc) or "float" not in str(exc):
                        raise
                    res = orig(_as_float(self), _as_float(other))
                    # a NULL operand gives NULL, not NaN (as for FLOAT op FLOAT)
                    nulls = [_null(a) or _null(b) for a, b in zip(vals(self, len(res)), vals(other, len(res)))]
                    if any(nulls):
                        sf_type = getattr(res, "sf_type", None)
                        res = res.astype(object)
                        res[nulls] = None
                        res.sf_type = sf_type
                    return res

            fn._cld2snp = True
            setattr(_CE, op_name, fn)

        for _op in ("__add__", "__radd__", "__sub__", "__rsub__", "__mul__", "__rmul__", "__truediv__",
                    "__rtruediv__"):
            if hasattr(_CE, _op):
                _mixed(_op)
        done.append("<float with decimal>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # -col on a column holding NULL raised "bad operand type for unary -: 'NoneType'": local testing applies
        # Python's minus to every value. In Snowflake -NULL is NULL: negate the other values, keep NULL.
        from snowflake.snowpark.mock._snowflake_data_type import ColumnEmulator as _CEN

        if not getattr(_CEN.__neg__, "_cld2snp", False):
            _orig_neg = _CEN.__neg__

            def _null_safe_neg(self):
                try:
                    return _orig_neg(self)
                except TypeError:
                    res = _CEN(data=[None if _null(v) else -v for v in self], index=self.index, dtype=object)
                    res.sf_type = self.sf_type
                    return res

            _null_safe_neg._cld2snp = True
            _CEN.__neg__ = _null_safe_neg
            done.append("<negate NULL>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # A NULL that local testing carried as NaN (e.g. an aggregate over only NULLs) failed a cast to NUMBER with
        # "cannot convert float NaN to integer". In Snowflake that value is NULL, and NULL casts to NULL.
        from snowflake.snowpark.mock import _functions as _mf2

        if hasattr(_mf2, "try_convert") and not getattr(_mf2.try_convert, "_cld2snp", False):
            _try_convert = _mf2.try_convert

            def _nan_safe_convert(convert, try_cast, val):
                if getattr(convert, "__name__", "") == "cast_as_float_convert_to_decimal" and _null(val):
                    return None
                return _try_convert(convert, try_cast, val)

            _nan_safe_convert._cld2snp = True
            _mf2.try_convert = _nan_safe_convert
            done.append("<NaN to decimal>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # SPLIT(s, sep) -> ARRAY of strings (not implemented locally). NULL in, NULL out; an empty separator keeps
        # the whole string, as Snowflake does.
        from snowflake.snowpark.types import ArrayType as _ArrayType

        @reg("split")
        def _split(expr, sep):
            return rowwise(lambda v, d: [str(v)] if str(d) == "" else str(v).split(str(d)), expr, sep,
                           datatype=_ArrayType(StringType()))
    except Exception:                # noqa: BLE001
        pass
    try:
        # ARRAY_SIZE(a) -> the number of elements (not implemented locally). NULL in, NULL out; a value that is not
        # an array gives NULL, as in Snowflake. Local testing holds an ARRAY as a list or as its JSON text.
        import json as _json
        from snowflake.snowpark.types import LongType as _LongType

        def _size(v):
            if isinstance(v, str):
                try:
                    v = _json.loads(v)
                except ValueError:
                    return None
            return len(v) if isinstance(v, (list, tuple)) else None

        @reg("array_size")
        def _array_size(expr):
            return rowwise(lambda v: _size(v), expr, datatype=_LongType())
    except Exception:                # noqa: BLE001
        pass
    try:
        # SEQ1/2/4/8 -> 0, 1, 2, ... in the order the rows are scanned (not implemented locally). Snowflake's are
        # unique and increasing per scan, not necessarily consecutive across parallel workers: one local scan gives
        # the consecutive case.
        from snowflake.snowpark.types import LongType as _SeqLong

        def _seq(sign=None, raw_input=None):
            n = len(raw_input) if raw_input is not None else 0
            res = ColumnEmulator(data=list(range(n)), index=getattr(raw_input, "index", None), dtype=object)
            res.sf_type = ColumnType(_SeqLong(), False)
            return res

        for _name in ("seq1", "seq2", "seq4", "seq8"):
            if missing(_name):
                patch(_name, pass_input_data=True)(_seq)
                done.append(_name)
    except Exception:                # noqa: BLE001
        pass
    try:
        _patch_flatten(done)
    except Exception:                # noqa: BLE001
        pass
    try:
        # RLIKE / REGEXP_LIKE on a NULL value failed with "expected string or bytes-like object": local testing hands
        # NULL to re.match. In Snowflake RLIKE(NULL, p) is NULL (and NOT NULL stays NULL). The rows are evaluated
        # as local testing does (the whole value, ^...$), NULL value or pattern giving NULL.
        import re as _re
        from snowflake.snowpark._internal.analyzer.expression import RegExp as _RegExp
        from snowflake.snowpark.mock import _plan as _mp_rx
        from snowflake.snowpark.types import BooleanType as _BooleanType

        if not getattr(_mp_rx.calculate_expression, "_cld2snp_rlike", False):
            _calc_rx = _mp_rx.calculate_expression

            def _rlike(value, pattern, flag_text):
                flags = 0
                for c in str(flag_text or "").lower():
                    if c == "i":
                        flags |= _re.I
                    elif c == "c":
                        flags &= ~_re.I
                    elif c == "s":
                        flags |= _re.S
                p = str(pattern)
                p = p if p.startswith("^") else "^" + p
                p = p if p.endswith("$") else p + "$"
                return bool(_re.match(p, str(value), flags=flags))

            def _null_safe_rlike(exp, input_data, analyzer, expr_to_alias, *args, **kwargs):
                if not isinstance(exp, _RegExp):
                    return _calc_rx(exp, input_data, analyzer, expr_to_alias, *args, **kwargs)
                lhs = _calc_rx(exp.expr, input_data, analyzer, expr_to_alias)
                if not any(_null(v) for v in lhs):
                    return _calc_rx(exp, input_data, analyzer, expr_to_alias, *args, **kwargs)
                pat = _calc_rx(exp.pattern, input_data, analyzer, expr_to_alias)
                flg = None if exp.parameters is None else _calc_rx(exp.parameters, input_data, analyzer, expr_to_alias)
                n = len(lhs)

                def at(col, i):
                    if col is None:
                        return None
                    data = list(col)
                    return data[i] if len(data) == n else (data[0] if data else None)
                out = [None if _null(v) or _null(at(pat, i)) else _rlike(v, at(pat, i), at(flg, i))
                       for i, v in enumerate(lhs)]
                res = ColumnEmulator(data=out, index=lhs.index, dtype=object)
                res.sf_type = ColumnType(_BooleanType(), True)
                return res

            _null_safe_rlike._cld2snp_rlike = True
            _mp_rx.calculate_expression = _null_safe_rlike
            done.append("<RLIKE NULL>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # LAG/LEAD were typed from their default (a NULL literal -> NullType) when no row of any window has a row at
        # the offset (e.g. a month's first business day, one row per account): arithmetic on it then failed with
        # "Result data type can't be calculated". Snowflake types LAG(x) as x.
        from snowflake.snowpark._internal.analyzer.window_expression import Lag, Lead, WindowExpression
        from snowflake.snowpark.mock import _plan as _mp
        from snowflake.snowpark.types import NullType as _NullType

        if not getattr(_mp.calculate_expression, "_cld2snp_lag", False):
            _calc_lag = _mp.calculate_expression

            def _typed_lag(exp, input_data, analyzer, expr_to_alias, *args, **kwargs):
                res = _calc_lag(exp, input_data, analyzer, expr_to_alias, *args, **kwargs)
                if isinstance(exp, WindowExpression) and isinstance(exp.window_function, (Lag, Lead)) \
                        and isinstance(getattr(getattr(res, "sf_type", None), "datatype", None), _NullType):
                    typ = _calc_lag(exp.window_function.expr, input_data, analyzer, expr_to_alias).sf_type
                    res.sf_type = ColumnType(typ.datatype, True)
                return res

            _typed_lag._cld2snp_lag = True
            _mp.calculate_expression = _typed_lag
            done.append("<LAG type>")
    except Exception:                # noqa: BLE001
        pass
    try:
        # A cast to NUMBER(p,s) ran round(float(x), s): through a binary float, half to even, so 1.005 -> 1.00 and
        # 0.125 -> 0.12. Snowflake casts a fixed-point value exactly, half away from zero: 1.01, 0.13. Exact inputs
        # (DECIMAL, integers, numeric text) are cast exactly; float inputs are left as they were.
        from snowflake.snowpark.mock import _functions as _mf3

        if hasattr(_mf3, "mock_to_decimal") and not getattr(_mf3.mock_to_decimal, "_cld2snp", False):
            _to_decimal = _mf3.mock_to_decimal

            def _exact(x, scale):
                if x is None or isinstance(x, (bool, float)):
                    return None
                try:
                    v = x if isinstance(x, Decimal) else Decimal(str(x).strip())
                except Exception:    # noqa: BLE001
                    return None
                return v.quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP) if v.is_finite() else None

            def _exact_to_decimal(e, precision=38, scale=0, try_cast=False):
                res = _to_decimal(e, precision, scale, try_cast)
                fixed = [_exact(x, scale) if not _null(r) else None for x, r in zip(e, res)]
                if any(v is not None for v in fixed):
                    sf_type = res.sf_type
                    res = res.astype(object)
                    for i, v in enumerate(fixed):
                        if v is not None:
                            res.iloc[i] = v
                    res.sf_type = sf_type
                return res

            _exact_to_decimal._cld2snp = True
            _mf3.mock_to_decimal = _exact_to_decimal
            done.append("<exact DECIMAL cast>")
    except Exception:                # noqa: BLE001
        pass
    _ = (BooleanType, DecimalType)   # kept for patches that need them
    return done


def _flatten_values(v: Any) -> Any:
    """The array (or object) a FLATTEN input holds: local testing returns ARRAY / OBJECT / VARIANT as JSON text."""
    import json

    if isinstance(v, str):
        try:
            return json.loads(v)
        except ValueError:
            return v
    return v


def _patch_flatten(done: List[str]) -> None:
    """FLATTEN as a lateral table function (local testing has no table functions): DataFrame.join_table_function(
    "flatten", input=<expr>[, outer=True]) and DataFrame.flatten(<expr>[, outer=True]). Each row is repeated once per
    element of the input array (or key of an object), with Snowflake's output columns SEQ, KEY, PATH, INDEX, VALUE and
    THIS; a NULL or empty input gives no row, or one row of NULLs with outer=True. VALUE is a STRING when every
    element is text (cast it as in Snowflake), otherwise a VARIANT. Evaluated eagerly: the result is a new
    DataFrame of the rows. Only on a local-testing session."""
    import json

    from snowflake.snowpark import DataFrame
    from snowflake.snowpark.types import LongType, StringType, StructField, StructType, VariantType

    if getattr(DataFrame.join_table_function, "_cld2snp", False):
        return
    orig_jtf = DataFrame.join_table_function
    orig_flatten = getattr(DataFrame, "flatten", None)

    def local(df) -> bool:
        conn = getattr(getattr(df, "_session", None), "_conn", None)
        return type(conn).__name__.startswith("Mock")

    def emulate(df, inp, outer: bool = False):
        tmp = "CLD2SNP_FLATTEN_INPUT"
        fields = list(df.schema.fields)
        names = [f.name for f in fields]
        rows = df.with_column(tmp, inp).collect()
        out, seq, texts = [], 0, True
        for r in rows:
            seq += 1
            base = tuple(r[i] for i in range(len(names)))
            data = _flatten_values(r[len(names)])
            items = (list(enumerate(data)) if isinstance(data, list)
                     else [(k, v) for k, v in data.items()] if isinstance(data, dict) else [])
            if not items:
                if outer:
                    out.append(base + (seq, None, None, None, None, None))
                continue
            this = json.dumps(data)
            for k, v in items:
                is_list = isinstance(data, list)
                texts = texts and (v is None or isinstance(v, str))
                out.append(base + (seq, None if is_list else str(k), f"[{k}]" if is_list else str(k),
                                   k if is_list else None, v, this))
        value_t = StringType() if texts else VariantType()
        if not texts:
            out = [r[:-2] + (json.dumps(r[-2]) if r[-2] is not None else None, r[-1]) for r in out]
        schema = StructType(fields + [StructField("SEQ", LongType()), StructField("KEY", StringType()),
                                      StructField("PATH", StringType()), StructField("INDEX", LongType()),
                                      StructField("VALUE", value_t), StructField("THIS", StringType())])
        return df._session.create_dataframe(out, schema=schema)

    def join_table_function(self, func, *args, **kwargs):
        name = func if isinstance(func, str) else getattr(func, "name", "")
        if local(self) and str(name).strip('"').split(".")[-1].lower() == "flatten":
            inp = kwargs.get("input", args[0] if args else None)
            return emulate(self, inp, bool(kwargs.get("outer", False)))
        return orig_jtf(self, func, *args, **kwargs)

    def flatten(self, input, path=None, outer=False, recursive=False, mode="BOTH"):  # noqa: A002
        if local(self) and path is None and not recursive:
            return emulate(self, input, outer)
        return orig_flatten(self, input, path, outer, recursive, mode)

    join_table_function._cld2snp = True
    DataFrame.join_table_function = join_table_function
    if orig_flatten is not None:
        DataFrame.flatten = flatten
    done.append("<FLATTEN>")
