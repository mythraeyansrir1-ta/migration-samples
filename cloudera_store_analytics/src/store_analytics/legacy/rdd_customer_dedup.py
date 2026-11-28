"""
Fuzzy customer de-duplication on RDDs (Jaro-Winkler over name + postal code).

Written in 2019 for the CRM migration, when the old loyalty platform and the web store
both created customer records for the same person ("Ava Testerson" / "Ava Teserson",
same postal code, different customer_ref).  The DataFrame-based strategies in
engineering.dedup_engine cover exact and hash duplicates; this module is still used,
through a lazy import in ``FuzzyCustomerDedupStrategy``, for the monthly fuzzy pass.

How it works
------------
1. Every record (dict or ``pyspark.sql.Row``) is normalised into a plain dict.
2. Records are *blocked* on the normalised postal area plus the first letter of the last
   name, so only plausible candidates are compared (a full cross product over 40M
   customers is not an option).  Blocks above ``max_block_size`` are split further by the
   Soundex code of the last name; sub-blocks that are still too large are not compared.
3. Inside a block every pair is scored with a weighted Jaro-Winkler similarity over the
   key fields; identical non-null ``email_hash`` or ``phone_hash`` values count as a match.
4. Pairs scoring ``>= threshold`` are merged with union-find into clusters.
5. One survivor per cluster is chosen: latest ``cdc_ts`` (then ``load_ts`` /
   ``effective_start_ts``), then the most complete record, then the smallest customer_ref.
   Missing attributes of the survivor are filled from the other cluster members.

Output contract (relied upon by engineering.dedup_engine)
--------------------------------------------------------
``fuzzy_dedup_customers_rdd`` returns an RDD of **dicts**, one per surviving customer,
carrying every input field plus

* ``dedup_cluster_id``   - ``DUP-`` + 16 hex chars, stable for the same member set
* ``dedup_cluster_size`` - number of input records merged into this survivor (1 = unique)
* ``dedup_match_score``  - lowest pair score that linked the cluster (1.0 for singletons)
* ``dedup_merged_refs``  - sorted identities (customer_ref / loyalty_id) of the members

Pass ``annotate=False`` to get the survivor dicts with the input fields only.
``fuzzy_dedup_clusters_rdd`` returns every input record annotated with its cluster and an
``is_survivor`` flag (used by the data steward review extract).
"""
import hashlib
import re
import unicodedata
from collections import namedtuple

DEFAULT_KEY_FIELDS = ("first_name", "last_name", "postal_cd")
DEFAULT_THRESHOLD = 0.88
JW_PREFIX_SCALE = 0.1
JW_MAX_PREFIX = 4
#: blocks larger than this are not compared pairwise (generic names in big postal areas)
DEFAULT_MAX_BLOCK_SIZE = 400

#: relative weight of each key field in the record similarity; other fields weigh 1.0
FIELD_WEIGHTS = {
    "first_name": 0.35,
    "last_name": 0.45,
    "postal_cd": 0.20,
    "address_line1": 0.30,
    "birth_year": 0.15,
}
#: fields whose equality (both non-null) is treated as the same person
EXACT_MATCH_FIELDS = ("email_hash", "phone_hash")
RECENCY_FIELDS = ("cdc_ts", "load_ts", "effective_start_ts")
IDENTITY_FIELDS = ("customer_ref", "loyalty_id")

_NON_ALNUM_RE = re.compile(r"[^A-Z0-9 ]+")
_SPACES_RE = re.compile(r"\s+")
_SOUNDEX_CODES = {}
for _letters, _digit in (("BFPV", "1"), ("CGJKQSXZ", "2"), ("DT", "3"), ("L", "4"), ("MN", "5"), ("R", "6")):
    for _letter in _letters:
        _SOUNDEX_CODES[_letter] = _digit

DedupCounters = namedtuple("DedupCounters", "records blocks oversized_blocks comparisons matches")


# ---------------------------------------------------------------------------------------
# string similarity
# ---------------------------------------------------------------------------------------
def normalize_token(value):
    """Upper-case, accent-free, alphanumeric form of ``value`` ('' for None)."""
    if value is None:
        return ""
    text = value if isinstance(value, str) else str(value)
    text = unicodedata.normalize("NFKD", text)
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = _NON_ALNUM_RE.sub(" ", text.upper())
    return _SPACES_RE.sub(" ", text).strip()


def jaro(a, b):
    """Jaro similarity of two strings (0.0 .. 1.0)."""
    if a == b:
        return 1.0 if a else 0.0
    len_a, len_b = len(a), len(b)
    if not len_a or not len_b:
        return 0.0
    match_distance = max(len_a, len_b) // 2 - 1
    match_distance = max(match_distance, 0)
    a_matches = [False] * len_a
    b_matches = [False] * len_b
    matches = 0
    for i in range(len_a):
        start = max(0, i - match_distance)
        end = min(i + match_distance + 1, len_b)
        for j in range(start, end):
            if b_matches[j] or a[i] != b[j]:
                continue
            a_matches[i] = True
            b_matches[j] = True
            matches += 1
            break
    if not matches:
        return 0.0
    transpositions = 0
    k = 0
    for i in range(len_a):
        if not a_matches[i]:
            continue
        while not b_matches[k]:
            k += 1
        if a[i] != b[k]:
            transpositions += 1
        k += 1
    transpositions //= 2
    return (matches / float(len_a) + matches / float(len_b) + (matches - transpositions) / float(matches)) / 3.0


def jaro_winkler(a, b):
    """Jaro-Winkler similarity (prefix scale 0.1, prefix up to 4 characters).

    Comparison is case-insensitive and ignores surrounding blanks.  None or empty input
    on either side gives 0.0; two equal non-empty strings give 1.0.
    """
    if a is None or b is None:
        return 0.0
    s1 = str(a).strip().upper()
    s2 = str(b).strip().upper()
    if not s1 or not s2:
        return 0.0
    if s1 == s2:
        return 1.0
    score = jaro(s1, s2)
    prefix = 0
    for ch1, ch2 in zip(s1[:JW_MAX_PREFIX], s2[:JW_MAX_PREFIX]):
        if ch1 != ch2:
            break
        prefix += 1
    return score + prefix * JW_PREFIX_SCALE * (1.0 - score)


def soundex(name):
    """American Soundex code ('' for empty input), e.g. TESTERSON -> T236."""
    token = normalize_token(name).replace(" ", "")
    token = "".join(ch for ch in token if ch.isalpha())
    if not token:
        return ""
    first = token[0]
    code = [first]
    previous = _SOUNDEX_CODES.get(first, "")
    for ch in token[1:]:
        digit = _SOUNDEX_CODES.get(ch, "")
        if digit and digit != previous:
            code.append(digit)
        if ch not in "HW":
            previous = digit
        if len(code) == 4:
            break
    return "".join(code).ljust(4, "0")


# ---------------------------------------------------------------------------------------
# record helpers
# ---------------------------------------------------------------------------------------
def as_record(element):
    """Plain ``dict`` copy of a dict or ``pyspark.sql.Row``."""
    if isinstance(element, dict):
        return dict(element)
    if hasattr(element, "asDict"):
        return element.asDict(recursive=False)
    raise TypeError("expected dict or Row records, got %s" % type(element).__name__)


def _postal_block(value):
    token = normalize_token(value).replace(" ", "")
    # US ZIP+4 and Canadian FSA/LDU: the first 5 (US) or 3 (CA) characters identify the area
    if token[:1].isalpha():
        return token[:3]
    return token[:5]


def blocking_key(record, key_fields=DEFAULT_KEY_FIELDS):
    """Candidate block of a record: postal area + first letter of the last name.

    Falls back to the first letter of the first key field when there is no last name and
    to ``"~"`` when nothing usable is present (those records are never compared).
    """
    postal = _postal_block(record.get("postal_cd")) if "postal_cd" in key_fields else ""
    if "last_name" in key_fields and record.get("last_name"):
        name_part = normalize_token(record.get("last_name"))[:1]
    else:
        first_value = normalize_token(record.get(key_fields[0])) if key_fields else ""
        name_part = first_value[:1]
    if not postal and not name_part:
        return "~"
    return "%s|%s" % (postal, name_part)


def record_similarity(left, right, key_fields=DEFAULT_KEY_FIELDS):
    """Weighted Jaro-Winkler similarity of two records over ``key_fields``.

    Exact equality of a non-null ``email_hash`` / ``phone_hash`` short-circuits to 1.0.
    Fields missing on both sides are ignored; missing on one side scores 0 for that field.
    """
    for field in EXACT_MATCH_FIELDS:
        lval, rval = left.get(field), right.get(field)
        if lval and rval and lval == rval:
            return 1.0
    total_weight = 0.0
    score = 0.0
    for field in key_fields:
        lval = normalize_token(left.get(field))
        rval = normalize_token(right.get(field))
        if not lval and not rval:
            continue
        weight = FIELD_WEIGHTS.get(field, 1.0)
        total_weight += weight
        if field == "postal_cd":
            lval, rval = lval.replace(" ", ""), rval.replace(" ", "")
        score += weight * jaro_winkler(lval, rval)
    if total_weight == 0.0:
        return 0.0
    return score / total_weight


def identity_of(record, key_fields=DEFAULT_KEY_FIELDS):
    for field in IDENTITY_FIELDS:
        if record.get(field):
            return str(record[field])
    return "|".join(normalize_token(record.get(f)) for f in key_fields)


def completeness(record):
    return sum(1 for value in record.values() if value not in (None, "", [], {}))


def _recency(record):
    for field in RECENCY_FIELDS:
        value = record.get(field)
        if value is not None and value != "":
            return str(value)
    return ""


def choose_survivor(records, key_fields=DEFAULT_KEY_FIELDS):
    """Most recent, then most complete record; ties go to the smallest identity."""
    ranked = sorted(records, key=lambda r: identity_of(r, key_fields))
    return max(ranked, key=lambda r: (_recency(r), completeness(r)))


def merge_missing_attributes(survivor, members):
    """Fill null attributes of ``survivor`` from the most recent member that has them."""
    merged = dict(survivor)
    for member in sorted(members, key=_recency, reverse=True):
        for key, value in member.items():
            if merged.get(key) in (None, "") and value not in (None, ""):
                merged[key] = value
    return merged


class _UnionFind(object):
    def __init__(self, size):
        self.parent = list(range(size))
        self.rank = [0] * size

    def find(self, item):
        root = item
        while self.parent[root] != root:
            root = self.parent[root]
        while self.parent[item] != root:
            self.parent[item], item = root, self.parent[item]
        return root

    def union(self, a, b):
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return False
        if self.rank[ra] < self.rank[rb]:
            ra, rb = rb, ra
        self.parent[rb] = ra
        if self.rank[ra] == self.rank[rb]:
            self.rank[ra] += 1
        return True


def cluster_id_for(block, identities):
    digest = hashlib.md5(("%s#%s" % (block, ",".join(sorted(identities)))).encode("utf-8")).hexdigest()
    return "DUP-" + digest[:16]


def _comparable_groups(block, records, max_block_size, counters):
    """Index groups to compare pairwise; oversized blocks are split by Soundex."""
    if block == "~" or len(records) < 2:
        return []
    if len(records) <= max_block_size:
        return [list(range(len(records)))]
    if counters is not None:
        counters["oversized_blocks"].add(1)
    sub_blocks = {}
    for index, record in enumerate(records):
        sub_blocks.setdefault(soundex(record.get("last_name")), []).append(index)
    return [indexes for indexes in sub_blocks.values() if 1 < len(indexes) <= max_block_size]


def cluster_block(block, records, key_fields=DEFAULT_KEY_FIELDS, threshold=DEFAULT_THRESHOLD,
                  max_block_size=DEFAULT_MAX_BLOCK_SIZE, counters=None):
    """Cluster the records of one block; returns ``[(cluster_id, min_score, members)]``."""
    records = list(records)
    if counters is not None:
        counters["blocks"].add(1)
    finder = _UnionFind(len(records))
    link_scores = {}
    for indexes in _comparable_groups(block, records, max_block_size, counters):
        for pos, i in enumerate(indexes):
            for j in indexes[pos + 1:]:
                score = record_similarity(records[i], records[j], key_fields)
                if counters is not None:
                    counters["comparisons"].add(1)
                if score >= threshold:
                    finder.union(i, j)
                    link_scores[(i, j)] = score
                    if counters is not None:
                        counters["matches"].add(1)
    groups = {}
    for index in range(len(records)):
        groups.setdefault(finder.find(index), []).append(index)
    clusters = []
    for members in groups.values():
        member_set = set(members)
        scores = [s for (i, j), s in link_scores.items() if i in member_set and j in member_set]
        member_records = [records[i] for i in members]
        identities = [identity_of(r, key_fields) for r in member_records]
        clusters.append((cluster_id_for(block, identities), min(scores) if scores else 1.0, member_records))
    return clusters


def _validate(key_fields, threshold):
    if not key_fields:
        raise ValueError("key_fields must name at least one field")
    if not 0.0 < float(threshold) <= 1.0:
        raise ValueError("threshold must be in (0, 1], got %r" % (threshold,))
    return tuple(key_fields), float(threshold)


def _new_counters(sc):
    if sc is None:
        return None
    return dict((name, sc.accumulator(0)) for name in DedupCounters._fields)


def _blocked(rdd, key_fields, counters):
    def keyed(element):
        record = as_record(element)
        if counters is not None:
            counters["records"].add(1)
        return blocking_key(record, key_fields), record
    return rdd.map(keyed).groupByKey()


def fuzzy_dedup_clusters_rdd(rdd, key_fields=DEFAULT_KEY_FIELDS, threshold=DEFAULT_THRESHOLD,
                             max_block_size=DEFAULT_MAX_BLOCK_SIZE, counters=None):
    """Every input record as a dict annotated with its cluster and ``is_survivor``."""
    key_fields, threshold = _validate(key_fields, threshold)

    def expand(block_and_records):
        block, records = block_and_records
        for cluster_id, score, members in cluster_block(block, records, key_fields, threshold,
                                                        max_block_size, counters):
            survivor = choose_survivor(members, key_fields)
            for member in members:
                annotated = dict(member)
                annotated["dedup_cluster_id"] = cluster_id
                annotated["dedup_cluster_size"] = len(members)
                annotated["dedup_match_score"] = round(score, 6)
                annotated["is_survivor"] = member is survivor
                yield annotated

    return _blocked(rdd, key_fields, counters).flatMap(expand)


def fuzzy_dedup_customers_rdd(rdd, key_fields=DEFAULT_KEY_FIELDS, threshold=DEFAULT_THRESHOLD, annotate=True,
                              max_block_size=DEFAULT_MAX_BLOCK_SIZE, counters=None):
    """One surviving customer dict per fuzzy cluster (see the module docstring)."""
    key_fields, threshold = _validate(key_fields, threshold)

    def survivors(block_and_records):
        block, records = block_and_records
        for cluster_id, score, members in cluster_block(block, records, key_fields, threshold,
                                                        max_block_size, counters):
            survivor = choose_survivor(members, key_fields)
            original_keys = list(survivor.keys())
            golden = merge_missing_attributes(survivor, members)
            if not annotate:
                yield dict((key, golden.get(key)) for key in original_keys)
                continue
            golden["dedup_cluster_id"] = cluster_id
            golden["dedup_cluster_size"] = len(members)
            golden["dedup_match_score"] = round(score, 6)
            golden["dedup_merged_refs"] = sorted(identity_of(m, key_fields) for m in members)
            yield golden

    return _blocked(rdd, key_fields, counters).flatMap(survivors)


def fuzzy_dedup_with_stats(rdd, key_fields=DEFAULT_KEY_FIELDS, threshold=DEFAULT_THRESHOLD,
                           max_block_size=DEFAULT_MAX_BLOCK_SIZE):
    """``(survivors_rdd, DedupCounters)``; the survivors are cached and counted once so the
    accumulators are populated when this returns."""
    counters = _new_counters(getattr(rdd, "context", None))
    survivors = fuzzy_dedup_customers_rdd(rdd, key_fields, threshold, max_block_size=max_block_size,
                                          counters=counters).cache()
    total = survivors.count()
    if counters is None:
        return survivors, DedupCounters(total, 0, 0, 0, 0)
    return survivors, DedupCounters(*[counters[name].value for name in DedupCounters._fields])
