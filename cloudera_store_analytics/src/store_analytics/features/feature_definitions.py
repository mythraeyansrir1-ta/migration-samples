"""
Feature catalogue: what every synth_features column means, its valid range and which
models consume it.

The catalogue drives three things:

1. validation of each feature partition before it is written (feature_validation),
2. the metadata JSON written next to each partition (feature_base.FeatureStoreWriter),
3. the model feature sets (``MODEL_FEATURE_SETS``) that scoring/feature_assembler.py
   assembles from ``synth_features.v_customer_features_latest`` - keep them in sync with
   ``features:`` of config/models.yaml (test_feature_definitions checks the column names
   against schema_registry, not against models.yaml, because the scorer may add derived
   columns).

Columns are documented in the DDL (sql/ddl/features/300_feature_tables.hql) as well; the
DDL comment is the business definition, this module carries the engineering contract.

Pure Python, importable without Spark.
"""
import collections

from store_analytics.common.constants import CHANNELS, DEPARTMENTS, RFM_SEGMENTS
from store_analytics.common.table_registry import Tables

FeatureSpec = collections.namedtuple(
    "FeatureSpec",
    "name group table data_type description min_value max_value allowed_values nullable max_null_pct default unit")


def _spec(name, group, table, data_type, description, min_value=None, max_value=None, allowed_values=None,
          nullable=True, max_null_pct=None, default=None, unit=None):
    return FeatureSpec(name, group, table, data_type, description, min_value, max_value,
                       tuple(allowed_values) if allowed_values else None, nullable, max_null_pct, default, unit)


GROUP_CUSTOMER_RFM = "customer_rfm"
GROUP_CUSTOMER_BEHAVIOR = "customer_behavior"
GROUP_CUSTOMER_LTV = "customer_ltv"
GROUP_PRODUCT_DEMAND = "product_demand"
GROUP_STORE_PERFORMANCE = "store_performance"
GROUP_PRICE_ELASTICITY = "price_elasticity"
GROUP_BASKET_AFFINITY = "basket_affinity"

_RFM = Tables.FEAT_CUSTOMER_RFM_DAILY
_BEH = Tables.FEAT_CUSTOMER_BEHAVIOR
_LTV = Tables.FEAT_CUSTOMER_LTV_HISTORY
_DEM = Tables.FEAT_PRODUCT_DEMAND
_STO = Tables.FEAT_STORE_PERFORMANCE
_ELA = Tables.FEAT_PRICE_ELASTICITY
_BAS = Tables.FEAT_BASKET_AFFINITY_PAIRS

# ---------------------------------------------------------------------------------------
# customer features (customer_rfm_daily, customer_behavior_features, customer_ltv_history)
# ---------------------------------------------------------------------------------------
CUSTOMER_RFM_FEATURES = (
    _spec("customer_sk", GROUP_CUSTOMER_RFM, _RFM, "bigint", "current dim_customer surrogate key", min_value=1,
          nullable=False),
    _spec("loyalty_id", GROUP_CUSTOMER_RFM, _RFM, "string", "SynthRewards member id", nullable=False),
    _spec("recency_days", GROUP_CUSTOMER_RFM, _RFM, "int", "days since the last purchase (NULL = never purchased)",
          min_value=0, max_value=36500, max_null_pct=60.0, unit="days"),
    _spec("frequency_90d", GROUP_CUSTOMER_RFM, _RFM, "int", "purchase transactions in the last 90 days",
          min_value=0, max_value=5000, nullable=False, default=0),
    _spec("frequency_365d", GROUP_CUSTOMER_RFM, _RFM, "int", "purchase transactions in the last 365 days",
          min_value=0, max_value=20000, nullable=False, default=0),
    _spec("monetary_90d", GROUP_CUSTOMER_RFM, _RFM, "decimal(18,2)", "net spend (USD, after returns), 90 days",
          min_value=-100000, max_value=10000000, nullable=False, default=0, unit="USD"),
    _spec("monetary_365d", GROUP_CUSTOMER_RFM, _RFM, "decimal(18,2)", "net spend (USD, after returns), 365 days",
          min_value=-100000, max_value=50000000, nullable=False, default=0, unit="USD"),
    _spec("avg_basket_value_365d", GROUP_CUSTOMER_RFM, _RFM, "decimal(18,2)",
          "average net value of a purchase transaction, 365 days", min_value=0, max_value=1000000,
          max_null_pct=60.0, unit="USD"),
    _spec("r_score", GROUP_CUSTOMER_RFM, _RFM, "int", "recency quintile score (5 = most recent)", 1, 5,
          nullable=False),
    _spec("f_score", GROUP_CUSTOMER_RFM, _RFM, "int", "frequency quintile score", 1, 5, nullable=False),
    _spec("m_score", GROUP_CUSTOMER_RFM, _RFM, "int", "monetary quintile score", 1, 5, nullable=False),
    _spec("rfm_segment", GROUP_CUSTOMER_RFM, _RFM, "string", "segment from the R x FM grid (BR-12)",
          allowed_values=RFM_SEGMENTS, nullable=False),
    _spec("first_purchase_dt", GROUP_CUSTOMER_RFM, _RFM, "date", "first purchase ever seen (carried forward)",
          max_null_pct=60.0),
    _spec("last_purchase_dt", GROUP_CUSTOMER_RFM, _RFM, "date", "last purchase ever seen (carried forward)",
          max_null_pct=60.0),
    _spec("tenure_days", GROUP_CUSTOMER_RFM, _RFM, "int", "days since enrolment (first purchase if unknown)",
          min_value=0, max_value=36500, max_null_pct=5.0, unit="days"),
)

CUSTOMER_BEHAVIOR_FEATURES = (
    _spec("customer_sk", GROUP_CUSTOMER_BEHAVIOR, _BEH, "bigint", "current dim_customer surrogate key", min_value=1,
          nullable=False),
    _spec("loyalty_id", GROUP_CUSTOMER_BEHAVIOR, _BEH, "string", "SynthRewards member id", nullable=False),
    _spec("channel_mix", GROUP_CUSTOMER_BEHAVIOR, _BEH, "map<string,double>",
          "share of 365d net spend per channel, always all of STORE/WEB/APP"),
    _spec("preferred_channel", GROUP_CUSTOMER_BEHAVIOR, _BEH, "string", "channel with the highest 365d spend",
          allowed_values=CHANNELS, max_null_pct=60.0),
    _spec("category_share", GROUP_CUSTOMER_BEHAVIOR, _BEH, "map<string,double>",
          "share of 365d net spend per category_cd"),
    _spec("top_category_cd", GROUP_CUSTOMER_BEHAVIOR, _BEH, "string", "category with the highest 365d spend",
          max_null_pct=60.0),
    _spec("distinct_categories_365d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "int", "categories bought, 365 days",
          min_value=0, max_value=500, default=0),
    _spec("distinct_stores_365d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "int", "physical stores visited, 365 days",
          min_value=0, max_value=1500, default=0),
    _spec("promo_purchase_ratio", GROUP_CUSTOMER_BEHAVIOR, _BEH, "decimal(7,4)",
          "share of purchase transactions with a promoted line", min_value=0, max_value=1, max_null_pct=60.0),
    _spec("return_rate_365d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "decimal(7,4)",
          "refunds / gross purchases, 365 days (capped at 1)", min_value=0, max_value=1, max_null_pct=60.0),
    _spec("avg_days_between_purchases", GROUP_CUSTOMER_BEHAVIOR, _BEH, "decimal(10,2)",
          "mean gap between purchase days (2+ purchase days)", min_value=0, max_value=366, max_null_pct=80.0,
          unit="days"),
    _spec("web_sessions_30d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "int", "identified web/app sessions, 30 days",
          min_value=0, max_value=100000, default=0),
    _spec("web_product_views_30d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "int", "product page views, 30 days",
          min_value=0, max_value=1000000, default=0),
    _spec("web_add_to_cart_30d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "int", "add-to-cart events, 30 days", min_value=0,
          max_value=1000000, default=0),
    _spec("web_purchases_30d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "int", "sessions ending in a purchase, 30 days",
          min_value=0, max_value=100000, default=0),
    _spec("cart_abandon_rate_30d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "decimal(7,4)",
          "cart sessions without purchase / cart sessions, 30 days", min_value=0, max_value=1, max_null_pct=95.0),
    _spec("web_conversion_rate_90d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "decimal(7,4)",
          "purchase sessions / sessions, 90 days", min_value=0, max_value=1, max_null_pct=95.0),
    _spec("days_since_last_web_visit", GROUP_CUSTOMER_BEHAVIOR, _BEH, "int", "days since the last session (90d)",
          min_value=0, max_value=90, max_null_pct=95.0, unit="days"),
    _spec("points_balance", GROUP_CUSTOMER_BEHAVIOR, _BEH, "bigint", "loyalty points balance at the snapshot",
          min_value=0, max_null_pct=50.0, unit="points"),
    _spec("points_redeemed_365d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "bigint", "points redeemed, 365 days",
          min_value=0, default=0, unit="points"),
    _spec("tier_changes_365d", GROUP_CUSTOMER_BEHAVIOR, _BEH, "int", "loyalty tier changes, 365 days", min_value=0,
          max_value=24, default=0),
)

CUSTOMER_LTV_FEATURES = (
    _spec("customer_sk", GROUP_CUSTOMER_LTV, _LTV, "bigint", "dim_customer surrogate key", nullable=False),
    _spec("loyalty_id", GROUP_CUSTOMER_LTV, _LTV, "string", "SynthRewards member id", nullable=False),
    _spec("cohort_month", GROUP_CUSTOMER_LTV, _LTV, "string", "month of the first purchase (YYYY-MM)"),
    _spec("months_active", GROUP_CUSTOMER_LTV, _LTV, "int", "months with at least one purchase", 0, 600),
    _spec("months_since_first_purchase", GROUP_CUSTOMER_LTV, _LTV, "int", "customer age in months", 0, 600),
    _spec("cumulative_net_amt", GROUP_CUSTOMER_LTV, _LTV, "decimal(18,2)", "lifetime net spend (USD)", unit="USD"),
    _spec("cumulative_margin_amt", GROUP_CUSTOMER_LTV, _LTV, "decimal(18,2)", "lifetime margin (USD)", unit="USD"),
    _spec("trailing_12m_net_amt", GROUP_CUSTOMER_LTV, _LTV, "decimal(18,2)", "net spend, last 12 months",
          unit="USD"),
    _spec("trailing_12m_margin_amt", GROUP_CUSTOMER_LTV, _LTV, "decimal(18,2)", "margin, last 12 months",
          unit="USD"),
    _spec("trailing_12m_txn_cnt", GROUP_CUSTOMER_LTV, _LTV, "int", "transactions, last 12 months", 0, 50000),
    _spec("predicted_ltv_36m", GROUP_CUSTOMER_LTV, _LTV, "decimal(18,2)", "heuristic 36 month LTV (USD)",
          min_value=0, unit="USD"),
    _spec("ltv_decile", GROUP_CUSTOMER_LTV, _LTV, "int", "decile of predicted_ltv_36m (10 = best)", 1, 10),
    _spec("churn_flag_next_90d", GROUP_CUSTOMER_LTV, _LTV, "boolean", "no purchase in the following 90 days"),
)

CUSTOMER_FEATURES = CUSTOMER_RFM_FEATURES + CUSTOMER_BEHAVIOR_FEATURES + CUSTOMER_LTV_FEATURES

# ---------------------------------------------------------------------------------------
# product / store / pricing features
# ---------------------------------------------------------------------------------------
PRODUCT_DEMAND_FEATURES = (
    _spec("product_sk", GROUP_PRODUCT_DEMAND, _DEM, "bigint", "current dim_product key", nullable=False),
    _spec("sku_id", GROUP_PRODUCT_DEMAND, _DEM, "string", "SKU", nullable=False),
    _spec("store_sk", GROUP_PRODUCT_DEMAND, _DEM, "bigint", "dim_store key", max_null_pct=1.0),
    _spec("store_id", GROUP_PRODUCT_DEMAND, _DEM, "string", "store", nullable=False),
    _spec("category_cd", GROUP_PRODUCT_DEMAND, _DEM, "string", "category of the SKU", max_null_pct=1.0),
    _spec("units_sold_wk", GROUP_PRODUCT_DEMAND, _DEM, "int", "units sold in the week (sales only)", min_value=0,
          nullable=False, default=0),
    _spec("net_amt_wk", GROUP_PRODUCT_DEMAND, _DEM, "decimal(18,2)", "net sales USD in the week", unit="USD"),
    _spec("units_lag_1w", GROUP_PRODUCT_DEMAND, _DEM, "int", "units one week earlier", min_value=0),
    _spec("units_lag_2w", GROUP_PRODUCT_DEMAND, _DEM, "int", "units two weeks earlier", min_value=0),
    _spec("units_lag_4w", GROUP_PRODUCT_DEMAND, _DEM, "int", "units four weeks earlier", min_value=0),
    _spec("units_lag_52w", GROUP_PRODUCT_DEMAND, _DEM, "int", "units in the same week last year", min_value=0),
    _spec("units_ma_4w", GROUP_PRODUCT_DEMAND, _DEM, "decimal(12,4)", "4 week moving average incl. current",
          min_value=0),
    _spec("units_ma_13w", GROUP_PRODUCT_DEMAND, _DEM, "decimal(12,4)", "13 week moving average incl. current",
          min_value=0),
    _spec("units_std_13w", GROUP_PRODUCT_DEMAND, _DEM, "decimal(12,4)", "13 week standard deviation",
          min_value=0),
    _spec("avg_effective_price", GROUP_PRODUCT_DEMAND, _DEM, "decimal(18,2)", "mean effective shelf price",
          min_value=0, unit="USD"),
    _spec("promo_days_in_week", GROUP_PRODUCT_DEMAND, _DEM, "int", "days on promotion", 0, 7, default=0),
    _spec("stockout_days_in_week", GROUP_PRODUCT_DEMAND, _DEM, "int", "days out of stock", 0, 7, default=0),
    _spec("holiday_flag", GROUP_PRODUCT_DEMAND, _DEM, "boolean", "week contains a company holiday",
          nullable=False),
    _spec("seasonality_index", GROUP_PRODUCT_DEMAND, _DEM, "decimal(10,6)", "category week-of-year index",
          min_value=0.2, max_value=5.0),
    _spec("trend_slope_13w", GROUP_PRODUCT_DEMAND, _DEM, "decimal(12,6)", "OLS slope of units, 13 weeks"),
)

STORE_PERFORMANCE_FEATURES = (
    _spec("store_sk", GROUP_STORE_PERFORMANCE, _STO, "bigint", "dim_store key", nullable=False),
    _spec("store_id", GROUP_STORE_PERFORMANCE, _STO, "string", "store", nullable=False),
    _spec("net_sales_amt", GROUP_STORE_PERFORMANCE, _STO, "decimal(18,2)", "net sales USD in the period",
          unit="USD"),
    _spec("comp_sales_growth_pct", GROUP_STORE_PERFORMANCE, _STO, "decimal(9,4)",
          "net sales growth vs the same period LY (comparable stores only)", -100, 10000, max_null_pct=40.0,
          unit="pct"),
    _spec("txn_count", GROUP_STORE_PERFORMANCE, _STO, "bigint", "purchase transactions", min_value=0),
    _spec("avg_ticket", GROUP_STORE_PERFORMANCE, _STO, "decimal(18,2)", "net sales per transaction", unit="USD"),
    _spec("units_per_txn", GROUP_STORE_PERFORMANCE, _STO, "decimal(9,4)", "units per transaction", min_value=0),
    _spec("margin_pct", GROUP_STORE_PERFORMANCE, _STO, "decimal(9,4)", "margin / net sales", -100, 100,
          unit="pct"),
    _spec("return_rate", GROUP_STORE_PERFORMANCE, _STO, "decimal(9,4)", "refunds / gross sales", 0, 100,
          unit="pct"),
    _spec("stockout_rate", GROUP_STORE_PERFORMANCE, _STO, "decimal(9,4)", "stocked-out sku days / sku days", 0, 100,
          unit="pct"),
    _spec("loyalty_penetration_pct", GROUP_STORE_PERFORMANCE, _STO, "decimal(9,4)",
          "share of transactions with a loyalty id", 0, 100, unit="pct"),
    _spec("sales_per_sqft", GROUP_STORE_PERFORMANCE, _STO, "decimal(12,4)", "net sales per square foot",
          unit="USD"),
    _spec("store_cluster_id", GROUP_STORE_PERFORMANCE, _STO, "int", "k-means cluster (0..k-1)", 0, 50,
          max_null_pct=5.0),
    _spec("cluster_label", GROUP_STORE_PERFORMANCE, _STO, "string", "cluster label", max_null_pct=5.0),
)

PRICE_ELASTICITY_FEATURES = (
    _spec("sku_id", GROUP_PRICE_ELASTICITY, _ELA, "string", "SKU", nullable=False),
    _spec("weeks_observed", GROUP_PRICE_ELASTICITY, _ELA, "int", "weeks with valid observations", 0, 260),
    _spec("price_cv", GROUP_PRICE_ELASTICITY, _ELA, "decimal(12,6)", "coefficient of variation of price", 0),
    _spec("elasticity_coef", GROUP_PRICE_ELASTICITY, _ELA, "double", "log-log own price elasticity"),
    _spec("r_squared", GROUP_PRICE_ELASTICITY, _ELA, "double", "fit quality", 0, 1),
    _spec("elasticity_band", GROUP_PRICE_ELASTICITY, _ELA, "string", "BR-13 band",
          allowed_values=("INELASTIC", "UNIT_ELASTIC", "ELASTIC", "HIGHLY_ELASTIC", "INVALID")),
)

BASKET_AFFINITY_FEATURES = (
    _spec("antecedent_sku", GROUP_BASKET_AFFINITY, _BAS, "string", "if-bought SKU", nullable=False),
    _spec("consequent_sku", GROUP_BASKET_AFFINITY, _BAS, "string", "then-bought SKU", nullable=False),
    _spec("support", GROUP_BASKET_AFFINITY, _BAS, "double", "pair baskets / all baskets", 0, 1),
    _spec("confidence", GROUP_BASKET_AFFINITY, _BAS, "double", "P(consequent | antecedent)", 0, 1),
    _spec("lift", GROUP_BASKET_AFFINITY, _BAS, "double", "confidence / P(consequent)", 0),
)

FEATURE_GROUPS = collections.OrderedDict([
    (GROUP_CUSTOMER_RFM, CUSTOMER_RFM_FEATURES),
    (GROUP_CUSTOMER_BEHAVIOR, CUSTOMER_BEHAVIOR_FEATURES),
    (GROUP_CUSTOMER_LTV, CUSTOMER_LTV_FEATURES),
    (GROUP_PRODUCT_DEMAND, PRODUCT_DEMAND_FEATURES),
    (GROUP_STORE_PERFORMANCE, STORE_PERFORMANCE_FEATURES),
    (GROUP_PRICE_ELASTICITY, PRICE_ELASTICITY_FEATURES),
    (GROUP_BASKET_AFFINITY, BASKET_AFFINITY_FEATURES),
])

#: alias groups accepted by get_feature_specs
GROUP_ALIASES = {
    "customer": (GROUP_CUSTOMER_RFM, GROUP_CUSTOMER_BEHAVIOR, GROUP_CUSTOMER_LTV),
    "rfm": (GROUP_CUSTOMER_RFM,),
    "behavior": (GROUP_CUSTOMER_BEHAVIOR,),
    "behaviour": (GROUP_CUSTOMER_BEHAVIOR,),
    "ltv": (GROUP_CUSTOMER_LTV,),
    "demand": (GROUP_PRODUCT_DEMAND,),
    "store": (GROUP_STORE_PERFORMANCE,),
}

# ---------------------------------------------------------------------------------------
# derived model inputs and model feature sets
# ---------------------------------------------------------------------------------------
#: department share of spend, rolled up from category_share (category C<d>xxx belongs to D<d>0).
#: map_filter() only arrived in Spark 3.0, hence transform + aggregate.  TODO(KM): simplify on Spark 3.
DEPARTMENT_SHARE_EXPR = ("COALESCE(aggregate(transform(map_keys(category_share), k -> "
                         "CASE WHEN substr(k, 2, 1) = '{digit}' THEN category_share[k] ELSE 0D END), 0D, "
                         "(acc, x) -> acc + x), 0D)")

#: model inputs computed from catalogue columns by scoring/feature_assembler.py (Spark SQL)
DERIVED_FEATURES = collections.OrderedDict(
    [("pref_channel_WEB", "CAST(preferred_channel = 'WEB' AS INT)"),
     ("pref_channel_APP", "CAST(preferred_channel = 'APP' AS INT)")]
    + [("share_%s" % name, DEPARTMENT_SHARE_EXPR.format(digit=code[1])) for code, name in sorted(DEPARTMENTS.items())]
)

CHURN_FEATURES = (
    "recency_days", "frequency_90d", "frequency_365d", "monetary_90d", "monetary_365d", "avg_basket_value_365d",
    "tenure_days",
    "distinct_categories_365d", "distinct_stores_365d", "promo_purchase_ratio", "return_rate_365d",
    "avg_days_between_purchases", "web_sessions_30d", "web_product_views_30d", "web_add_to_cart_30d",
    "web_purchases_30d", "cart_abandon_rate_30d", "web_conversion_rate_90d", "days_since_last_web_visit",
    "points_balance", "points_redeemed_365d", "tier_changes_365d",
    "trailing_12m_txn_cnt", "months_active",
    "pref_channel_WEB", "pref_channel_APP",
)

PROPENSITY_BASE_FEATURES = (
    "recency_days", "frequency_90d", "frequency_365d", "monetary_365d", "avg_basket_value_365d", "tenure_days",
    "distinct_categories_365d", "distinct_stores_365d", "promo_purchase_ratio", "return_rate_365d",
    "web_product_views_30d", "web_conversion_rate_90d", "points_balance",
)
PROPENSITY_FEATURES = PROPENSITY_BASE_FEATURES + tuple(
    "share_%s" % DEPARTMENTS[code] for code in sorted(DEPARTMENTS))

#: the 2018 MLlib logistic regression only ever saw RFM inputs
PROPENSITY_LEGACY_FEATURES = ("recency_days", "frequency_365d", "monetary_365d", "avg_basket_value_365d",
                              "tenure_days")

DEMAND_FEATURES = (
    "units_lag_1w", "units_lag_2w", "units_lag_4w", "units_lag_52w", "units_ma_4w", "units_ma_13w",
    "units_std_13w", "avg_effective_price", "promo_days_in_week", "stockout_days_in_week", "holiday_flag",
    "seasonality_index", "trend_slope_13w",
)

# Must stay identical (names and order) to analytics.store_clustering.DEFAULT_CLUSTER_FEATURES, otherwise the
# published champion centroids cannot be reused and every period refits k-means (RDE-2412).
STORE_CLUSTER_FEATURES = ("net_sales_amt", "comp_sales_growth_pct", "txn_count", "avg_ticket", "units_per_txn",
                          "margin_pct", "loyalty_penetration_pct", "sales_per_sqft", "return_rate")

MODEL_FEATURE_SETS = collections.OrderedDict([
    ("churn_gbt", CHURN_FEATURES),
    ("propensity_category", PROPENSITY_FEATURES),
    ("propensity_legacy_lr", PROPENSITY_LEGACY_FEATURES),
    ("demand_gbt", DEMAND_FEATURES),
    ("store_clustering_kmeans", STORE_CLUSTER_FEATURES),
])


# ---------------------------------------------------------------------------------------
# lookups
# ---------------------------------------------------------------------------------------
def feature_groups():
    return list(FEATURE_GROUPS)


def get_feature_specs(group):
    """Specs of a feature group (or alias such as ``customer``) in catalogue order."""
    key = str(group).strip().lower()
    if key in FEATURE_GROUPS:
        return list(FEATURE_GROUPS[key])
    if key in GROUP_ALIASES:
        specs = []
        seen = set()
        for member in GROUP_ALIASES[key]:
            for spec in FEATURE_GROUPS[member]:
                if spec.name in seen:
                    continue
                seen.add(spec.name)
                specs.append(spec)
        return specs
    raise KeyError("unknown feature group %r (known: %s)" % (group, ", ".join(list(FEATURE_GROUPS) +
                                                                            sorted(GROUP_ALIASES))))


def specs_for_table(table_name):
    return [spec for specs in FEATURE_GROUPS.values() for spec in specs if spec.table == table_name]


def get_feature_spec(name, group=None):
    candidates = get_feature_specs(group) if group else [s for specs in FEATURE_GROUPS.values() for s in specs]
    for spec in candidates:
        if spec.name == name:
            return spec
    raise KeyError("feature %r not in the catalogue%s" % (name, " group %s" % group if group else ""))


def feature_names(group):
    return [spec.name for spec in get_feature_specs(group)]


def model_feature_set(model_name):
    try:
        return list(MODEL_FEATURE_SETS[model_name])
    except KeyError:
        raise KeyError("no feature set for model %r (known: %s)" % (model_name, ", ".join(MODEL_FEATURE_SETS)))


def base_columns_for_model(model_name):
    """Catalogue columns a model needs (derived inputs resolved to their source columns)."""
    columns = []
    for name in model_feature_set(model_name):
        if name.startswith("pref_channel_"):
            source = "preferred_channel"
        elif name.startswith("share_"):
            source = "category_share"
        else:
            source = name
        if source not in columns:
            columns.append(source)
    return columns


def department_share_expression(department_cd):
    """Spark SQL (2.4) summing ``category_share`` over the categories of a department."""
    code = str(department_cd).upper()
    if code not in DEPARTMENTS:
        raise KeyError("unknown department %r" % department_cd)
    return DEPARTMENT_SHARE_EXPR.format(digit=code[1])


def derived_feature_expression(name):
    try:
        return DERIVED_FEATURES[name]
    except KeyError:
        raise KeyError("%r is not a derived feature" % name)


def default_values(group):
    """``{column: default}`` for ``DataFrame.fillna`` (only specs that declare a default)."""
    return collections.OrderedDict((s.name, s.default) for s in get_feature_specs(group) if s.default is not None)


def catalogue_rows():
    """Flat rows for the data dictionary export (scripts / docs)."""
    rows = []
    for group, specs in FEATURE_GROUPS.items():
        for spec in specs:
            rows.append(collections.OrderedDict([
                ("group", group), ("table", spec.table), ("feature", spec.name), ("type", spec.data_type),
                ("description", spec.description), ("min", spec.min_value), ("max", spec.max_value),
                ("allowed", ",".join(spec.allowed_values) if spec.allowed_values else None),
                ("nullable", spec.nullable), ("unit", spec.unit),
                ("models", ",".join(m for m, cols in MODEL_FEATURE_SETS.items() if spec.name in cols) or None),
            ]))
    return rows


def validate_catalogue(column_lookup=None):
    """Problems in the catalogue itself: unknown columns, type mismatches, bad model inputs.

    ``column_lookup(table) -> [(column, type)]`` defaults to schema_registry.ddl_columns.
    Returns a list of messages (empty when consistent).
    """
    if column_lookup is None:
        from store_analytics.common.schema_registry import ddl_columns
        column_lookup = ddl_columns
    problems = []
    cache = {}
    for group, specs in FEATURE_GROUPS.items():
        seen = set()
        for spec in specs:
            if spec.name in seen:
                problems.append("%s: duplicate feature %s" % (group, spec.name))
            seen.add(spec.name)
            if spec.table not in cache:
                cache[spec.table] = dict((c.lower(), str(t).lower().replace(" ", "")) for c, t in
                                         column_lookup(spec.table))
            columns = cache[spec.table]
            if spec.name.lower() not in columns:
                problems.append("%s: %s is not a column of %s" % (group, spec.name, spec.table))
            elif columns[spec.name.lower()] != spec.data_type.replace(" ", ""):
                problems.append("%s: %s is %s in %s, catalogue says %s" % (group, spec.name,
                                                                           columns[spec.name.lower()], spec.table,
                                                                           spec.data_type))
            if spec.min_value is not None and spec.max_value is not None and spec.min_value > spec.max_value:
                problems.append("%s: %s has min > max" % (group, spec.name))
    customer_columns = set(s.name for s in CUSTOMER_FEATURES)
    for model in ("churn_gbt", "propensity_category", "propensity_legacy_lr"):
        for name in base_columns_for_model(model):
            if name not in customer_columns:
                problems.append("%s: input %s is not a customer feature" % (model, name))
    demand_columns = set(s.name for s in PRODUCT_DEMAND_FEATURES)
    problems.extend("demand_gbt: input %s is not a demand feature" % n for n in DEMAND_FEATURES
                    if n not in demand_columns)
    store_columns = set(s.name for s in STORE_PERFORMANCE_FEATURES)
    problems.extend("store_clustering_kmeans: input %s is not a store feature" % n for n in STORE_CLUSTER_FEATURES
                    if n not in store_columns)
    return problems
