"""
Store clustering (``store_clustering_kmeans``): k-means over fiscal period store KPIs.

Clusters drive the store-cluster dimension of basket affinity, price elasticity and the
market basket recommendations, and the cluster panels of the exec dashboard.  Two ways in:

``assign_store_clusters(spark, features_df, ..., centroids=None)``
    With ``centroids`` (the published model) every store is assigned to the nearest
    centroid in pure Python - no Spark ML model needs to be loaded on the cluster, and the
    result is deterministic, so ids stay stable from one fiscal period to the next.
    Without centroids k-means is fitted on the frame (pyspark.ml VectorAssembler +
    StandardScaler + KMeans) and the cluster ids are put into a canonical order so a refit
    produces the same ids/labels for the same shape of data.

``StoreClusteringJob`` (``train_store_clustering``)
    Retrains on the average KPIs of the last 12 completed fiscal periods, aligns the new
    ids with the champion's (maximum store overlap, as in the 2024.02 retrain notebook)
    and publishes ``centroids.json`` + ``manifest.json`` under
    ``/data/synthmart/models/store_clustering_kmeans/<version>/``.  Promotion is a config
    change (``models.store_clustering_kmeans.champion_version``), never automatic.

Centroid payload (centroids.json)::

    {"model_name": ..., "version": "2024.02", "k": 6, "features": [...],
     "transform": {"log1p": [...], "mean": [...], "std": [...]},
     "centroids": [[...], ...],            # standardized space, one row per cluster id
     "labels": {"0": "HYPER_DESTINATION", ...}}

``assign_store_clusters`` also accepts the bare ``centroids`` list (what
features.store_performance_features extracts from the payload).  The transform is then
estimated from the frame itself, and the centroid dimension must match ``feature_cols``.
"""
import collections
import json
import logging
import math

from store_analytics.common.constants import ONLINE_DC_STORE_ID
from store_analytics.common.date_utils import format_fiscal_period_id, trailing_fiscal_periods, utc_now
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

MODEL_NAME = "store_clustering_kmeans"
DEFAULT_K = 6
DEFAULT_SEED = 42
DEFAULT_MAX_ITER = 50

#: average fiscal period KPIs of synth_features.store_performance_features
DEFAULT_CLUSTER_FEATURES = (
    "net_sales_amt",
    "comp_sales_growth_pct",
    "txn_count",
    "avg_ticket",
    "units_per_txn",
    "margin_pct",
    "loyalty_penetration_pct",
    "sales_per_sqft",
    "return_rate",
)
#: heavily right-skewed volume features are log1p-transformed before scaling
LOG_FEATURES = ("net_sales_amt", "txn_count", "sales_per_sqft")

#: business labels of the six clusters (merchandising planning, RDE-2412)
CLUSTER_LABELS = collections.OrderedDict([
    (0, "HYPER_DESTINATION"),
    (1, "SUBURBAN_FAMILY"),
    (2, "URBAN_CONVENIENCE"),
    (3, "VALUE_RURAL"),
    (4, "PREMIUM_METRO"),
    (5, "LOW_VOLUME_EXPRESS"),
])
UNASSIGNED_CLUSTER_ID = -1
UNASSIGNED_LABEL = "UNASSIGNED"

_PREFIX = "_kc_"
_RAW_VECTOR = "_kc_raw_vector"
_STD_VECTOR = "_kc_std_vector"
_RAW_CLUSTER = "_kc_raw_cluster"


def default_label(cluster_id, k):
    if k == DEFAULT_K and cluster_id in CLUSTER_LABELS:
        return CLUSTER_LABELS[cluster_id]
    return "CLUSTER_%d" % cluster_id


# ---------------------------------------------------------------------------------------
# the model (pure Python)
# ---------------------------------------------------------------------------------------
class ClusterModel(object):
    """Centroids in standardized space plus the transform that leads there."""

    def __init__(self, features, centroids, log1p=(), mean=None, std=None, labels=None, version=None):
        self.features = list(features)
        self.centroids = [[float(v) for v in row] for row in centroids]
        if not self.centroids:
            raise ValueError("no centroids given")
        bad = [i for i, row in enumerate(self.centroids) if len(row) != len(self.features)]
        if bad:
            raise ValueError("centroid(s) %s do not have %d dimensions (features %s)"
                             % (bad, len(self.features), ", ".join(self.features)))
        self.log1p = [f for f in self.features if f in set(log1p or ())]
        self.mean = [float(v) for v in (mean if mean is not None else [0.0] * len(self.features))]
        self.std = [float(v) for v in (std if std is not None else [1.0] * len(self.features))]
        if len(self.mean) != len(self.features) or len(self.std) != len(self.features):
            raise ValueError("transform mean/std must have one entry per feature")
        k = len(self.centroids)
        labels = dict((int(key), value) for key, value in (labels or {}).items())
        self.labels = collections.OrderedDict((i, labels.get(i) or default_label(i, k)) for i in range(k))
        self.version = version

    @property
    def k(self):
        return len(self.centroids)

    @classmethod
    def from_payload(cls, payload):
        if isinstance(payload, (str, bytes)):
            payload = json.loads(payload)
        if not isinstance(payload, dict) or "centroids" not in payload or "features" not in payload:
            raise ValueError("centroid payload needs 'features' and 'centroids'")
        transform = payload.get("transform") or {}
        return cls(payload["features"], payload["centroids"], log1p=transform.get("log1p") or (),
                   mean=transform.get("mean"), std=transform.get("std"), labels=payload.get("labels"),
                   version=payload.get("version"))

    def transform_values(self, values):
        point = []
        for index, name in enumerate(self.features):
            raw = values[index] if index < len(values) else None
            try:
                value = float(raw)
                if math.isnan(value):
                    raise ValueError
            except (TypeError, ValueError):
                point.append(0.0)  # missing -> the training mean, i.e. 0 after scaling
                continue
            if name in self.log1p:
                value = math.log1p(max(value, 0.0))
            std = self.std[index] if self.std[index] else 1.0
            point.append((value - self.mean[index]) / std)
        return point

    def assign_values(self, values):
        """Nearest centroid (squared euclidean); ties go to the lower id."""
        point = self.transform_values(values)
        best, best_distance = 0, None
        for cluster_id, centroid in enumerate(self.centroids):
            distance = sum((p - c) ** 2 for p, c in zip(point, centroid))
            if best_distance is None or distance < best_distance - 1e-12:
                best, best_distance = cluster_id, distance
        return best, best_distance

    def assign(self, row):
        values = [row.get(name) for name in self.features] if isinstance(row, dict) else list(row)
        cluster_id, _ = self.assign_values(values)
        return cluster_id, self.labels.get(cluster_id)

    def reordered(self, mapping, labels=None):
        """New model whose id ``mapping[old_id]`` holds the old centroid ``old_id``."""
        if sorted(mapping.keys()) != list(range(self.k)) or sorted(mapping.values()) != list(range(self.k)):
            raise ValueError("mapping must be a permutation of 0..%d" % (self.k - 1))
        centroids = [None] * self.k
        new_labels = {}
        for old_id, new_id in mapping.items():
            centroids[new_id] = self.centroids[old_id]
            new_labels[new_id] = (labels or {}).get(new_id) or self.labels.get(old_id)
        return ClusterModel(self.features, centroids, self.log1p, self.mean, self.std, new_labels, self.version)

    def to_payload(self, **extra):
        payload = collections.OrderedDict([
            ("model_name", MODEL_NAME),
            ("version", self.version),
            ("k", self.k),
            ("features", list(self.features)),
            ("transform", collections.OrderedDict([("log1p", list(self.log1p)),
                                                   ("mean", [round(v, 8) for v in self.mean]),
                                                   ("std", [round(v, 8) for v in self.std])])),
            ("centroids", [[round(v, 6) for v in row] for row in self.centroids]),
            ("labels", collections.OrderedDict((str(i), label) for i, label in self.labels.items())),
        ])
        payload.update(extra)
        return payload


# ---------------------------------------------------------------------------------------
# frame preparation
# ---------------------------------------------------------------------------------------
def _check_features(features_df, feature_cols):
    missing = [c for c in feature_cols if c not in features_df.columns]
    if missing:
        raise ValueError("feature column(s) missing from the store frame: %s" % ", ".join(missing))


def _frame_transform(features_df, feature_cols):
    """Training-style transform (log1p + population mean/std) estimated from the frame."""
    from pyspark.sql import functions as F

    exprs = []
    for name in feature_cols:
        value = F.col(name).cast("double")
        if name in LOG_FEATURES:
            value = F.log1p(F.greatest(value, F.lit(0.0)))
        exprs.extend([F.avg(value).alias("m_" + name), F.stddev_pop(value).alias("s_" + name)])
    row = features_df.agg(*exprs).collect()[0]
    mean = [float(row["m_" + n]) if row["m_" + n] is not None else 0.0 for n in feature_cols]
    std = [float(row["s_" + n]) if row["s_" + n] else 1.0 for n in feature_cols]
    return [n for n in feature_cols if n in LOG_FEATURES], mean, std


def resolve_model(features_df, centroids, feature_cols):
    """Turn whatever was passed as ``centroids`` into a :class:`ClusterModel`."""
    if isinstance(centroids, ClusterModel):
        model = centroids
    elif hasattr(centroids, "centroids") and hasattr(centroids, "features"):
        # scoring.model_loader.CentroidModel
        model = ClusterModel(centroids.features, centroids.centroids, getattr(centroids, "log1p", ()),
                             getattr(centroids, "mean", None), getattr(centroids, "std", None),
                             getattr(centroids, "labels", None))
    elif isinstance(centroids, (str, bytes)) or (isinstance(centroids, dict) and "features" in centroids):
        model = ClusterModel.from_payload(centroids)
    elif isinstance(centroids, dict) and "centroids" in centroids:
        return resolve_model(features_df, centroids["centroids"], feature_cols)
    else:
        rows = [list(r) for r in centroids]
        log1p, mean, std = _frame_transform(features_df, feature_cols)
        LOG.warning("Bare centroid list given; standardizing %d features with the frame's own statistics",
                    len(feature_cols))
        model = ClusterModel(feature_cols, rows, log1p, mean, std)
    if list(feature_cols) != model.features:
        LOG.info("Assigning with the model's features %s (requested %s)", model.features, list(feature_cols))
    return model


def assign_with_model(features_df, model):
    """Add store_cluster_id / cluster_label by nearest centroid (Python UDF, no ML model)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType

    _check_features(features_df, model.features)
    assign = F.udf(lambda values: int(model.assign_values(values or [])[0]), IntegerType())
    label_map = F.create_map(*[item for cid, label in model.labels.items() for item in (F.lit(cid), F.lit(label))])
    vector = F.array(*[F.col(c).cast("double") for c in model.features])
    return (features_df.withColumn("store_cluster_id", assign(vector))
                       .withColumn("cluster_label", label_map[F.col("store_cluster_id")]))


# ---------------------------------------------------------------------------------------
# fitting
# ---------------------------------------------------------------------------------------
def canonical_cluster_order(centers, feature_cols):
    """Map raw k-means ids to canonical ids from the centroid profiles (standardized space).

    For k = 6 the planning labels are recognised from the profiles: largest sales ->
    HYPER_DESTINATION, smallest -> LOW_VOLUME_EXPRESS, then the densest (sales per sq ft)
    -> URBAN_CONVENIENCE, the highest ticket -> PREMIUM_METRO, and of the last two the
    larger -> SUBURBAN_FAMILY, the other VALUE_RURAL.  Other k: ids by sales descending.
    """
    index = dict((name, i) for i, name in enumerate(feature_cols))
    sales = "net_sales_amt" if "net_sales_amt" in index else feature_cols[0]

    def value(cluster, feature):
        return centers[cluster][index[feature]] if feature in index else 0.0

    k = len(centers)
    if k != DEFAULT_K:
        ranked = sorted(range(k), key=lambda c: (-value(c, sales), c))
        return dict((raw, new) for new, raw in enumerate(ranked))
    remaining = set(range(k))

    def take(key):
        chosen = max(sorted(remaining), key=key)
        remaining.discard(chosen)
        return chosen

    hyper = take(lambda c: value(c, sales))
    low = take(lambda c: -value(c, sales))
    urban = take(lambda c: value(c, "sales_per_sqft") - 0.25 * value(c, "units_per_txn"))
    premium = take(lambda c: value(c, "avg_ticket") + 0.5 * value(c, "margin_pct"))
    suburban = take(lambda c: value(c, sales))
    rural = remaining.pop()
    return {hyper: 0, suburban: 1, urban: 2, rural: 3, premium: 4, low: 5}


def train_store_clusters(spark, features_df, feature_cols=None, k=DEFAULT_K, seed=DEFAULT_SEED,
                         max_iter=DEFAULT_MAX_ITER):
    """Fit k-means; returns ``(assigned_df, ClusterModel, stats)``.

    Missing feature values are imputed with the column mean before scaling.  ``stats``
    holds ``inertia`` (training cost, standardized space) and ``cluster_sizes`` by final id.
    """
    from pyspark.ml import Pipeline
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.feature import StandardScaler, VectorAssembler
    from pyspark.sql import functions as F

    feature_cols = list(feature_cols or DEFAULT_CLUSTER_FEATURES)
    _check_features(features_df, feature_cols)
    k = int(k)
    rows = features_df.count()
    if rows < k:
        raise ValueError("cannot fit %d clusters on %d stores" % (k, rows))
    means = features_df.agg(*[F.avg(F.col(c).cast("double")).alias(c) for c in feature_cols]).collect()[0]
    prepared = features_df
    for name in feature_cols:
        value = F.coalesce(F.col(name).cast("double"), F.lit(float(means[name] or 0.0)))
        if name in LOG_FEATURES:
            value = F.log1p(F.greatest(value, F.lit(0.0)))
        prepared = prepared.withColumn(_PREFIX + name, value)

    assembler = VectorAssembler(inputCols=[_PREFIX + c for c in feature_cols], outputCol=_RAW_VECTOR)
    scaler = StandardScaler(inputCol=_RAW_VECTOR, outputCol=_STD_VECTOR, withMean=True, withStd=True)
    kmeans = KMeans(featuresCol=_STD_VECTOR, predictionCol=_RAW_CLUSTER, k=k, seed=int(seed), maxIter=int(max_iter))
    fitted = Pipeline(stages=[assembler, scaler, kmeans]).fit(prepared)
    scaler_model, kmeans_model = fitted.stages[1], fitted.stages[2]
    centers = [[float(v) for v in center] for center in kmeans_model.clusterCenters()]
    if len(centers) < k:
        raise ValueError("k-means returned %d centers for k=%d (duplicate stores?)" % (len(centers), k))

    order = canonical_cluster_order(centers, feature_cols)
    raw_model = ClusterModel(feature_cols, centers, [c for c in feature_cols if c in LOG_FEATURES],
                             [float(v) for v in scaler_model.mean], [float(v) for v in scaler_model.std])
    model = raw_model.reordered(order, labels=dict((i, default_label(i, k)) for i in range(k)))

    mapping = F.create_map(*[item for raw, new in order.items() for item in (F.lit(raw), F.lit(new))])
    label_map = F.create_map(*[item for cid, label in model.labels.items() for item in (F.lit(cid), F.lit(label))])
    assigned = (fitted.transform(prepared)
                .withColumn("store_cluster_id", mapping[F.col(_RAW_CLUSTER)].cast("int"))
                .withColumn("cluster_label", label_map[F.col("store_cluster_id")]))
    assigned = assigned.select(*(list(features_df.columns) + ["store_cluster_id", "cluster_label"]))

    stats = collections.OrderedDict([("rows", rows), ("k", k), ("seed", int(seed))])
    summary = getattr(kmeans_model, "summary", None) if kmeans_model.hasSummary else None
    if summary is not None:
        stats["inertia"] = round(float(getattr(summary, "trainingCost", float("nan"))), 4)
        sizes = list(summary.clusterSizes)
        stats["cluster_sizes"] = dict((order[raw], int(size)) for raw, size in enumerate(sizes))
    return assigned, model, stats


def assign_store_clusters(spark, features_df, feature_cols=None, k=6, seed=42, centroids=None):
    """Add ``store_cluster_id`` (INT) and ``cluster_label`` (STRING) to a one-row-per-store frame.

    ``centroids`` may be a centroid payload (dict or JSON text), a :class:`ClusterModel`, a
    scoring.model_loader ``CentroidModel`` or a bare list of centroid rows.  Without it,
    k-means with ``k`` clusters and ``seed`` is fitted on ``features_df``.
    """
    feature_cols = list(feature_cols or DEFAULT_CLUSTER_FEATURES)
    if centroids is not None:
        model = resolve_model(features_df, centroids, feature_cols)
        if k and model.k != int(k):
            LOG.warning("Published model has %d clusters, k=%s requested; using the model", model.k, k)
        return assign_with_model(features_df, model)
    assigned, _, stats = train_store_clusters(spark, features_df, feature_cols, k=k, seed=seed)
    LOG.info("Fitted %d store clusters on %d stores (inertia %s)", stats["k"], stats["rows"], stats.get("inertia"))
    return assigned


def cluster_profiles(assigned_df, feature_cols=None):
    """Average features and store count per cluster (for the manifest and the notebooks)."""
    from pyspark.sql import functions as F

    feature_cols = list(feature_cols or DEFAULT_CLUSTER_FEATURES)
    return (assigned_df.groupBy("store_cluster_id", "cluster_label")
            .agg(F.count(F.lit(1)).alias("stores"),
                 *[F.round(F.avg(F.col(c).cast("double")), 4).alias(c) for c in feature_cols])
            .orderBy("store_cluster_id"))


def align_cluster_ids(new_pairs, old_pairs, k):
    """Greedy new->old id mapping by store overlap (``[(store_id, cluster_id)]`` inputs).

    New clusters without an overlapping old cluster take the remaining old ids in order.
    Returns ``(mapping, stores_keeping_cluster, stores_compared)``.
    """
    old = dict(old_pairs)
    overlap = collections.Counter()
    for store_id, new_id in new_pairs:
        if store_id in old and old[store_id] is not None and 0 <= int(old[store_id]) < k:
            overlap[(int(new_id), int(old[store_id]))] += 1
    mapping, used = {}, set()
    for (new_id, old_id), _count in sorted(overlap.items(), key=lambda item: (-item[1], item[0])):
        if new_id not in mapping and old_id not in used:
            mapping[new_id] = old_id
            used.add(old_id)
    free = [i for i in range(k) if i not in used]
    for new_id in range(k):
        if new_id not in mapping:
            mapping[new_id] = free.pop(0)
    compared = sum(1 for store_id, _ in new_pairs if store_id in old)
    kept = sum(1 for store_id, new_id in new_pairs if store_id in old and mapping[int(new_id)] == old[store_id])
    return mapping, kept, compared


# ---------------------------------------------------------------------------------------
# training job
# ---------------------------------------------------------------------------------------
class StoreClusteringJob(SparkJob):
    """Retrain the store clusters on trailing fiscal period KPIs and publish the centroids."""

    job_name = "train_store_clustering"
    pipeline = "market_basket"
    input_tables = (Tables.FEAT_STORE_PERFORMANCE, Tables.DIM_STORE)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/models/store_clustering_kmeans",)
    spark_profile = "small"

    def model_setting(self, key, default=None):
        return self.config.get("models.%s.%s" % (MODEL_NAME, key), default)

    def training_periods(self):
        explicit = self.param("periods", cast=list)
        if explicit:
            return explicit
        n = self.param("training_periods", 12, cast=int)
        return [format_fiscal_period_id(p.fiscal_year, p.fiscal_period)
                for p in trailing_fiscal_periods(self.run_date, n, include_current=False)]

    def build_training_frame(self, periods, feature_cols, min_periods):
        from pyspark.sql import functions as F

        perf = (self.read_table(Tables.FEAT_STORE_PERFORMANCE, {"fiscal_period_id": list(periods)})
                    .groupBy("store_id")
                    .agg(F.count(F.lit(1)).alias("periods_observed"),
                         *[F.avg(F.col(c).cast("double")).alias(c) for c in feature_cols]))
        stores = (self.read_table(Tables.DIM_STORE, columns=["store_id", "store_format", "region_cd", "is_active"])
                      .where(F.col("is_active") & (F.col("store_format") != "ONLINE_DC")
                             & (F.col("store_id") != ONLINE_DC_STORE_ID)))
        frame = perf.join(stores.drop("is_active"), "store_id").where(F.col("periods_observed") >= int(min_periods))
        # stores missing a KPI (e.g. comp growth before they are comparable) get their format's median
        medians = frame.groupBy("store_format").agg(
            *[F.expr("percentile_approx(`%s`, 0.5)" % c).alias("_med_" + c) for c in feature_cols])
        frame = frame.join(medians, "store_format", "left")
        for c in feature_cols:
            frame = frame.withColumn(c, F.coalesce(F.col(c), F.col("_med_" + c)))
        winsor = float(self.param("winsorize_pct", self.model_setting("winsorize_pct", 0.0), cast=float) or 0.0)
        if winsor > 0:
            from store_analytics.analytics.statistical_utils import winsorize
            for c in feature_cols:
                frame = winsorize(frame, c, lower=winsor, upper=1.0 - winsor)
        return frame.drop(*["_med_" + c for c in feature_cols])

    def champion_assignment(self, frame):
        """``(payload, [(store_id, cluster_id)])`` of the current champion, or ``(None, None)``."""
        champion = self.model_setting("champion_version")
        if not champion:
            return None, None
        from store_analytics.common.hdfs_utils import HdfsClient
        try:
            payload = HdfsClient(self.config).read_json(self.paths.model_artifact(MODEL_NAME, champion,
                                                                                  "centroids.json"))
            model = ClusterModel.from_payload(payload)
            assigned = assign_with_model(frame, model)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.warning("Champion %s centroids unusable for alignment: %s", champion, exc)
            return None, None
        pairs = [(r["store_id"], r["store_cluster_id"]) for r in assigned.select("store_id", "store_cluster_id")
                 .collect()]
        return payload, pairs

    def execute(self):
        feature_cols = self.param("features", cast=list) or list(self.model_setting("features")
                                                                 or DEFAULT_CLUSTER_FEATURES)
        k = int(self.param("k", self.model_setting("k", DEFAULT_K), cast=int))
        seed = int(self.param("seed", DEFAULT_SEED, cast=int))
        min_periods = int(self.param("min_periods", 4, cast=int))
        min_cluster_size = int(self.param("min_cluster_size", self.model_setting("min_cluster_size", 1), cast=int))
        version = self.param("version") or "%d.%02d" % (self.run_date.year, self.run_date.month)
        if version == self.model_setting("champion_version") and not self.param("overwrite", False, cast=bool):
            raise ConfigError("version %s is the champion; pass --param version=... or overwrite=true" % version,
                              key="version")
        periods = self.training_periods()
        self.logger.info("Training %s %s: k=%d on %s..%s (%d periods)", MODEL_NAME, version, k, periods[0],
                         periods[-1], len(periods))

        frame = self.persist(self.build_training_frame(periods, feature_cols, min_periods))
        stores = frame.count()
        if stores < k:
            return self.skip("only %d eligible stores for k=%d" % (stores, k), stores=stores)
        assigned, model, stats = train_store_clusters(self.spark, frame, feature_cols, k=k, seed=seed)
        assigned = self.persist(assigned)
        pairs = [(r["store_id"], r["store_cluster_id"]) for r in assigned.select("store_id", "store_cluster_id")
                 .collect()]

        stability = None
        champion_payload, old_pairs = (None, None)
        if self.param("align_with_champion", True, cast=bool):
            champion_payload, old_pairs = self.champion_assignment(frame)
        if old_pairs:
            mapping, kept, compared = align_cluster_ids(pairs, old_pairs, k)
            old_labels = dict((int(key), value) for key, value in (champion_payload.get("labels") or {}).items())
            model = model.reordered(mapping, labels=old_labels)
            pairs = [(store_id, mapping[int(cid)]) for store_id, cid in pairs]
            if "cluster_sizes" in stats:
                stats["cluster_sizes"] = dict((mapping[cid], size) for cid, size in stats["cluster_sizes"].items())
            stability = round(100.0 * kept / compared, 2) if compared else None
            self.logger.info("Aligned ids with champion: %s; %s%% of %d stores keep their cluster",
                             mapping, stability, compared)
        model.version = version

        sizes = collections.Counter(cid for _, cid in pairs)
        smallest = min(sizes.get(i, 0) for i in range(k))
        status_note = None
        if smallest < min_cluster_size:
            status_note = "smallest cluster has %d stores (< %d)" % (smallest, min_cluster_size)
            self.logger.warning("Not publishing as a candidate without review: %s", status_note)

        payload = model.to_payload(
            trained_on=collections.OrderedDict([("periods", list(periods)), ("stores", stores), ("seed", seed),
                                                ("min_periods", min_periods)]),
            cluster_sizes=dict((str(i), sizes.get(i, 0)) for i in range(k)),
            inertia=stats.get("inertia"),
            id_mapping_from=self.model_setting("champion_version") if old_pairs else None,
            created_by=self.job_name,
            created_ts=utc_now().strftime("%Y-%m-%d %H:%M:%S"),
            run_id=self.run_id,
        )
        self.publish(version, payload, pairs, stability, status_note)
        metrics = collections.OrderedDict([
            ("version", version), ("stores", stores), ("k", k), ("inertia", stats.get("inertia")),
            ("smallest_cluster", smallest), ("stability_pct", stability),
        ])
        if status_note:
            metrics["status"] = "PARTIAL"
            metrics["partial_reason"] = status_note
        return metrics

    def publish(self, version, payload, pairs, stability, status_note):
        from store_analytics.common.hdfs_utils import HdfsClient

        client = HdfsClient(self.config, dry_run=self.dry_run)
        model_dir = self.paths.model_dir(MODEL_NAME, version)
        centroids_path = self.paths.model_artifact(MODEL_NAME, version, "centroids.json")
        manifest = collections.OrderedDict([
            ("model_name", MODEL_NAME), ("version", version), ("artifact_type", "centroids_json"),
            ("artifact", centroids_path), ("features", payload["features"]), ("k", payload["k"]),
            ("stability_vs_champion_pct", stability), ("review_note", status_note),
            ("created_ts", payload["created_ts"]), ("run_id", self.run_id),
        ])
        assignments = "store_id,store_cluster_id\n" + "".join("%s,%d\n" % (s, c) for s, c in sorted(pairs))
        client.write_text(centroids_path, json.dumps(payload, indent=2))
        client.write_text("%s/manifest.json" % model_dir, json.dumps(manifest, indent=2))
        client.write_text("%s/assignments.csv" % model_dir, assignments)
        self.logger.info("Published %s %s to %s", MODEL_NAME, version, model_dir)
        return centroids_path
