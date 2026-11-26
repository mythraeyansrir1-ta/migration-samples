from synthmart.common import paths


def test_join_keeps_leading_slash_and_strips_duplicates():
    assert paths.join("/data/", "/landing/", "accounts") == "/data/landing/accounts"
    assert paths.join("relative", "x") == "relative/x"


def test_partition_path_preserves_keyword_order():
    out = paths.partition_path("/data/curated/stage/transactions_stg", txn_date="2024-03-31", batch_id="b01")
    assert out == "/data/curated/stage/transactions_stg/txn_date=2024-03-31/batch_id=b01"


def test_landing_and_archive_paths():
    assert paths.landing_path("accounts") == "/data/landing/accounts"
    assert paths.landing_path("accounts", "2024-03-31") == "/data/landing/accounts/load_date=2024-03-31"
    assert paths.archive_path("accounts", "2024-03-31") == "/data/landing/_archive/accounts/load_date=2024-03-31"


def test_feature_export_model_paths():
    assert paths.feature_path("feat_txn_velocity", "2024-03-31") == \
        "/user/analytics/features/feat_txn_velocity/feature_date=2024-03-31"
    assert paths.export_path("customer_360", "2024-03-31") == \
        "/data/curated/exports/customer_360/run_date=2024-03-31"
    assert paths.model_path("risk_pd", "v7") == "/user/analytics/models/risk_pd/v7"
    assert paths.checkpoint_path("ingest_transactions") == "/user/analytics/checkpoints/ingest_transactions"


def test_hdfs_uri_and_success_marker():
    assert paths.hdfs_uri("/data/landing") == "hdfs://synthns/data/landing"
    assert paths.hdfs_uri("hdfs://other/x") == "hdfs://other/x"
    assert paths.success_marker("/data/landing/accounts/load_date=2024-03-31").endswith("/_SUCCESS")
