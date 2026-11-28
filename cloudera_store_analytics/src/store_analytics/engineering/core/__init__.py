"""
Core layer builders (synth_core): conformed dimensions, facts and the shared helpers they use.

Dimensions
    dim_date_builder       DimDateBuildJob        4-5-4 fiscal calendar, holidays, seasons
    dim_store_builder      DimStoreBuildJob       SCD1, stable store_sk, comparable-store flag
    dim_product_scd2       DimProductScd2Job      SCD2 over the product catalog
    dim_customer_scd2      DimCustomerScd2Job     SCD2 over the CRM CDC feed, soft deletes
    dim_supplier_builder   DimSupplierBuildJob    ERP supplier master over JDBC
    dim_promotion_builder  DimPromotionBuildJob   promotion calendar

Shared helpers (imported by the fact builders and the feature jobs as well)
    surrogate_keys         assign / look up surrogate keys, UNKNOWN_SK handling
    scd2_utils             change hashes and the generic SCD2 merge (apply_scd2)
    currency_conversion    daily FX rates with carry-forward, conversion to USD

Facts (fact_sales_builder, fact_returns_builder, fact_inventory_builder,
fact_loyalty_ledger_builder, web_sessionization, price_promo_bridge) live next to the
dimensions; see docs/data_model.md for the grain of every table.

As everywhere else in the package nothing is imported here: the job modules pull in
pyspark and the runners import them one at a time through jobs/step_registry.py.
"""
