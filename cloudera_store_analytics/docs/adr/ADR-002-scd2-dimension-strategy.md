# ADR-002: SCD type 2 for the product and customer dimensions

| | |
|---|---|
| Status | Accepted (implemented in release 2.0.0; amended 2020-04, 2021-11) |
| Date | 2020-03-02 |
| Deciders | JDO, MRV, RBW (Retail Data Engineering); Merchandising Analytics and CRM Analytics consulted |
| Ticket | RDE-570 (amendments RDE-512, RDE-1488) |
| Related | ADR-001, `engineering/core/scd2_utils.py`, `engineering/core/dim_product_scd2.py`, `engineering/core/dim_customer_scd2.py`, `engineering/core/surrogate_keys.py` |

## Context

In 2019 all dimensions were type 1: `dim_product` and `dim_customer` were overwritten from the latest
catalog and CRM extracts every night. That produced recurring complaints:

* **Merchandising re-orgs rewrote history.** When categories moved between departments (the 2020
  hierarchy clean-up, RDE-402), last year's sales moved with them and the weekly category report no
  longer matched the numbers signed off at the time.
* **Cost and price at the time of sale.** Margin analysis needs the unit cost valid on the sale date;
  with type 1 the fact builder picked up today's cost.
* **Loyalty tier and home store at the time of purchase** are needed by CRM for campaign evaluation
  and by the churn model training (features must not leak future attributes).
* **CRM deletes.** Customers who close their account must disappear from marketing outputs, but their
  historical sales must still roll up by region and tier.

At the same time the CRM interface was moving from daily full extracts to change data capture (CDC,
RDE-640), which delivers several changes per customer and day, sometimes out of order.

## Decision

1. `dim_product` (natural key `sku_id`) and `dim_customer` (natural key `customer_ref`) are **SCD type
   2**. `dim_store`, `dim_supplier` and `dim_promotion` stay type 1; `dim_date` is static.
2. Version layout shared by both: `<entity>_sk`, natural key, tracked and type-1 attributes,
   `scd_hash` (SHA-256 over the tracked attributes), `effective_start_ts`, `effective_end_ts`
   (`9999-12-31 23:59:59` when open), `is_current`, `load_ts`; `dim_customer` adds `is_deleted`.
3. One implementation, `engineering/core/scd2_utils.py` (`compute_scd_hash`, `apply_scd2` returning
   `Scd2Result`), used by `DimProductScd2Job` and `DimCustomerScd2Job`. The merge computes the
   complete new dimension and the job overwrites the table (no in-place updates - Spark 2.4 cannot
   update Hive tables, and the dimensions are small enough).
4. Versions are effective at the source change timestamp (`cdc_ts` for customers, catalog effective
   date for products). Several changes in one batch become a chain of versions; a record identical to
   the previous version is dropped.
5. Surrogate keys are BIGINT, dense and **never reused**; a rebuild keeps existing keys
   (`engineering/core/surrogate_keys.py`). `-1` is the unknown member.
6. Fact builders resolve `product_sk` / `customer_sk` **as of the event timestamp** and keep the
   natural keys in the fact.
7. Consumers that want current attributes read `v_product_current` / `v_customer_current`, never
   `is_current = true` on the table directly (the customer view also hides deleted customers).
8. Amendment 2020-04 (RDE-512): CRM deletes (`cdc_op = D`) are **soft** - a new version with
   `is_deleted = true`; physical deletes were removed. Amendment 2021-03 (RDE-1290): the delete
   version also drops names, hashes and the street line.
9. Amendment 2021-11 (RDE-1488): records older than the open version are **ignored** rather than
   inserted into history. The CRM replays the last 48 hours after an outage; re-ordering history would
   change surrogate keys that facts already reference.

## Consequences

Positive:

* Reports by hierarchy and margin by cost are reproducible for any past date.
* Churn and LTV training use attributes as of the snapshot date, without leakage.
* Deleted customers vanish from CRM outputs (customer 360, score publication) while history stays
  consistent.
* One tested merge implementation instead of two hand-written ones.

Negative / accepted costs:

* Facts must be joined on surrogate keys or as-of; naive joins on `sku_id` to `dim_product` multiply
  rows. Analysts are pointed to `v_sales_enriched` and the current views.
* Department year-over-year reports now show the **as-of** hierarchy in facts but the marts aggregate
  on the current hierarchy; a mart-level as-of option is still being discussed.
* Back-dated corrections from the CRM (older than the open version) are ignored and need a manual
  dimension repair.
* A full overwrite per run: `dim_customer` (~40M members plus history) takes up to 75 minutes
  (`config/sla.yaml`). Acceptable for a nightly job; would not be for intraday updates.
* `dim_customer` was later bucketed by `loyalty_id` for a Hive join (RDE-1240). Spark 2.4 does not
  write Hive buckets, so the bucketing is advisory (see the data model page).
* `age_band` is type 1 on every version so New Year's Day does not open 40M versions; any new derived
  attribute has to be classified as tracked or type 1 explicitly.

## Alternatives considered

* **Type 1 plus snapshot tables** (daily full copy of the dimension). Rejected: 40M customers x 365
  days, and still no exact validity intervals.
* **Type 2 for customers only, type 1 + hierarchy history table for products.** Rejected as two
  mechanisms for one problem.
* **Hive ACID MERGE** for the dimension updates. Rejected: Spark 2.4 cannot read or write ACID tables
  reliably, and the core layer is external Parquet (ADR-001).
