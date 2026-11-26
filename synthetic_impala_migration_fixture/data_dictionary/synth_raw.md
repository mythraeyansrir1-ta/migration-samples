# SYNTH_RAW

Landing-zone external tables over delivered files.

_Synthetic data dictionary. Every column below is fictional._

## synth_raw.accounts_raw

Daily account extract delivered as comma-delimited text.

- Type: external (TEXTFILE)
- HDFS location: `/data/landing/accounts`
- Partitioned by: `load_date`
- DDL: `sql/ddl/01_synth_raw_tables.hql`

| column | type |
|---|---|
| account_id | `STRING` |
| customer_id | `STRING` |
| product_code | `STRING` |
| branch_code | `STRING` |
| open_date | `STRING` |
| close_date | `STRING` |
| status | `STRING` |
| credit_limit | `STRING` |
| current_balance | `STRING` |
| currency_code | `STRING` |

## synth_raw.customers_raw

Customer profile feed delivered as JSON lines.

- Type: external (TEXTFILE)
- HDFS location: `/data/landing/customers`
- Partitioned by: `load_date`
- DDL: `sql/ddl/01_synth_raw_tables.hql`

| column | type |
|---|---|
| customer_id | `STRING` |
| first_name | `STRING` |
| last_name | `STRING` |
| birth_year | `INT` |
| email | `STRING` |
| phone_numbers | `ARRAY<STRING>` |
| address | `STRUCT<line1:STRING,city:STRING,region:STRING,postal_code:STRING,country:STRING>` |
| segment | `STRING` |
| created_ts | `STRING` |

## synth_raw.transactions_raw

Pipe-delimited card and transfer transactions, several batches per day.

- Type: external (TEXTFILE)
- HDFS location: `/data/landing/transactions`
- Partitioned by: `load_date`, `batch_id`
- DDL: `sql/ddl/01_synth_raw_tables.hql`

| column | type |
|---|---|
| txn_id | `STRING` |
| account_id | `STRING` |
| merchant_id | `STRING` |
| txn_ts | `STRING` |
| amount | `STRING` |
| currency_code | `STRING` |
| channel | `STRING` |
| txn_type | `STRING` |
| status | `STRING` |

## synth_raw.products_raw

Product reference list (quoted CSV).

- Type: external (TEXTFILE)
- HDFS location: `/data/landing/products`
- DDL: `sql/ddl/01_synth_raw_tables.hql`

| column | type |
|---|---|
| product_code | `STRING` |
| product_name | `STRING` |
| product_family | `STRING` |
| interest_rate | `STRING` |
| annual_fee | `STRING` |
| launch_date | `STRING` |
| is_active | `STRING` |

## synth_raw.applications_raw

Credit application events serialized as Avro.

- Type: external (AVRO)
- HDFS location: `/data/landing/applications`
- Partitioned by: `load_date`
- DDL: `sql/ddl/01_synth_raw_tables.hql`

| column | type |
|---|---|
| application_id | `STRING` |
| customer_id | `STRING` |
| product_code | `STRING` |
| channel | `STRING` |
| requested_amount | `DOUBLE` |
| submitted_ts | `STRING` |
| decision | `STRING` |
| decision_ts | `STRING` |
| attributes | `MAP<STRING,STRING>` |

## synth_raw.interactions_raw

Customer contact-centre and app interaction events (JSON lines).

- Type: external (TEXTFILE)
- HDFS location: `/data/landing/interactions`
- Partitioned by: `event_date`
- DDL: `sql/ddl/01_synth_raw_tables.hql`

| column | type |
|---|---|
| interaction_id | `STRING` |
| customer_id | `STRING` |
| channel | `STRING` |
| interaction_type | `STRING` |
| event_ts | `STRING` |
| duration_seconds | `INT` |
| sentiment_score | `DOUBLE` |
| tags | `ARRAY<STRING>` |

## synth_raw.merchants_raw

Tab-delimited merchant reference extracted from the operations database.

- Type: external (TEXTFILE)
- HDFS location: `/data/landing/merchants`
- DDL: `sql/ddl/01_synth_raw_tables.hql`

| column | type |
|---|---|
| merchant_id | `STRING` |
| merchant_name | `STRING` |
| category_code | `STRING` |
| city | `STRING` |
| region | `STRING` |
| onboard_date | `STRING` |

## synth_raw.branches_raw

Branch reference list.

- Type: external (TEXTFILE)
- HDFS location: `/data/landing/branches`
- DDL: `sql/ddl/01_synth_raw_tables.hql`

| column | type |
|---|---|
| branch_code | `STRING` |
| branch_name | `STRING` |
| region | `STRING` |
| opened_date | `STRING` |

## synth_raw.fx_rates_raw

Daily reference FX rates (quoted CSV).

- Type: external (TEXTFILE)
- HDFS location: `/data/landing/fx_rates`
- Partitioned by: `load_date`
- DDL: `sql/ddl/01_synth_raw_tables.hql`

| column | type |
|---|---|
| rate_date | `STRING` |
| from_currency | `STRING` |
| to_currency | `STRING` |
| rate | `STRING` |

## synth_raw.bureau_scores_raw

Synthetic external bureau score deliveries.

- Type: external (PARQUET)
- HDFS location: `/data/landing/bureau`
- Partitioned by: `batch_id`
- DDL: `sql/ddl/01_synth_raw_tables.hql`

| column | type |
|---|---|
| customer_id | `STRING` |
| bureau_score | `INT` |
| score_band | `STRING` |
| inquiry_count_6m | `INT` |
| delinquency_flags | `ARRAY<STRING>` |
| report_date | `STRING` |
