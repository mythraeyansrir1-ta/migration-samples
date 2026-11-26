# hdfs_download

Tiny, fully synthetic samples of each landing feed, as they would look after
`hdfs dfs -get /data/landing/<source>/...`. Use them to eyeball formats or to seed local tests.

| file | landing path | raw table | format |
|---|---|---|---|
| `accounts_load_date=2024-03-31.csv` | `/data/landing/accounts/load_date=2024-03-31/` | `synth_raw.accounts_raw` | comma-delimited with header |
| `customers_load_date=2024-03-31.jsonl` | `/data/landing/customers/load_date=2024-03-31/` | `synth_raw.customers_raw` | JSON lines |
| `transactions_load_date=2024-03-31_batch_id=b01.psv` | `/data/landing/transactions/load_date=2024-03-31/batch_id=b01/` | `synth_raw.transactions_raw` | pipe-delimited, no header |
| `products.csv` | `/data/landing/products/` | `synth_raw.products_raw` | quoted CSV with header |
| `merchants.tsv` | `/data/landing/merchants/` | `synth_raw.merchants_raw` | tab-delimited |
| `fx_rates_load_date=2024-03-31.csv` | `/data/landing/fx_rates/load_date=2024-03-31/` | `synth_raw.fx_rates_raw` | quoted CSV |
| `interactions_event_date=2024-03-31.jsonl` | `/data/landing/interactions/event_date=2024-03-31/` | `synth_raw.interactions_raw` | JSON lines |
| `application_v3.avsc` | `/data/landing/_schemas/application_v3.avsc` | `synth_raw.applications_raw` | Avro schema |

Notes:

- `merchants.tsv` includes a header row for readability; the real (fictional) extract written by
  `ingestion/jdbc_extract_ops_db.py` does not, and the DDL does not skip one.
- Customer names are generated (`Customer 0001`), e-mails use `example.com`, phone numbers use the
  `555-010-xxxx` fictional range. No real person, account or merchant is represented.
