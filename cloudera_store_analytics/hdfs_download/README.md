# hdfs_download — sample extract for offline development

This folder is a small, scrubbed copy of one business day (**2024-01-15**, FY2023 P12) pulled from the
`cdh-prod` landing zone with `hdfs dfs -get` and then down-sampled so it can live in the repository.
Everything in here is synthetic: SynthMart customers, stores, prices and suppliers are generated test
identities, and no file contains production data.

It is used by:

* exploration notebooks under `Jupyter_Notebooks/exploration/` (read with pandas),
* local smoke runs of the ingestion jobs (`--param landing_root=hdfs_download/landing`),
* ad-hoc parser checks when an upstream system changes a layout (see `docs/operations_runbook.md`).

Unit tests do **not** depend on these files; they build their own frames through `tests/sa_testkit`.

## Layout

The tree mirrors HDFS so the same relative paths work against the cluster:

| local path | HDFS equivalent | notes |
|---|---|---|
| `landing/<feed>/20240115/` | `/data/synthmart/landing/<feed>/20240115/` | raw files exactly as delivered by SFTP |
| `control/<feed>/20240115/*.ctl` | `/data/synthmart/control/<feed>/20240115/` | control records for the feeds that ship them |
| `reference/*_extract_20240115.csv` | n/a (JDBC) | CSV dumps of the ERP / finance JDBC extracts |
| `schemas/loyalty_event.avsc` | `/apps/synthmart/schemas/loyalty_event.avsc` | Avro schema referenced by `synth_raw.loyalty_events_raw` |

| feed | file(s) | format | rows (excl. header) |
|---|---|---|---|
| pos_transactions | `POS_TXN_S0101_20240115.csv`, `POS_TXN_S0102_20240115.csv` | `|` delimited, header | 27 + 27 |
| pos_line_items | `POS_LINE_S0101_20240115.csv`, `POS_LINE_S0102_20240115.csv` | `|` delimited, header | 78 + 70 |
| ecom_orders | `ECOM_ORDERS_20240115.json` | JSON lines | 22 valid + 1 truncated |
| clickstream | `CLICKSTREAM_20240115_09.json` | JSON lines (hour 09) | 64 |
| customer_master | `CUST_CDC_20240115.dat` | `|` delimited CDC, header | 31 |
| loyalty_events | `LOYALTY_EVENTS_20240115.json` | JSON-encoded Avro records | 56 |
| product_catalog | `PRODUCT_CATALOG_20240115.csv` | quoted CSV (OpenCSV), header | 43 |
| price_history | `PRICE_CHANGES_20240115.csv` | `,` delimited, header | 30 |
| inventory_snapshot | `WMS_INV_SNAP_20240115.txt` | fixed width, 74 chars, no header | 178 |
| shipments | `SHIPMENTS_20240115.csv` | `,` delimited, header | 30 |
| promotions | `PROMOTIONS_20240115.json` | JSON lines | 5 |
| returns | `RETURNS_20240115.dat` | `|` delimited, header | 15 |

Column order of every delimited file matches the corresponding `synth_raw.*_raw` DDL in `sql/ddl/raw/`.
The fixed-width inventory layout is `store_id(5) sku_id(10) on_hand_qty(7) on_order_qty(7)
in_transit_qty(7) reserved_qty(7) safety_stock_qty(7) snapshot_ts(19) location_type(5)`.

## Control files

One control record per feed per business day:

```
FEED_CODE|BUSINESS_DATE|RECORD_COUNT|MD5|GENERATED_TS
POS_TXN|2024-01-15|54|6483af23...|2024-01-16 01:12:44
```

`RECORD_COUNT` is the number of data records across all files of that feed/day (header lines excluded);
`MD5` is the digest of the data files concatenated in file-name order. Only POS headers, POS lines and
customer CDC ship control files; the other feeds are validated by naming pattern and minimum volume
(`config/feeds.yaml`).

## Known quirks kept on purpose

The extract was chosen because it contains the defects the pipeline has to survive. Do not "clean" them.

* `POS_TXN_S0101/S0102`: transaction `...00005` is transmitted twice (register re-send) — dedup target.
* `POS_TXN_*`: one `VOID` and one `NO_SALE` transaction per store; `NO_SALE` has no lines.
* `POS_LINE_S0102`: transaction `TS01022024011500014` line 1 has `ext_price` one dollar higher than
  `qty * unit_price` (register rounding defect, RDE-1517).
* `ECOM_ORDERS`: the last line is truncated mid-record (SFTP transfer cut) and must land in the reject area.
* `CLICKSTREAM`: one crawler user agent (`SynthCrawler/2.1`), one duplicated event delivery, and one
  visitor with a 45-minute gap that must split into two sessions.
* `CUST_CDC`: one malformed e-mail, phone numbers in two formats, a `D` (delete) record, and an
  out-of-order update for the same customer with an older `cdc_ts` near the end of the file.
* `PRODUCT_CATALOG`: one SKU is delivered twice; SKU0000117 carries a future discontinue date.
* `PRICE_CHANGES`: the last row has `effective_end_date` before `effective_start_date`.
* `WMS_INV_SNAP`: includes `DC01` rows (`location_type=DC`) that are not store inventory, and a few
  zero on-hand positions (stock-outs).
* `RETURNS`: a high-value `NO_RECEIPT` return used by the fraud-suspect heuristic.
* `reference/fx_rates_extract`: weekdays only — weekend rates are carried forward by
  `sql/staging/stg_fx_rates_backfill.hql`.

## Refreshing the sample

The sample is re-cut by hand when a feed layout changes. Keep the business date, keep the store set
(`S0101`–`S0112`, online DC `S0900`) and update the row counts above.
