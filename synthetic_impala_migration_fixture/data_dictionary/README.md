# Data dictionary

Synthetic data dictionary for the `synthmart` fixture. Each schema has its own page:

| schema | purpose |
|---|---|
| [SYNTH_RAW](synth_raw.md) | Landing-zone external tables over delivered files |
| [SYNTH_STAGE](synth_stage.md) | Typed, validated staging tables |
| [SYNTH_CORE](synth_core.md) | Conformed dimensions, facts and snapshots |
| [SYNTH_FEATURES](synth_features.md) | Model features and batch scores |
| [SYNTH_MART](synth_mart.md) | Impala-facing reporting marts |
| [SYNTH_AUDIT](synth_audit.md) | Job audit, reconciliation and control tables |

`columns_glossary.csv` lists every column name with the tables that use it.
The machine-readable version of this dictionary is `../synthetic_table_catalog.csv`.

All tables, columns and values are fictional. No real customer data is described here.
