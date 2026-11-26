# Intentional technical debt
| Risk | File | Behavior | Category |
|---|---|---|---|
| TD-01 | `src/analytics/legacy_analytics.py` | broad collect for small control data; unsafe if scale assumptions change | operational |
| TD-02 | `src/data_engineering/legacy_paths.py` | environment-specific HDFS path concatenation | migration |
| TD-03 | `src/scoring/legacy_override.py` | hardcoded threshold with documented precedence | business |
| TD-04 | `src/ingestion/legacy_parse.py` | Python 2 syntax and byte-string assumptions | migration |
| TD-05 | `sql/marts/legacy_dynamic.sql` | interpolated partition key | migration |
