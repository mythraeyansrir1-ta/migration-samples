# Synthetic Impala / Cloudera Migration Fixture

A fully synthetic, offline analytics repository designed to exercise **repository analysis and migration tooling** against a legacy Cloudera-style environment. It represents a fictional financial-services analytics/data-mart platform built with Hadoop, Hive/Impala SQL, PySpark 2.4, HDFS, Oozie, shell scripts, notebooks, and supporting configuration.

> **Important:** This is a benchmark fixture—not a production application. It contains no real customer records, production infrastructure, or usable credentials. Names, sample data, endpoints, paths, and business scenarios are synthetic. The repository is intentionally legacy-shaped and includes documented technical debt and migration-sensitive constructs.

## Goals and intended use

Use this repository to test tools that inspect, modernize, migrate, or analyze legacy Cloudera repositories. It is particularly useful for evaluating:

- File discovery and repository inventory across mixed file types.
- PySpark and Python source analysis, including legacy APIs and patterns.
- Hive/Impala SQL discovery and conversion.
- HDFS, JDBC, and batch-processing references.
- Workflow and shell-script analysis.
- Notebook parsing and migration.
- Import, table, and lineage-oriented metadata extraction.
- Detection of migration risks and technical debt.
- False-positive handling when a construct is mentioned in documentation rather than used in executable code.

The fixture is intentionally broad. Its file count should not be interpreted as the same number of unique or independent migration scenarios: several generated modules and notebooks follow shared patterns. See [`docs/fixture_quality_report.md`](docs/fixture_quality_report.md) for measured depth and limitations.

## Fictional platform overview

The project models a financial-services data mart with data flowing through the following logical zones:


```text
Synthetic source files / external extracts
                |
                v
          RAW / ingestion
                |
                v
        STAGE / normalization
                |
                v
       CORE / entities and facts
                |
                v
    FEATURES / analytics / scoring
                |
                v
          MART / reporting
                |
                v
       AUDIT / controls / rejects
```

The architecture is described at a high level in [`docs/architecture.md`](docs/architecture.md). These are logical layers for the fixture; they are not a guarantee that every relationship is fully implemented or validated end to end.

## Repository contents

| Path | Purpose |
|---|---|
| `src/` | Python and PySpark source organized by functional area. |
| `src/ingestion/` | Input parsing and loading examples, including CSV, JSON, JDBC, Avro-oriented, and legacy parsing patterns. |
| `src/data_engineering/` | Normalization, enrichment, deduplication, path handling, and data preparation. |
| `src/features/` | Feature generation and customer, account, transaction, product, and identity-oriented examples. |
| `src/analytics/` | Analytics, lifecycle, cohort, portfolio, and legacy analytical rule examples. |
| `src/scoring/` | Risk/scoring-related logic and override examples. |
| `src/monitoring/` | Operational monitoring examples, including late-arrival-oriented logic. |
| `src/reporting/` | Reporting-oriented source modules. |
| `src/shared/` | Shared helpers and utilities. |
| `sql/` | Hive/Impala SQL and related scripts, including DDL, views, marts, staging, and transformations. |
| `sql/ddl/` | Synthetic table definitions. |
| `sql/views/` | View definitions and view-oriented SQL. |
| `sql/marts/` | Mart/output-oriented SQL, including legacy patterns. |
| `dags/` | Oozie-style XML workflow files used as orchestration inputs. |
| `scripts/` | Shell scripts for batch stages, checks, recovery, cleanup, reconciliation, and publishing-oriented tasks. |
| `Jupyter_Notebooks/` | Exploratory, feature-development, model-development, and archived notebooks. |
| `tests/` | Python tests grouped by functional domain. |
| `config/` | Synthetic dev/test/prod configuration and Spark/logging/job configuration. |
| `hdfs_download/` | Small synthetic sample files representing downloaded or landed inputs. |
| `data_dictionary/` | Data dictionary material and related documentation. |
| `docs/` | Architecture, migration constructs, technical debt, and fixture-quality documentation. |
| `benchmark/` | Inventory, table catalog, lineage, dependency information, expected findings, and Python 2-only file tracking. |

## Functional areas and representative migration concerns

### Ingestion

Ingestion modules represent loading or parsing records from file-based and external-style sources. Examples include CSV/JSON handling, JDBC extraction, Avro-oriented reading, and legacy parsing. Migration reviewers should pay attention to source formats, schema inference/explicit schema behavior, error handling, encoding, and assumptions about file locations or external connections.

### Data engineering

This area represents preparation of data for downstream processing: normalization, enrichment, deduplication, account/customer resolution, and path conventions. These patterns are useful for testing whether a converter preserves transformation order, keys, null behavior, and duplicate-handling semantics.

### Features and analytics

Feature and analytics modules represent derived values, aggregates, customer/account/transaction analysis, cohort or lifecycle calculations, and other analytical transformations. These are potential areas for evaluating joins, grouping, windows, filtering, date handling, and Spark DataFrame/RDD conversion.

### Scoring

Scoring-related modules model risk or rule-driven outcomes, including legacy override patterns. Review conversions carefully for threshold behavior, precedence, type/precision handling, null defaults, and whether business conditions remain equivalent.

### Monitoring and reporting

These areas represent operational checks and downstream reporting-oriented transformations. They can be used to assess handling of aggregates, late-arriving data, output schemas, and batch-oriented assumptions.

### SQL

SQL files cover synthetic DDL and Hive/Impala-style transformation, view, and mart patterns. Migration review should consider dialect-specific syntax, table/partition behavior, insert/overwrite semantics, date and string functions, window behavior, join multiplicity, null semantics, and type conversion.

### Workflows and scripts

The `dags/` XML files and `scripts/` shell files model orchestration and operational glue around jobs. They are inputs for workflow/script analysis—not executable production deployment definitions. Check referenced paths, parameters, dependency order, environment assumptions, and command behavior when evaluating a migration.


## Legacy and migration-sensitive patterns

The repository deliberately includes a mix of legacy and migration-relevant constructs. Depending on the file, these may include:

- PySpark 2.4-era APIs and DataFrame/RDD operations.
- RDD transformations such as mapping and keyed aggregation.
- Python UDF patterns.
- Spark SQL and Hive/Impala-specific SQL.
- HDFS paths and path concatenation.
- JDBC-oriented access patterns.
- Batch execution and shell wrappers.
- Oozie XML workflow orchestration.
- Notebook-based analysis.
- Legacy Python syntax and assumptions.
- Hard-coded business thresholds or overrides.
- Dynamic SQL or partition-related patterns.

Not every construct appears in every pipeline. The benchmark metadata identifies a few curated examples, but it is not an exhaustive ground-truth inventory.

## Intentional technical debt

The fixture documents several specific debt examples in [`docs/intentional_technical_debt.md`](docs/intentional_technical_debt.md):

| ID | File | Intentional issue / risk |
|---|---|---|
| TD-01 | `src/analytics/legacy_analytics.py` | Broad `collect()` for control data; risk if scale assumptions change. |
| TD-02 | `src/data_engineering/legacy_paths.py` | Environment-specific HDFS path concatenation. |
| TD-03 | `src/scoring/legacy_override.py` | Hard-coded threshold with documented precedence. |
| TD-04 | `src/ingestion/legacy_parse.py` | Python 2 syntax and byte-string assumptions. |
| TD-05 | `sql/marts/legacy_dynamic.sql` | Interpolated partition key / dynamic SQL pattern. |

These are intentional benchmark artifacts. A migration tool should flag or handle them appropriately rather than silently modernizing them in a way that changes behavior.


## Benchmark and metadata files

The `benchmark/` directory provides supporting information for analysis and evaluation:


| File | Description |
|---|---|
| `fixture_manifest.csv` | File inventory generated for the fixture. Use it as a starting point for repository-level inventory checks. |
| `synthetic_table_catalog.csv` | Synthetic table catalog and table/schema-oriented metadata. |
| `synthetic_lineage.csv` | Seed lineage relationships for selected assets. Not complete lineage ground truth. |
| `python_import_graph.csv` | Import relationships captured for Python source. Coverage is partial. |
| `workflow_dependency_graph.csv` | Workflow-oriented dependency information. Validate against actual XML before treating as authoritative. |
| `expected_findings.json` | Curated positive/negative scanner examples, including executable constructs and a documentation-only false-positive case. |
 | `python2_only_files.txt` | Tracks intentionally Python-2-only source files. |


### Expected findings

`expected_findings.json` is a small seed set, not a complete expected output for a migration scanner. It includes examples such as an RDD construct, a Python UDF, and a documentation mention that should be classified as a negative finding. Extend or validate this metadata before using it to compute precision, recall, or a definitive scanner score.


## Setup and local use

The fixture is primarily intended for static analysis and migration-tool testing. A full Cloudera/Spark execution environment is **not** included.


### Requirements

- Python and `pytest` for the pure-Python test suite.
- PySpark 2.4.8 is listed in `requirements.txt` for Spark-related work; the historical Spark version may require a compatible Java and Python environment.
- Hive, Impala, Hadoop/HDFS, and Oozie are not bundled. The SQL and workflow assets are not executed as part of the default local test run.


### Install dependencies

From the repository root:


```bash
python -m pip install -r requirements.txt
```

If you only want to run the pure-Python tests and don't need Spark, install `pytest` separately rather than installing the full legacy Spark dependency set:


```bash
python -m pip install pytest
```

### Run tests

```bash
pytest
```

Or use the Makefile shortcut:


```bash
make test
```

The fixture's generated quality report records a run of **105 passing tests**. Test execution and results can vary depending on your Python version and installed dependencies; the recorded pass count is not a guarantee for every environment.

### Optional static compilation check

The Makefile also provides:

```bash
make lint
```

This invokes Python compile checks over `src/`. Because the repository intentionally contains a Python-2-only file, a Python 3 compilation run may fail on that artifact. See [`benchmark/python2_only_files.txt`](benchmark/python2_only_files.txt).

## Configuration and sample inputs

`config/` contains synthetic development, test, and production-style configuration files. Values are placeholders, including JDBC-style URLs; they are not connection details. `hdfs_download/` contains small synthetic sample inputs for local inspection and parser testing. Do not treat these files as representative real-world data distributions or use the placeholder endpoints to connect to infrastructure.


## Validation status and limitations

The fixture's own quality report is [`docs/fixture_quality_report.md`](docs/fixture_quality_report.md). Its validation records include:

- Python parsing checks (with the intentional Python 2 exception).
- JSON and notebook structure checks.
- XML parsing checks.
- A recorded passing pure-Python test run.

The following have **not** been comprehensively validated:

- SQL execution against Hive or Impala.
- Spark pipeline execution on a Spark 2.4 cluster.
- End-to-end pipeline correctness.
- Oozie schema validation or workflow execution.
- Complete SQL table dependency resolution.
- Exhaustive workflow-to-script reference resolution.
- Complete lineage or expected-finding ground truth.

The report also notes that many generated modules, notebooks, and tests use recurring templates. Treat this repository as a broad synthetic migration fixture and a useful scanner/converter test input, not as a fully realistic production codebase or a gold-standard semantic benchmark.


## Suggested use in migration-tool evaluation

For a fair comparison of migration tools, use a consistent workflow:

1. Preserve an untouched copy of this source fixture.
2. Run each tool against the same source snapshot and configuration.
3. Keep each migrated output in a separate directory; do not overwrite the source.
4. Record conversion errors, skipped files, unsupported constructs, and manual intervention.
5. Compare source and migrated files at the **content and semantic level**, not just filenames or folder structure.
6. Prioritize behavior-sensitive cases: joins, filters, nulls, duplicate handling, decimal precision, dates/timestamps, window functions, partitions, UDFs, RDD behavior, path resolution, and business-rule thresholds.
7. Separate source-existing defects or technical debt from regressions introduced by migration.
8. Use the benchmark metadata as a guide, then validate the findings against the actual source files.
9. Do not claim end-to-end correctness unless the migrated pipelines have been executed with representative data and assertions.

A migration can be syntactically successful while changing business behavior. In particular, review whether the target platform's replacements preserve filtering, join cardinality, aggregation, ordering, null semantics, types, incremental processing, and output contracts.

## Quality report

See [`docs/fixture_quality_report.md`](docs/fixture_quality_report.md) for the generated file counts, content-depth statistics, test/validation results, and known limitations. It is the companion report to this README and should be read before using the fixture to produce benchmark scores.

## License and data notice

This repository is synthetic and provided for testing, experimentation, and evaluation. No production data or credentials are intentionally included. No license for external production assets is implied.
