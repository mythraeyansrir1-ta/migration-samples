# Fixture Quality Report

## Repository statistics
- Actual files (report excludes itself): 500
- Counts by extension: {".cfg": 1, ".conf": 1, ".csv": 8, ".ini": 1, ".ipynb": 48, ".json": 2, ".md": 8, ".properties": 2, ".py": 287, ".sh": 20, ".sql": 104, ".txt": 2, ".xml": 10, ".yaml": 3, "[no_extension]": 3}
- Counts by top-level directory: {".gitignore": 1, "CODEOWNERS": 1, "Jupyter_Notebooks": 48, "Makefile": 1, "README.md": 1, "benchmark": 7, "config": 6, "dags": 10, "data_dictionary": 1, "docs": 6, "hdfs_download": 4, "requirements.txt": 1, "scripts": 20, "setup.cfg": 1, "setup.py": 1, "sql": 104, "src": 173, "tests": 113, "tox.ini": 1}
- Python source modules: 173
- Test files: 105
- Notebooks: 48
- SQL/HQL: 104
- Workflow XML: 10
- Shell scripts: 20

## Content-depth statistics
- Python source lines excluding intentionally Python-2-only artifact: 3884
- SQL/HQL lines: 1600
- Substantial source modules (>=40 lines): 25
- SQL scripts with CTE and >=2 JOIN clauses: 40
- Substantive notebooks (>=7 code cells of >50 chars): 16
- Test functions: 105

## Interconnectedness (conservative)
- Source import statements referencing `src.*`: 300
- Shared imports are limited; the fixture's import graph is not comprehensively inferred.
- SQL dependency graph: not fully extracted or validated.
- Workflow-to-script references: workflow XML parses, but references were not exhaustively resolved.

## Validation results
- Python syntax: 172 Python 3-parseable files; one intentionally Python-2-only file `src/ingestion/legacy_parse.py` fails Python 3 parsing.
- JSON: notebooks validated structurally.
- XML: all workflow XML files parsed.
- Tests: [32m[32m[1m105 passed[0m[32m in 0.32s[0m[0m.
- SQL: no Hive/Impala engine or dialect parser used; SQL was not executed.
- Metadata: manifest generated from physical files; table catalog is DDL-backed, but lineage and expected findings are partial and should be treated as seed benchmark metadata, not exhaustive ground truth.

## Known limitations
- File counts are larger than the requested approximate scale due to 105 generated test modules and legacy rule modules.
- Several generated source modules are patterned transformations rather than individually authored domain implementations; depth and cross-module business semantics are not uniformly strong.
- SQL table dependency metadata is incomplete; SQL references were not comprehensively cross-checked against DDL.
- Workflow XML is syntax-valid but not validated against Oozie schemas or executed.
- Spark 2.4, Hive, Impala, Hadoop, and Oozie infrastructure were unavailable; no integration execution occurred.
- Notebooks are structurally valid and generated from several templates; content variety is limited.
- Pure-Python tests exercise shared helper functions; most Spark transformations are not covered by execution tests.
- The report intentionally avoids claiming full migration-benchmark acceptance.
