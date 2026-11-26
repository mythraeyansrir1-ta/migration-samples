# Onboarding

1. Read [architecture.md](architecture.md) and [data_flow.md](data_flow.md).
2. Create a virtualenv and install dev requirements: `pip install -r requirements-dev.txt`.
3. Run `make test`. Spark tests skip automatically if no JVM is available.
4. Browse `Jupyter_Notebooks/exploratory/` for examples of querying the catalog tables.
5. Look at `hdfs_download/` for tiny synthetic samples of each landing feed.

Useful starting points:

- `src/synthmart/common/table_names.py` - every table constant.
- `src/synthmart/common/job_base.py` - how jobs are launched.
- `dags/wf_core_build.xml` - how the core build is orchestrated.

Everything in this repository is synthetic: no real customers, systems or credentials.
