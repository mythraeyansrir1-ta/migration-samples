"""
Frozen pre-3.x code of the Retail Analytics Data Mart.

Nothing in here is scheduled by Oozie.  The modules are kept because

* the DR runbook still points at ``hive_context_etl.py`` for rebuilding fact_returns when
  the Spark staging path is down (docs/operations_runbook.md, "Returns rebuild"),
* ``rdd_customer_dedup.py`` is imported lazily by engineering.dedup_engine for the fuzzy
  customer matching strategy (``FuzzyCustomerDedupStrategy``),
* the remaining files document how the 2019/2020 jobs computed their numbers, which
  Finance still asks about when reconciling old period closes.

Do not add new code here and do not import these modules from the package root: several
of them are Python 2 only (they ran on the CDH 5 parcel interpreter) or depend on helpers
that were removed in 2.x.  See docs/known_defects_and_legacy.md before touching anything.
"""
