"""
Operational monitoring for the Retail Analytics Data Mart (pipeline ``data_quality``).

Jobs (step group ``dq`` in jobs/step_registry.py, runner ``run_dq.py``):

==================  ======================================================  =======================
step                class                                                   job_name
==================  ======================================================  =======================
dq_checks           monitoring.dq_runner.DataQualityJob                     dq_checks
reconciliation      monitoring.row_count_reconciler.RowCountReconciliationJob  dq_reconciliation
sla                 monitoring.sla_monitor.SlaMonitorJob                    dq_sla
schema_drift        monitoring.schema_drift_detector.SchemaDriftJob         dq_schema_drift
partition_health    monitoring.partition_health_checker.PartitionHealthJob  dq_partition_health
freshness           monitoring.partition_health_checker.DataFreshnessJob    dq_freshness
model_drift         monitoring.model_drift_monitor.ModelDriftMonitorJob     dq_model_drift
job_metrics         monitoring.job_metrics_collector.JobMetricsJob          dq_job_metrics
audit_report        monitoring.audit_report.AuditReportJob                  dq_audit_report
==================  ======================================================  =======================

Shared helpers:

* :mod:`monitoring.alerting` - ``AlertManager`` (e-mail, PagerDuty, chat webhook); also used by
  the reporting package to distribute reports.
* :mod:`monitoring.dq_rules_catalog` - catalog over config/dq_rules.yaml, incl. the
  LEGACY_EXPRESSION rules carried over from the 2019 shell-script checks.
* :mod:`monitoring.yarn_app_monitor` - read-only client for the YARN ResourceManager REST API.

Results land in ``synth_audit.dq_check_results``, ``synth_audit.row_count_reconciliation`` and
``synth_audit.sla_breach_log`` (Hive ACID, written through beeline).  Modules are imported
lazily by the step registry; nothing here touches Spark at import time.
"""

__all__ = [
    "alerting",
    "audit_report",
    "dq_rules_catalog",
    "dq_runner",
    "job_metrics_collector",
    "model_drift_monitor",
    "partition_health_checker",
    "row_count_reconciler",
    "schema_drift_detector",
    "sla_monitor",
    "yarn_app_monitor",
]
