#!/usr/bin/env python
"""
Data quality runner: DQ rules, reconciliation, SLA, freshness, drift and the audit report.

Called from the DQ shell action at the end of wf_daily_master (scripts/run_dq_checks.sh)::

    spark2-submit ... run_dq.py --env prod --run-date 2024-01-15 --step all
    spark2-submit ... run_dq.py --env prod --run-date 2024-01-15 --step dq_checks --pipeline daily_sales

Unlike the build runners, DQ runs every check even when one fails (``--no-fail-fast`` is
the default here): the audit report at the end must see all results of the night.

Exit codes
    0  all checks passed, warned or were skipped
    1  a check job FAILED -- for dq_checks that means a CRITICAL rule failed and
       ``dq.fail_on_critical`` is on; the master workflow then stops before reporting
    3  a check failed and both ``--report-only`` and ``--strict-exit`` were given
       (``--report-only`` alone exits 0, so a monitoring action never blocks the
       business workflow)

A summary is sent through monitoring.alerting when a check failed and alerting is enabled.
"""
import sys

from store_analytics.common.constants import EXIT_SUCCESS, STATUS_FAILED, STATUS_PARTIAL
from store_analytics.common.date_utils import format_date, is_week_end
from store_analytics.common.exceptions import describe_exception
from store_analytics.jobs.step_registry import GroupRunner, summarize_outcomes

EXIT_CHECKS_FAILED = 3
DQ_CADENCE = {
    "model_drift": "weekly",
}
# jobs that consume the results of the others; always last, in this order
REPORTING_STEPS = ("job_metrics", "sla", "audit_report")


class DqRunner(GroupRunner):
    """Run the data quality and monitoring jobs for one business date."""

    runner_name = "run_dq"
    group = "dq"
    description = "Run SynthMart data quality, reconciliation, SLA and monitoring checks"
    include_heavy_by_default = True

    @classmethod
    def configure_parser(cls, parser):
        parser.add_argument("--pipeline", dest="pipeline", default=None,
                            help="limit dq_checks to the rules of one pipeline (dq_rules.yaml pipelines)")
        parser.add_argument("--report-only", dest="report_only", action="store_true", default=False,
                            help="never fail the calling action because a check failed")
        parser.add_argument("--strict-exit", dest="strict_exit", action="store_true", default=False,
                            help="with --report-only, exit %d when a check failed" % EXIT_CHECKS_FAILED)
        parser.set_defaults(fail_fast=False)
        return parser

    def select_steps(self):
        steps = super(DqRunner, self).select_steps()
        pipeline = getattr(self.args, "pipeline", None)
        if pipeline:
            known = (self.config.get("dq_rules.pipelines") or {}).keys()
            if known and pipeline not in known:
                raise ValueError("unknown DQ pipeline %r (dq_rules.yaml defines: %s)"
                                 % (pipeline, ", ".join(sorted(known))))
        head = [step for step in steps if step not in REPORTING_STEPS]
        tail = [step for step in REPORTING_STEPS if step in steps]
        return head + tail

    def gate(self, step):
        explicit = [s.strip() for s in str(getattr(self.args, "step", "") or "").split(",")]
        if DQ_CADENCE.get(step) == "weekly" and step not in explicit and not is_week_end(self.run_date):
            return "weekly check, not due on %s" % format_date(self.run_date)
        return None

    def step_params(self, step):
        params = {}
        pipeline = getattr(self.args, "pipeline", None)
        if pipeline and step in ("dq_checks", "sla"):
            params["pipeline"] = pipeline
        if step == "dq_checks":
            params.setdefault("check_dt", format_date(self.run_date))
        return params

    def notify(self, outcomes):
        failed = [o for o in outcomes if o.status == STATUS_FAILED]
        partial = [o for o in outcomes if o.status == STATUS_PARTIAL]
        if not failed or not self.config.get_bool("alerting.enabled", False):
            return False
        try:
            from store_analytics.monitoring.alerting import AlertManager
        except ImportError as exc:
            self.logger.warning("alerting unavailable (%s); DQ failures only logged", exc)
            return False
        lines = ["<p>Data quality run for %s (%s) finished with %d failed and %d partial check job(s).</p>"
                 % (format_date(self.run_date), self.config.env, len(failed), len(partial)), "<ul>"]
        for outcome in failed + partial:
            lines.append("<li><b>%s</b> %s: %s</li>" % (outcome.job_name, outcome.status,
                                                        outcome.error or outcome.metrics.get("summary", "-")))
        lines.append("</ul>")
        severity = "CRITICAL" if any(o.step == "dq_checks" for o in failed) else "WARN"
        try:
            AlertManager(self.config, dry_run=self.dry_run).notify(
                severity, "[%s] DQ failures for %s" % (self.config.env, format_date(self.run_date)), "\n".join(lines))
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.error("Sending the DQ alert failed: %s", describe_exception(exc))
            return False
        return True

    def exit_code(self, outcomes):
        summary = summarize_outcomes(outcomes)
        self.logger.info("DQ summary: %s", dict(summary["counts"]))
        self.notify(outcomes)
        code = super(DqRunner, self).exit_code(outcomes)
        if code != EXIT_SUCCESS and getattr(self.args, "report_only", False):
            self.logger.warning("Checks failed (%s) but --report-only is set", ", ".join(summary["failed"]))
            return EXIT_CHECKS_FAILED if getattr(self.args, "strict_exit", False) else EXIT_SUCCESS
        return code


def main(argv=None):
    return DqRunner.main(argv)


if __name__ == "__main__":
    sys.exit(main())
