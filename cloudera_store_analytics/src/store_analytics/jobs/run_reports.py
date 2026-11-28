#!/usr/bin/env python
"""
Report runner: extracts, workbooks, dashboard exports and JDBC publication.

wf_marts_reporting_daily calls it through scripts/run_reports.sh, which afterwards pushes
the files of the day to the partner SFTP drop (scripts/export_reports_sftp.sh)::

    spark2-submit ... run_reports.py --env prod --run-date 2024-01-15 --step all
    spark2-submit ... run_reports.py --env prod --run-date 2024-02-03 --step finance_margin --param region=R02

Schedules come from ``reports.<name>.schedule`` in config/reports.yaml (``daily``,
``weekly`` = fiscal week end, ``period_end``).  ``--step all`` runs what is due for the run
date; a report named explicitly always runs.  ``tableau_refresh`` follows the executive
dashboard export and is skipped when that export failed; ``jdbc_publish`` publishes the
customer extracts and recommendations every day.

``--recipients a@x,b@y`` replaces the distribution list of every selected report (used
for re-sends to a single requester); ``--no-distribute`` builds the files only.
"""
import collections
import re
import sys

from store_analytics.common.config_loader import parse_bool
from store_analytics.common.constants import STATUS_FAILED, STATUS_SKIPPED
from store_analytics.common.date_utils import format_date, is_fiscal_period_end, is_week_end
from store_analytics.jobs.step_registry import GroupRunner

# step -> key in config/reports.yaml (None: not a distributed report)
REPORT_KEYS = collections.OrderedDict([
    ("daily_sales", "daily_sales"),
    ("weekly_category", "weekly_category"),
    ("exec_dashboard", "exec_dashboard"),
    ("tableau_refresh", "exec_dashboard"),
    ("finance_margin", "finance_margin"),
    ("inventory_exceptions", "inventory_exceptions"),
    ("promo", "promo"),
    ("customer_insights", "customer_insights"),
    ("jdbc_publish", None),
])
DEFAULT_SCHEDULES = {
    "daily_sales": "daily",
    "weekly_category": "weekly",
    "exec_dashboard": "daily",
    "finance_margin": "period_end",
    "inventory_exceptions": "daily",
    "promo": "weekly",
    "customer_insights": "weekly",
}
STEP_DEPENDENCIES = {
    "tableau_refresh": ("exec_dashboard",),
}
_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")


def schedule_due(schedule, run_date):
    schedule = (schedule or "daily").lower()
    if schedule == "daily":
        return True
    if schedule == "weekly":
        return is_week_end(run_date)
    if schedule in ("period_end", "period-end"):
        return is_fiscal_period_end(run_date)
    raise ValueError("unknown report schedule %r" % (schedule,))


def parse_recipients(value):
    recipients = [item.strip() for item in str(value or "").replace(";", ",").split(",") if item.strip()]
    invalid = [item for item in recipients if not _EMAIL_RE.match(item)]
    if invalid:
        raise ValueError("invalid recipient address(es): %s" % ", ".join(invalid))
    return recipients


class ReportsRunner(GroupRunner):
    """Produce and distribute the reports due for one business date."""

    runner_name = "run_reports"
    group = "reports"
    description = "Build and distribute SynthMart reports"
    include_heavy_by_default = True

    @classmethod
    def configure_parser(cls, parser):
        parser.add_argument("--recipients", dest="recipients", default=None,
                            help="comma separated addresses replacing the configured distribution lists")
        parser.add_argument("--no-distribute", dest="distribute", action="store_false", default=True,
                            help="write the report files but do not e-mail or upload them")
        parser.set_defaults(fail_fast=False)
        return parser

    def select_steps(self):
        steps = super(ReportsRunner, self).select_steps()
        recipients = getattr(self.args, "recipients", None)
        if recipients:
            self.recipients = parse_recipients(recipients)
        else:
            self.recipients = []
        return steps

    def schedule_of(self, step):
        key = REPORT_KEYS.get(step)
        if key is None:
            return "daily"
        return self.config.get("reports.%s.schedule" % key) or DEFAULT_SCHEDULES.get(key, "daily")

    def gate(self, step):
        explicit = [s.strip() for s in str(getattr(self.args, "step", "") or "").split(",")]
        if step in explicit or parse_bool(self.params.get("force", "false")):
            return None
        schedule = self.schedule_of(step)
        if schedule_due(schedule, self.run_date):
            return None
        return "%s report, not due on %s" % (schedule.replace("_", "-"), format_date(self.run_date))

    def blockers(self, step, outcomes):
        by_step = dict((o.step, o) for o in outcomes)
        for dependency in STEP_DEPENDENCIES.get(step, ()):
            outcome = by_step.get(dependency)
            if outcome is not None and outcome.status in (STATUS_FAILED, STATUS_SKIPPED):
                return "%s %s" % (dependency, outcome.status.lower())
        return None

    def step_params(self, step):
        params = {}
        key = REPORT_KEYS.get(step)
        if key:
            params["report_name"] = key
        if self.recipients:
            params["recipients"] = ",".join(self.recipients)
        if not getattr(self.args, "distribute", True):
            params["distribute"] = "false"
        return params

    def exit_code(self, outcomes):
        produced = [o.step for o in outcomes if o.status not in (STATUS_FAILED, STATUS_SKIPPED)]
        self.logger.info("Reports produced for %s: %s", format_date(self.run_date), ", ".join(produced) or "none")
        return super(ReportsRunner, self).exit_code(outcomes)


def main(argv=None):
    return ReportsRunner.main(argv)


if __name__ == "__main__":
    sys.exit(main())
