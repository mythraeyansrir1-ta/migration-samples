"""
Report jobs of the Retail Analytics Data Mart.

Every report is a :class:`store_analytics.reporting.report_base.ReportJob`: it reads one or
more marts (through Spark or, for the flash reports, through Impala), assembles a
:class:`~store_analytics.reporting.report_formatter.ReportDocument`, renders it to the formats
listed in ``config/reports.yaml`` (html, csv, xlsx, json), copies the files to
``/data/synthmart/exports/<report>/<yyyymmdd>/`` and hands them to the
:class:`~store_analytics.reporting.report_distribution.ReportDistributor` (e-mail through
monitoring.alerting, SFTP drops for the finance and merchandising shares).

Jobs (step names of ``jobs/run_reports.py``)::

    daily_sales           DailySalesReportJob             report_daily_sales
    weekly_category       WeeklyCategoryReportJob         report_weekly_category
    exec_dashboard        ExecDashboardExportJob          report_exec_dashboard
    tableau_refresh       TableauExtractRefreshJob        report_tableau_refresh
    finance_margin        FinanceMarginReportJob          report_finance_margin
    inventory_exceptions  InventoryExceptionReportJob     report_inventory_exceptions
    promo                 PromoReportJob                  report_promo
    customer_insights     CustomerInsightsReportJob       report_customer_insights
    jdbc_publish          JdbcReportPublisherJob          report_jdbc_publish

Modules are imported lazily by the step registry; importing this package pulls in nothing.
"""

__all__ = [
    "customer_insights_report",
    "daily_sales_report",
    "exec_dashboard_export",
    "finance_margin_report",
    "inventory_exception_report",
    "jdbc_report_publisher",
    "promo_report",
    "report_base",
    "report_distribution",
    "report_formatter",
    "weekly_category_report",
]
