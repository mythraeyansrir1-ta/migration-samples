# -*- coding: utf-8 -*-
"""
Daily sales e-mail of the v1 mart (2019-2020, CDH 5.16, Python 2.7 parcel).

Sent the store sales summary of the previous day to the regional directors before
reporting/daily_sales_report.py and monitoring.alerting existed.  Replaced in release 2.3
(RDE-702); the cron entry on edge01 was removed, the script stays for the FY2020 audit trail
because the audit team asked how the "flash e-mail" figures were produced.

Usage (python2 parcel only):
    spark-submit --master yarn legacy_report_mailer.py 2020-02-03 [--to someone@synthmart.example] [--test]
"""
import sys
import os
import csv
import datetime
import smtplib
import StringIO
from email.MIMEMultipart import MIMEMultipart
from email.MIMEText import MIMEText
from email.MIMEBase import MIMEBase
from email import Encoders

from pyspark import SparkContext, SparkConf
from pyspark.sql import HiveContext

SMTP_HOST = "smtp-relay.synthmart.example"
SMTP_PORT = 587
SMTP_USER = "svc_synthmart_mail"
SMTP_PASSWORD = "CHANGE_ME_smtp_relay_pw"
FROM_ADDR = "retail-analytics-reports@synthmart.example"
DEFAULT_TO = ["regional-directors@synthmart.example", "store-ops-leadership@synthmart.example"]
TEST_TO = ["retail-data-eng@synthmart.example"]
SOURCE_TABLE = "synth_mart.daily_store_sales_v1"
FALLBACK_TABLE = "synth_mart.daily_store_sales"
NAMENODE = "hdfs://nameservice1"
ARCHIVE_DIR = NAMENODE + "/data/synthmart/exports/legacy_mailer"
REGION_NAMES = {"R01": "Harbor", "R02": "Prairie", "R03": "Summit", "R04": "Coastal", "ONL": "Online"}
TOP_N = 10

QUERY = """
SELECT store_id, store_name, region_cd, channel,
       SUM(txn_count)  AS txn_count,
       SUM(net_amt)    AS net_amt,
       SUM(margin_amt) AS margin_amt,
       SUM(return_amt) AS return_amt
FROM %s
WHERE sale_dt = '%s'
GROUP BY store_id, store_name, region_cd, channel
"""


def usage():
    print "usage: legacy_report_mailer.py YYYY-MM-DD [--to addr[,addr]] [--test]"
    sys.exit(2)


def parse_args(argv):
    if len(argv) < 1:
        usage()
    business_date = argv[0]
    try:
        datetime.datetime.strptime(business_date, "%Y-%m-%d")
    except ValueError, e:
        print "bad date %s: %s" % (business_date, e)
        usage()
    recipients = DEFAULT_TO
    test_mode = False
    rest = argv[1:]
    while rest:
        flag = rest.pop(0)
        if flag == "--to" and rest:
            recipients = [a.strip() for a in rest.pop(0).split(",") if a.strip()]
        elif flag == "--test":
            test_mode = True
        else:
            usage()
    if test_mode:
        recipients = TEST_TO
    return business_date, recipients, test_mode


def fmt_money(value):
    if value is None:
        return "-"
    return "{:,.0f}".format(float(value))


def fmt_pct(num, den):
    if not den:
        return "-"
    return "%.1f%%" % (float(num) / float(den) * 100.0)


def load_rows(hc, business_date):
    table = SOURCE_TABLE
    try:
        rows = hc.sql(QUERY % (table, business_date)).collect()
    except Exception, e:
        print "WARN %s not readable (%s), using %s" % (table, e, FALLBACK_TABLE)
        table = FALLBACK_TABLE
        rows = hc.sql(QUERY % (table, business_date)).collect()
    return table, rows


def summarise(rows):
    stores = {}
    regions = {}
    channels = {}
    for r in rows:
        key = (r.store_id, r.store_name, r.region_cd)
        s = stores.setdefault(key, {"net": 0.0, "margin": 0.0, "txn": 0L, "returns": 0.0})
        s["net"] += float(r.net_amt or 0)
        s["margin"] += float(r.margin_amt or 0)
        s["txn"] += long(r.txn_count or 0)
        s["returns"] += float(r.return_amt or 0)
        g = regions.setdefault(r.region_cd, {"net": 0.0, "margin": 0.0, "txn": 0L, "stores": set()})
        g["net"] += float(r.net_amt or 0)
        g["margin"] += float(r.margin_amt or 0)
        g["txn"] += long(r.txn_count or 0)
        g["stores"].add(r.store_id)
        channels[r.channel] = channels.get(r.channel, 0.0) + float(r.net_amt or 0)
    return stores, regions, channels


def html_table(headers, body_rows):
    out = ['<table border="1" cellpadding="3" cellspacing="0" style="border-collapse:collapse;font-size:12px">']
    out.append("<tr>" + "".join(['<th style="background:#1f3a5f;color:#fff">%s</th>' % h for h in headers]) + "</tr>")
    for row in body_rows:
        out.append("<tr>" + "".join(["<td>%s</td>" % unicode(c) for c in row]) + "</tr>")
    out.append("</table>")
    return "\n".join(out)


def build_html(business_date, table, stores, regions, channels):
    total_net = sum([g["net"] for g in regions.itervalues()])
    total_margin = sum([g["margin"] for g in regions.itervalues()])
    total_txn = sum([g["txn"] for g in regions.itervalues()])
    region_rows = []
    for code in sorted(regions.keys()):
        g = regions[code]
        region_rows.append([code, REGION_NAMES.get(code, code), len(g["stores"]), fmt_money(g["net"]),
                            fmt_pct(g["margin"], g["net"]), g["txn"]])
    ranked = sorted(stores.iteritems(), key=lambda kv: kv[1]["net"], reverse=True)
    top_rows = [[k[0], k[1], k[2], fmt_money(v["net"]), fmt_pct(v["margin"], v["net"]), v["txn"]]
                for k, v in ranked[:TOP_N]]
    bottom_rows = [[k[0], k[1], k[2], fmt_money(v["net"]), fmt_pct(v["margin"], v["net"]), v["txn"]]
                   for k, v in ranked[-TOP_N:]]
    channel_rows = [[c, fmt_money(n), fmt_pct(n, total_net)] for c, n in sorted(channels.iteritems())]
    html = []
    html.append("<html><body style='font-family:Arial'>")
    html.append("<h2>SynthMart daily sales - %s</h2>" % business_date)
    html.append("<p>Net sales <b>%s</b> &middot; margin <b>%s</b> &middot; transactions <b>%s</b></p>"
                % (fmt_money(total_net), fmt_pct(total_margin, total_net), "{:,}".format(total_txn)))
    html.append("<h3>Regions</h3>")
    html.append(html_table(["Region", "Name", "Stores", "Net sales", "Margin", "Txns"], region_rows))
    html.append("<h3>Channels</h3>")
    html.append(html_table(["Channel", "Net sales", "Share"], channel_rows))
    html.append("<h3>Top %d stores</h3>" % TOP_N)
    html.append(html_table(["Store", "Name", "Region", "Net sales", "Margin", "Txns"], top_rows))
    html.append("<h3>Bottom %d stores</h3>" % TOP_N)
    html.append(html_table(["Store", "Name", "Region", "Net sales", "Margin", "Txns"], bottom_rows))
    html.append("<p style='font-size:10px;color:#888'>Source: %s. CAD stores at the fixed v1 rate.</p>" % table)
    html.append("</body></html>")
    return "\n".join(html)


def build_csv(stores):
    buf = StringIO.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["store_id", "store_name", "region_cd", "net_amt", "margin_amt", "txn_count", "return_amt"])
    for key, s in sorted(stores.iteritems()):
        writer.writerow([key[0], key[1].encode("utf-8") if isinstance(key[1], unicode) else key[1], key[2],
                         "%.2f" % s["net"], "%.2f" % s["margin"], s["txn"], "%.2f" % s["returns"]])
    return buf.getvalue()


def send_mail(business_date, recipients, html, csv_text):
    msg = MIMEMultipart()
    msg["Subject"] = "SynthMart daily sales %s" % business_date
    msg["From"] = FROM_ADDR
    msg["To"] = ", ".join(recipients)
    msg.attach(MIMEText(html, "html", "utf-8"))
    part = MIMEBase("application", "octet-stream")
    part.set_payload(csv_text)
    Encoders.encode_base64(part)
    part.add_header("Content-Disposition", 'attachment; filename="daily_sales_%s.csv"' % business_date.replace("-", ""))
    msg.attach(part)
    server = smtplib.SMTP(SMTP_HOST, SMTP_PORT)
    try:
        server.ehlo()
        server.starttls()
        server.ehlo()
        server.login(SMTP_USER, SMTP_PASSWORD)
        server.sendmail(FROM_ADDR, recipients, msg.as_string())
    finally:
        server.quit()
    print "mail sent to %s" % ", ".join(recipients)


def archive(sc, business_date, html):
    path = "%s/%s/daily_sales.html" % (ARCHIVE_DIR, business_date.replace("-", ""))
    try:
        sc.parallelize([html], 1).saveAsTextFile(path)
    except Exception, e:
        print "WARN archive to %s failed: %s" % (path, e)


def main(argv):
    business_date, recipients, test_mode = parse_args(argv)
    conf = SparkConf().setAppName("synthmart-legacy-report-mailer").set("spark.yarn.queue", "root.synthmart.reporting")
    sc = SparkContext(conf=conf)
    hc = HiveContext(sc)
    try:
        table, rows = load_rows(hc, business_date)
        if not rows:
            print "no rows in %s for %s - nothing sent" % (table, business_date)
            return 1
        stores, regions, channels = summarise(rows)
        html = build_html(business_date, table, stores, regions, channels)
        send_mail(business_date, recipients, html, build_csv(stores))
        if not test_mode:
            archive(sc, business_date, html)
    finally:
        sc.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
