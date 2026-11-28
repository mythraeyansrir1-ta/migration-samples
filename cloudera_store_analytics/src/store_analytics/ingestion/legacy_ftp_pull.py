#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
legacy_ftp_pull.py - pull vendor price / cost files from the supplier FTP drop into landing.

Written for the 2018 pilot (before the merchandising SFTP push existed) and still used for
the handful of suppliers that never moved off FTP (see RDE-204, RDE-977).  Runs from cron
on the old edge node (edge01) under the system python 2.7 - it was never ported to the
Anaconda python 3 parcel, so do not import it from the package.

Flow:
    1. log in to the vendor FTP server, cd to the outbound directory
    2. list files matching the vendor pattern, skip the ones already pulled (state file)
    3. download each file to the local staging dir, verify size, gunzip if needed
    4. optionally fetch the vendor's manifest over HTTP and compare the record counts
    5. hdfs dfs -put into /data/synthmart/landing/<feed>/<yyyymmdd>/
    6. append the file name to the state file

Usage:
    python legacy_ftp_pull.py --vendor SUP10017 --date 20240115 [--dry-run]

TODO(jk): retire once SUP10017 / SUP10021 are onboarded to SFTP (blocked on their IT, 2022)
"""

import ftplib
import getopt
import gzip
import os
import re
import socket
import subprocess
import sys
import time
import urllib2
from datetime import datetime, timedelta

FTP_HOST = 'ftp.vendor-drop.synthmart.example'
FTP_PORT = 21
FTP_USER = 'synthmart_pull'
FTP_PASSWORD = 'CHANGE_ME'
FTP_TIMEOUT = 120

MANIFEST_URL = 'http://vendor-portal.synthmart.example/manifests/%s/%s.txt'
LOCAL_STAGING = '/var/tmp/synthmart/ftp_pull'
STATE_DIR = '/var/tmp/synthmart/ftp_pull/state'
HDFS_BIN = '/usr/bin/hdfs'
LANDING_ROOT = '/data/synthmart/landing'
LOG_FILE = '/var/log/synthmart/legacy_ftp_pull.log'

# vendor -> (remote directory, file pattern, landing feed)
VENDORS = {
    'SUP10017': ('/outbound/synthmart', r'^SM_COST_(\d{8})\.csv(\.gz)?$', 'price_history'),
    'SUP10021': ('/out/retail/synthmart', r'^PRICE_UPD_(\d{8})_\d+\.txt$', 'price_history'),
    'SUP10033': ('/synthmart/costs', r'^COSTS_(\d{8})\.csv$', 'price_history'),
}

MAX_RETRIES = 3
RETRY_SLEEP = 30


def log(msg):
    line = '%s %s' % (datetime.now().strftime('%Y-%m-%d %H:%M:%S'), msg)
    print line
    try:
        fh = open(LOG_FILE, 'a')
        fh.write(line + '\n')
        fh.close()
    except IOError, e:
        print 'WARN: cannot write log file %s: %s' % (LOG_FILE, e)


def usage():
    print __doc__
    sys.exit(2)


def state_file(vendor):
    return os.path.join(STATE_DIR, '%s.pulled' % vendor)


def load_state(vendor):
    pulled = set()
    path = state_file(vendor)
    if not os.path.exists(path):
        return pulled
    fh = open(path)
    for line in fh:
        line = line.strip()
        if line:
            pulled.add(line)
    fh.close()
    return pulled


def save_state(vendor, name):
    if not os.path.isdir(STATE_DIR):
        os.makedirs(STATE_DIR)
    fh = open(state_file(vendor), 'a')
    fh.write(name + '\n')
    fh.close()


def connect():
    attempt = 0
    while True:
        attempt += 1
        try:
            ftp = ftplib.FTP()
            ftp.connect(FTP_HOST, FTP_PORT, FTP_TIMEOUT)
            ftp.login(FTP_USER, FTP_PASSWORD)
            ftp.set_pasv(True)
            log('connected to %s as %s' % (FTP_HOST, FTP_USER))
            return ftp
        except (socket.error, ftplib.error_temp), e:
            if attempt >= MAX_RETRIES:
                raise
            log('connect attempt %d failed (%s), retrying in %ds' % (attempt, e, RETRY_SLEEP))
            time.sleep(RETRY_SLEEP)


def list_remote(ftp, remote_dir, pattern, business_date):
    ftp.cwd(remote_dir)
    names = []
    try:
        names = ftp.nlst()
    except ftplib.error_perm, e:
        # empty directories answer 550 on some servers
        if '550' in str(e):
            return []
        raise
    wanted = []
    regex = re.compile(pattern)
    for name in names:
        m = regex.match(name)
        if not m:
            continue
        if business_date and m.group(1) != business_date:
            continue
        wanted.append(name)
    wanted.sort()
    return wanted


def download(ftp, name, local_dir):
    local_path = os.path.join(local_dir, name)
    remote_size = None
    try:
        remote_size = ftp.size(name)
    except ftplib.error_perm:
        pass  # SIZE not supported in ASCII mode on SUP10021's server
    fh = open(local_path, 'wb')
    try:
        ftp.retrbinary('RETR %s' % name, fh.write)
    finally:
        fh.close()
    local_size = os.path.getsize(local_path)
    if remote_size is not None and remote_size != local_size:
        raise IOError('size mismatch for %s: remote %s local %s' % (name, remote_size, local_size))
    log('downloaded %s (%d bytes)' % (name, local_size))
    return local_path


def gunzip(path):
    if not path.endswith('.gz'):
        return path
    target = path[:-3]
    src = gzip.open(path, 'rb')
    dst = open(target, 'wb')
    while True:
        chunk = src.read(1024 * 1024)
        if not chunk:
            break
        dst.write(chunk)
    src.close()
    dst.close()
    os.remove(path)
    return target


def count_records(path):
    n = 0
    fh = open(path)
    for line in fh:
        if line.strip():
            n += 1
    fh.close()
    return max(n - 1, 0)  # header row


def fetch_manifest_count(vendor, name):
    url = MANIFEST_URL % (vendor, name)
    try:
        resp = urllib2.urlopen(url, timeout=30)
        body = resp.read()
    except urllib2.HTTPError, e:
        if e.code == 404:
            log('no manifest for %s' % name)
            return None
        raise
    except urllib2.URLError, e:
        log('manifest server unreachable: %s' % e)
        return None
    for line in body.splitlines():
        if line.startswith('RECORDS='):
            return int(line.split('=', 1)[1])
    return None


def hdfs_put(local_path, feed, business_date, dry_run):
    target_dir = '%s/%s/%s' % (LANDING_ROOT, feed, business_date)
    if dry_run:
        log('[dry-run] would put %s into %s' % (local_path, target_dir))
        return
    rc = subprocess.call([HDFS_BIN, 'dfs', '-mkdir', '-p', target_dir])
    if rc != 0:
        raise IOError('hdfs mkdir %s failed with %d' % (target_dir, rc))
    rc = subprocess.call([HDFS_BIN, 'dfs', '-put', '-f', local_path, target_dir])
    if rc != 0:
        raise IOError('hdfs put %s failed with %d' % (local_path, rc))
    log('put %s -> %s' % (os.path.basename(local_path), target_dir))


def pull_vendor(vendor, business_date, dry_run=False):
    if vendor not in VENDORS:
        log('unknown vendor %s' % vendor)
        return 2
    remote_dir, pattern, feed = VENDORS[vendor]
    local_dir = os.path.join(LOCAL_STAGING, vendor, business_date)
    if not os.path.isdir(local_dir):
        os.makedirs(local_dir)
    pulled = load_state(vendor)
    ftp = connect()
    errors = 0
    try:
        names = list_remote(ftp, remote_dir, pattern, business_date)
        log('%d candidate file(s) for %s %s' % (len(names), vendor, business_date))
        for name in names:
            if name in pulled:
                log('skip %s (already pulled)' % name)
                continue
            try:
                path = gunzip(download(ftp, name, local_dir))
                records = count_records(path)
                expected = fetch_manifest_count(vendor, name)
                if expected is not None and expected != records:
                    log('ERROR %s has %d records, manifest says %d - not loaded' % (name, records, expected))
                    errors += 1
                    continue
                hdfs_put(path, feed, business_date, dry_run)
                if not dry_run:
                    save_state(vendor, name)
            except IOError, e:
                log('ERROR pulling %s: %s' % (name, e))
                errors += 1
    finally:
        try:
            ftp.quit()
        except Exception:
            ftp.close()
    if errors:
        return 1
    return 0


def main(argv):
    try:
        opts, args = getopt.getopt(argv, 'hv:d:n', ['help', 'vendor=', 'date=', 'dry-run'])
    except getopt.GetoptError, e:
        print str(e)
        usage()
    vendor = None
    business_date = (datetime.now() - timedelta(days=1)).strftime('%Y%m%d')
    dry_run = False
    for opt, val in opts:
        if opt in ('-h', '--help'):
            usage()
        elif opt in ('-v', '--vendor'):
            vendor = val.upper()
        elif opt in ('-d', '--date'):
            business_date = val.replace('-', '')
        elif opt in ('-n', '--dry-run'):
            dry_run = True
    if not re.match(r'^\d{8}$', business_date):
        print 'invalid date %s' % business_date
        return 2
    vendors = [vendor] if vendor else sorted(VENDORS.keys())
    rc = 0
    for v in vendors:
        log('=== pulling %s for %s%s' % (v, business_date, ' (dry run)' if dry_run else ''))
        result = pull_vendor(v, business_date, dry_run)
        if result:
            rc = result
    return rc


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
