#!/usr/bin/env bash
# Package src/ into dist/synthmart.zip and push the application to HDFS
# where the Oozie workflows expect it (${appPath} in config/job.properties).
set -euo pipefail
source "$(dirname "$0")/common_env.sh"

mkdir -p "${REPO_ROOT}/dist"
( cd "${SRC_DIR}" && run zip -qr "${PY_FILES_ZIP}" synthmart -x '*/__pycache__/*' 'synthmart/legacy/*' )

run hdfs dfs -mkdir -p "${HDFS_APP_ROOT}"
for dir in dags sql scripts config src dist; do
    run hdfs dfs -put -f "${REPO_ROOT}/${dir}" "${HDFS_APP_ROOT}/"
done
run hdfs dfs -chmod -R 750 "${HDFS_APP_ROOT}"
