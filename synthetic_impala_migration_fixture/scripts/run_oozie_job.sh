#!/usr/bin/env bash
# Submit a workflow, coordinator or the bundle to Oozie.
# Usage: run_oozie_job.sh <dags/APP.xml> [extra -D key=value ...]
set -euo pipefail
source "$(dirname "$0")/common_env.sh"
OOZIE_URL="${OOZIE_URL:-https://oozie.example.invalid:11443/oozie}"

APP="${1:?usage: $0 <dags/APP.xml> [-D k=v ...]}"; shift
[[ -f "${REPO_ROOT}/${APP}" ]] || { log "no such app ${APP}"; exit 1; }
case "$(basename "${APP}")" in
    wf_*)     PROP=oozie.wf.application.path;    CFG="${CONFIG_DIR}/job.properties" ;;
    coord_*)  PROP=oozie.coord.application.path; CFG="${CONFIG_DIR}/coordinator.properties" ;;
    bundle_*) PROP=oozie.bundle.application.path; CFG="${CONFIG_DIR}/coordinator.properties" ;;
    *) log "unknown app type"; exit 1 ;;
esac
run oozie job -oozie "${OOZIE_URL}" -config "${CFG}" \
    -D "${PROP}=hdfs://synthns${HDFS_APP_ROOT}/${APP}" "$@" -run
