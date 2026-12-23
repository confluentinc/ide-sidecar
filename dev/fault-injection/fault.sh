#!/usr/bin/env bash
# Runs a local WireMock between the sidecar (or the extension) and the servers it calls, and turns
# fault scenarios on and off through WireMock's admin API. Everything passes through to the real
# server until a scenario is on. See README.md.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PORT="${FAULT_PORT:-26640}"
HTTPS_PORT="${FAULT_HTTPS_PORT:-26641}"
CONTAINER="${FAULT_CONTAINER:-ide-sidecar-faults}"
IMAGE="wiremock/wiremock:3.13.1"
BASE="http://localhost:${PORT}"
ADMIN="${BASE}/__admin"

usage() {
  cat <<EOF
usage: fault.sh <command> [args]

  up [sr-url]        start WireMock on :${PORT} (HTTPS :${HTTPS_PORT}), or turn every scenario off
                     if it's already running; passthrough only
  down               stop and remove the WireMock container
  sr <url>           pass Schema Registry traffic through to <url> (found on 'up' if running)
  env                print the env vars that point the sidecar and extension at WireMock
  cert [file]        save WireMock's HTTPS certificate as PEM (default: ./wiremock-cert.pem)
  list               list scenarios
  <scenario>...      turn these scenarios on (replacing any that are on)
  reset              turn every scenario off, back to passthrough only
  status             show the Schema Registry upstream and the scenarios that are on
  log [filter]       show recent requests: time, method, URL, status, ms, scenario
  count [filter]     count recent requests by method and path, with first and last times
  clear              empty the request journal
  trickle-headers [seconds] [all]
                     run a stand-in Schema Registry on :${TRICKLE_PORT:-26642} that sends each
                     response's headers a byte at a time for [seconds] (default 60); Ctrl-C stops it.
                     The status check (/schemas/types) is answered at once unless 'all' is given
EOF
}

die() {
  echo "fault.sh: $*" >&2
  exit 1
}

need() {
  command -v "$1" >/dev/null 2>&1 || die "$1 is required"
}

admin() {
  local method=$1 path=$2
  shift 2
  curl -fsS -X "${method}" "${ADMIN}${path}" "$@"
}

running() {
  curl -fsS -o /dev/null "${ADMIN}/health" 2>/dev/null
}

require_running() {
  running || die "WireMock isn't running on :${PORT}; run 'fault.sh up' first"
}

# The host port of the Schema Registry container the extension starts, if there is one.
find_sr() {
  local id
  id=$(docker ps --format '{{.ID}} {{.Image}}' | awk '/cp-schema-registry/ {print $1; exit}')
  [[ -n "${id}" ]] || return 1
  docker port "${id}" | awk -F: 'NR == 1 {print "http://localhost:" $NF}'
}

cmd_up() {
  need docker
  need jq
  if ! running; then
    docker rm -f "${CONTAINER}" >/dev/null 2>&1 || true
    # loopback only: the admin API has no auth, and its request journal holds sign-in tokens
    docker run -d --name "${CONTAINER}" \
      -p "127.0.0.1:${PORT}:8080" -p "127.0.0.1:${HTTPS_PORT}:8443" \
      --add-host=host.docker.internal:host-gateway \
      -v "${HERE}/mappings:/home/wiremock/mappings:ro" \
      -v "${HERE}/files:/home/wiremock/__files:ro" \
      "${IMAGE}" \
      --https-port 8443 --async-response-enabled=true --max-request-journal=5000 \
      --disable-banner >/dev/null
    for _ in $(seq 1 60); do
      running && break
      sleep 0.5
    done
    running || die "WireMock didn't start; see 'docker logs ${CONTAINER}'"
  fi
  reset_faults
  echo "WireMock is up on ${BASE} (HTTPS https://localhost:${HTTPS_PORT}), passthrough only"
  local sr=${1:-${SR_UPSTREAM:-}}
  if [[ -z "${sr}" ]]; then
    sr=$(find_sr) || true
  fi
  if [[ -n "${sr}" ]]; then
    cmd_sr "${sr}"
  else
    echo "No Schema Registry container found. Start the local one from the extension, then run"
    echo "'fault.sh sr <url>' (or 'fault.sh up' again)."
  fi
}

cmd_down() {
  need docker
  docker rm -f "${CONTAINER}" >/dev/null 2>&1 && echo "WireMock stopped" || echo "not running"
}

cmd_sr() {
  require_running
  local url=${1:?usage: fault.sh sr <url>}
  # WireMock runs in a container, so the host's localhost is host.docker.internal there
  url=$(echo "${url%/}" | sed -E 's#//(localhost|127\.0\.0\.1)([:/]|$)#//host.docker.internal\2#')
  admin POST /mappings/remove-by-metadata -d '{"matchesJsonPath": "$.srUpstream"}' >/dev/null
  jq -n --arg url "${url}" '{
    name: "passthrough: Schema Registry (everything not matched above)",
    priority: 10,
    request: {urlPattern: ".*"},
    response: {proxyBaseUrl: $url},
    metadata: {srUpstream: $url}
  }' | admin POST /mappings -d @- >/dev/null
  echo "Schema Registry traffic passes through to ${url}"
  echo "Point a Direct connection's Schema Registry URL at ${BASE}"
}

sr_upstream() {
  admin GET /mappings | jq -r '[.mappings[] | .metadata.srUpstream // empty] | first // empty'
}

cmd_env() {
  local v="IDE_SIDECAR_CONNECTIONS_CCLOUD"
  cat <<EOF
export ${v}_CONTROL_PLANE_BASE_URL='${BASE}'
export ${v}_CONTROL_PLANE_TOKEN_EXCHANGE_URI='${BASE}/ccloud/api/sessions'
export ${v}_CONTROL_PLANE_TOKEN_CHECK_JWT_URI='${BASE}/ccloud/api/check_jwt'
export ${v}_DATA_PLANE_TOKEN_EXCHANGE_URI='${BASE}/ccloud/api/access_tokens'
export ${v}_ID_TOKEN_EXCHANGE_URI_PROD='${BASE}/ccloud-login/oauth/token'
export ${v}_RESOURCES_ORG_LIST_URI='${BASE}/ccloud/api/org/v2/organizations'
export ${v}_RESOURCES_ENV_LIST_URI='${BASE}/ccloud/api/org/v2/environments'
export ${v}_RESOURCES_LKC_LIST_URI='${BASE}/ccloud/api/cmk/v2/clusters?environment=%s'
export ${v}_RESOURCES_SR_LIST_URI='${BASE}/ccloud/api/srcm/v3/clusters?environment=%s'
export ${v}_RESOURCES_FLINK_COMPUTE_POOLS_URI='${BASE}/ccloud/api/fcpm/v2/compute-pools?environment=%s'
export CONFLUENT_VSCODE_CCLOUD_STATUS_API_URL='${BASE}/api/v2/summary.json'
export CONFLUENT_VSCODE_SCAFFOLDING_SERVICE_URL='${BASE}'
EOF
}

cmd_cert() {
  need openssl
  local out=${1:-wiremock-cert.pem}
  # s_client exits nonzero on the self-signed certificate, so only x509's status counts
  { openssl s_client -connect "localhost:${HTTPS_PORT}" </dev/null 2>/dev/null || true; } |
    openssl x509 -outform PEM >"${out}" || die "couldn't read the certificate; is WireMock up?"
  echo "Saved WireMock's certificate to ${out}"
}

cmd_list() {
  local f
  for f in "${HERE}"/scenarios/*.json; do
    printf '%-28s %s\n' "$(basename "${f}" .json)" "$(jq -r .description "${f}")"
  done
}

reset_faults() {
  admin POST /mappings/remove-by-metadata -d '{"matchesJsonPath": "$.fault"}' >/dev/null
  admin POST /scenarios/reset >/dev/null
}

cmd_reset() {
  require_running
  reset_faults
  echo "All scenarios off: passthrough only"
}

cmd_apply() {
  require_running
  local name f sr
  for name in "$@"; do
    [[ -f "${HERE}/scenarios/${name}.json" ]] || die "no scenario '${name}'; see 'fault.sh list'"
  done
  sr=$(sr_upstream)
  reset_faults
  for name in "$@"; do
    f="${HERE}/scenarios/${name}.json"
    if grep -q '"SR_UPSTREAM"' "${f}" && [[ -z "${sr}" ]]; then
      die "${name} passes through to Schema Registry; run 'fault.sh sr <url>' first"
    fi
    # each stub is tagged so 'reset' can find it, and outranks the passthrough stubs
    jq --arg name "${name}" --arg sr "${sr}" '{
      mappings: [.mappings[]
        | .priority = (.priority // 1)
        | .metadata.fault = $name
        | .name = (.name // $name)
        | if .response.proxyBaseUrl == "SR_UPSTREAM" then .response.proxyBaseUrl = $sr else . end
        | if .scenarioName then .scenarioName = $name else . end],
      importOptions: {duplicatePolicy: "OVERWRITE", deleteAllNotInImport: false}
    }' "${f}" | admin POST /mappings/import -d @- >/dev/null
    echo "on: ${name}: $(jq -r .description "${f}")"
  done
}

cmd_status() {
  require_running
  local sr
  sr=$(sr_upstream)
  echo "WireMock:        ${BASE} (HTTPS https://localhost:${HTTPS_PORT})"
  echo "Schema Registry: ${sr:-not set (fault.sh sr <url>)}"
  echo "Scenarios on:    $(admin GET /mappings |
    jq -r '[.mappings[] | .metadata.fault // empty] | unique | join(", ") | if . == "" then "none" else . end')"
}

# Journal entries, oldest first, as tab-separated fields. The Authorization column shows only the
# scheme (Basic, Bearer), never the credentials.
journal() {
  admin GET "/requests?limit=${FAULT_LOG_LIMIT:-200}" | jq -r '.requests | reverse | .[] | [
    (.request.loggedDate / 1000 | strflocaltime("%H:%M:%S")),
    .request.method,
    .request.url,
    (.responseDefinition.fault // (.response.status // "-" | tostring)),
    (.timing.totalTime // "-" | tostring),
    (.stubMapping.metadata.fault // "pass"),
    ((.request.headers.Authorization // .request.headers.authorization // "-") | split(" ")[0])
  ] | @tsv'
}

cmd_log() {
  require_running
  local filter=${1:-}
  printf 'TIME\tMETHOD\tURL\tSTATUS\tMS\tSCENARIO\tAUTH\n'
  journal | grep -F -- "${filter}" || true
}

cmd_count() {
  require_running
  local filter=${1:-}
  printf 'COUNT\tFIRST\tLAST\tMETHOD\tPATH\n'
  journal | grep -F -- "${filter}" | awk -F'\t' '{
    split($3, u, "?"); key = $2 "\t" u[1]
    if (!(key in n)) { first[key] = $1; order[++k] = key }
    n[key]++; last[key] = $1
  } END { for (i = 1; i <= k; i++) { key = order[i]; print n[key] "\t" first[key] "\t" last[key] "\t" key } }'
}

cmd_clear() {
  require_running
  admin DELETE /requests >/dev/null
  echo "Request journal cleared"
}

main() {
  need curl
  local cmd=${1:-help}
  shift || true
  case "${cmd}" in
    up) cmd_up "$@" ;;
    down) cmd_down ;;
    sr) cmd_sr "$@" ;;
    env) cmd_env ;;
    cert) cmd_cert "$@" ;;
    list) need jq && cmd_list ;;
    reset) cmd_reset ;;
    status) need jq && cmd_status ;;
    log) need jq && cmd_log "$@" ;;
    count) need jq && cmd_count "$@" ;;
    clear) cmd_clear ;;
    trickle-headers) need java && exec java "${HERE}/TrickleHeaders.java" "${TRICKLE_PORT:-26642}" "${1:-60}" "${2:-}" ;;
    help | -h | --help) usage ;;
    *) need jq && cmd_apply "${cmd}" "$@" ;;
  esac
}

main "$@"
