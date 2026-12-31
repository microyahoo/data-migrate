#!/usr/bin/env bash
set -euo pipefail

namespace="${DATAFLUX_E2E_NAMESPACE:-dataflux}"
server_selector="${DATAFLUX_E2E_SERVER_SELECTOR:-app=dataflux}"
agent_selector="${DATAFLUX_E2E_AGENT_SELECTOR:-app=rclone-worker}"
agent_container="${DATAFLUX_E2E_AGENT_CONTAINER:-agent}"
max_seconds="${DATAFLUX_E2E_FAILOVER_MAX_SECONDS:-75}"

if [[ "${DATAFLUX_E2E_ALLOW_DISRUPTION:-}" != "1" ]]; then
  echo "refusing to delete the active Server Pod; set DATAFLUX_E2E_ALLOW_DISRUPTION=1" >&2
  exit 2
fi

server_count="$(kubectl get pods -n "${namespace}" -l "${server_selector}" --no-headers | wc -l)"
if [[ "${server_count}" -ne 2 ]]; then
  echo "expected exactly two Server Pods, got ${server_count}" >&2
  exit 1
fi

ready_servers() {
  kubectl get pods -n "${namespace}" -l "${server_selector}" \
    -o 'custom-columns=NAME:.metadata.name,UID:.metadata.uid,READY:.status.conditions[?(@.type=="Ready")].status' \
    --no-headers | awk '$3 == "True" { print $1 " " $2 }'
}

before_ready="$(ready_servers)"
if [[ "$(printf '%s\n' "${before_ready}" | sed '/^$/d' | wc -l)" -ne 1 ]]; then
  echo "expected exactly one ready Server before failover: ${before_ready}" >&2
  exit 1
fi
old_primary="${before_ready%% *}"
old_uid="${before_ready##* }"
agent_before="$(kubectl get pods -n "${namespace}" -l "${agent_selector}" \
  -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.uid}{" "}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | sort)"
if [[ -z "${agent_before}" ]]; then
  echo "no Agent Pods found" >&2
  exit 1
fi

started_at="$(date +%s)"
kubectl delete pod -n "${namespace}" "${old_primary}" --wait=false

new_primary=""
new_uid=""
while (( $(date +%s) - started_at <= max_seconds )); do
  current="$(ready_servers)"
  if [[ "$(printf '%s\n' "${current}" | sed '/^$/d' | wc -l)" -eq 1 ]]; then
    candidate="${current%% *}"
    candidate_uid="${current##* }"
    if [[ "${candidate_uid}" != "${old_uid}" ]]; then
      new_primary="${candidate}"
      new_uid="${candidate_uid}"
      break
    fi
  fi
  sleep 1
done
if [[ -z "${new_primary}" ]]; then
  echo "no replacement primary became ready within ${max_seconds}s" >&2
  exit 1
fi
primary_ready_at="$(date +%s)"

new_primary_ip="$(kubectl get pod -n "${namespace}" "${new_primary}" -o jsonpath='{.status.podIP}')"
endpoint_ips=""
while (( $(date +%s) - started_at <= max_seconds )); do
  endpoint_ips="$(kubectl get endpoints -n "${namespace}" dataflux -o jsonpath='{range .subsets[*].addresses[*]}{.ip}{"\n"}{end}' | sed '/^$/d')"
  endpoint_count="$(printf '%s\n' "${endpoint_ips}" | sed '/^$/d' | wc -l)"
  if [[ "${endpoint_count}" -eq 1 && "${endpoint_ips}" == "${new_primary_ip}" ]]; then
    break
  fi
  sleep 1
done
if [[ "${endpoint_ips}" != "${new_primary_ip}" ]]; then
  echo "Service endpoint ${endpoint_ips:-<none>} did not converge to new primary ${new_primary_ip}" >&2
  exit 1
fi
endpoint_ready_at="$(date +%s)"

agents_ready=false
while (( $(date +%s) - started_at <= max_seconds )); do
  agents_ready=true
  while read -r agent_pod; do
    if [[ -z "${agent_pod}" ]] || ! kubectl exec -n "${namespace}" "${agent_pod}" -c "${agent_container}" -- \
      wget -qO- http://127.0.0.1:9081/readyz >/dev/null 2>&1; then
      agents_ready=false
      break
    fi
  done < <(kubectl get pods -n "${namespace}" -l "${agent_selector}" -o name)
  if [[ "${agents_ready}" == "true" ]]; then
    break
  fi
  sleep 1
done
if [[ "${agents_ready}" != "true" ]]; then
  echo "Agent Pods did not reconnect to the new primary within ${max_seconds}s" >&2
  exit 1
fi
agents_ready_at="$(date +%s)"

agent_after="$(kubectl get pods -n "${namespace}" -l "${agent_selector}" \
  -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.uid}{" "}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | sort)"
if [[ "${agent_after}" != "${agent_before}" ]]; then
  echo "Agent/rclone deployment units restarted during Server failover" >&2
  diff -u <(printf '%s\n' "${agent_before}") <(printf '%s\n' "${agent_after}") || true
  exit 1
fi

topology_restored=false
while (( $(date +%s) - started_at <= max_seconds )); do
  server_count="$(kubectl get pods -n "${namespace}" -l "${server_selector}" --no-headers | wc -l)"
  running_count="$(kubectl get pods -n "${namespace}" -l "${server_selector}" \
    -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}' | awk '$1 == "Running" { count++ } END { print count + 0 }')"
  ready_count="$(ready_servers | sed '/^$/d' | wc -l)"
  if [[ "${server_count}" -eq 2 && "${running_count}" -eq 2 && "${ready_count}" -eq 1 ]]; then
    topology_restored=true
    break
  fi
  sleep 1
done
if [[ "${topology_restored}" != "true" ]]; then
  echo "Server Deployment did not restore two Running Pods with exactly one primary" >&2
  exit 1
fi
topology_restored_at="$(date +%s)"

elapsed="$(( $(date +%s) - started_at ))"
echo "Agent control failover passed: old_primary=${old_primary} new_primary=${new_primary} primary_ready_seconds=$((primary_ready_at - started_at)) endpoint_ready_seconds=$((endpoint_ready_at - started_at)) agent_reconnected_seconds=$((agents_ready_at - started_at)) topology_restored_seconds=$((topology_restored_at - started_at)) total_seconds=${elapsed} agents_unchanged=true"
