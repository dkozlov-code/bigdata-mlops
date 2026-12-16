#!/usr/bin/env bash
set -euo pipefail
k() { kubectl -n taxi "$@"; }
k create configmap prometheus-config --from-file=monitoring/prometheus --dry-run=client -o yaml | k apply -f -
k create configmap grafana-dashboards --from-file=monitoring/grafana/dashboards --dry-run=client -o yaml | k apply -f -
k create configmap grafana-provision --from-file=monitoring/grafana/provisioning.yml --dry-run=client -o yaml | k apply -f -
k apply -f kubernetes/manifests/monitoring.yaml
