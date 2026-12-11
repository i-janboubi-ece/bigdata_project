#!/usr/bin/env bash
# Lance la verification DuckDB comme Job Kubernetes (k8s/verify-job.yaml) et affiche sa trace.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs
kubectl create configmap dvf-verify-src --from-file=src/03_verify_duckdb.py --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic dvf-s3-creds \
  --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" \
  --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" --from-literal=AWS_ENDPOINT_URL="$AWS_ENDPOINT_URL" \
  --from-literal=BUCKET="${BUCKET:-$KUBERNETES_NAMESPACE}" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl delete job dvf-verify-duckdb --ignore-not-found
kubectl apply -f k8s/verify-job.yaml
kubectl wait --for=condition=complete job/dvf-verify-duckdb --timeout=300s || true
kubectl get job,pods -l app=bigdata-project -o wide
kubectl logs job/dvf-verify-duckdb > logs/k8s_verify_job_$(date -u +%Y%m%dT%H%M%SZ).log
