#!/usr/bin/env bash
set -euo pipefail

NAMESPACE=personal-assistant

kubectl apply -f k8s/namespace.yaml
kubectl -n "$NAMESPACE" apply -f k8s/rbac.yaml
kubectl -n "$NAMESPACE" apply -f k8s/configmap.yaml
kubectl -n "$NAMESPACE" apply -f k8s/deployments.yaml
