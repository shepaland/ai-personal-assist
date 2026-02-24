from __future__ import annotations

import base64
from typing import Any

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

from .config import settings


class K8sSecretStore:
    def __init__(self, namespace: str | None = None) -> None:
        self.namespace = namespace or settings.k8s_namespace
        try:
            config.load_incluster_config()
        except Exception:
            config.load_kube_config()
        self.api = client.CoreV1Api()

    def put_secret(self, name: str, kv: dict[str, str]) -> None:
        body = client.V1Secret(
            metadata=client.V1ObjectMeta(name=name, namespace=self.namespace),
            type="Opaque",
            string_data=kv,
        )
        try:
            self.api.replace_namespaced_secret(name=name, namespace=self.namespace, body=body)
        except ApiException as ex:
            if ex.status == 404:
                self.api.create_namespaced_secret(namespace=self.namespace, body=body)
                return
            raise

    def get_secret(self, name: str) -> dict[str, str]:
        item = self.api.read_namespaced_secret(name=name, namespace=self.namespace)
        data: dict[str, Any] = item.data or {}
        return {k: base64.b64decode(v).decode("utf-8") for k, v in data.items()}
