# Deploy notes

1) Build and push image:

```bash
docker build -t ghcr.io/your-org/personal-assistant:latest .
docker push ghcr.io/your-org/personal-assistant:latest
```

2) Initialize DB schema:

```bash
psql "postgresql://postgres:password@192.168.1.38:5432/personal_assistant" -f scripts/init_db.sql
```

3) Apply kubernetes manifests:

```bash
kubectl apply -f k8s/namespace.yaml
kubectl -n personal-assistant apply -f k8s/rbac.yaml
kubectl -n personal-assistant apply -f k8s/configmap.yaml
kubectl -n personal-assistant apply -f k8s/runtime-secret.example.yaml
kubectl -n personal-assistant apply -f k8s/deployments.yaml
```

4) Telegram source secret example (created manually):

```bash
kubectl -n personal-assistant create secret generic tg-main \
  --from-literal=API_ID='123456' \
  --from-literal=API_HASH='...' \
  --from-literal=SESSION_STRING='...'
```

Then in bot:

```text
/set_tg_source main tg-main
/dialogs <source_id>
/watch <source_id> tg:<dialog_id> <label>
```
