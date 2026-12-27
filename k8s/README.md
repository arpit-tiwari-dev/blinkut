# Local Kubernetes evaluation

This Kustomize overlay starts the core services with one replica per role. PostgreSQL and the event broker use separate persistent claims. The cache is ephemeral. The local-only credentials and evaluation routes are intended for an isolated namespace. Use Compose for Grafana, Loki, Prometheus and k6.

Validate with `kubectl kustomize k8s`. The development machine had no running Minikube cluster. Runtime behavior on Kubernetes is unverified.

For a running Minikube with a default storage class and the intended current context, build and load the image, then run these commands at the repository root.

```sh
docker compose build gateway
minikube image load blinkut:local
kubectl --context minikube create namespace blinkut
kubectl --context minikube -n blinkut apply -k k8s
kubectl --context minikube -n blinkut wait --for=condition=available deployment --all --timeout=300s
kubectl --context minikube -n blinkut port-forward service/gateway 18080:8080
```

Use http://127.0.0.1:18080/api for TEST_URL in a second terminal. Pods retry startup while PostgreSQL initializes. The bootstrap SQL runs only on a new volume. Keep init.sql in sync with the root copy. When changing the application image, reload it and restart the application deployments.
