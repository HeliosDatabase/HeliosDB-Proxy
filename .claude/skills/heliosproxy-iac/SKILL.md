---
name: heliosproxy-iac
description: Deploy HeliosProxy via Kubernetes operator (CRD), Terraform provider, or Pulumi. Quick-start per surface and which to pick when. Use when the user says "operator", "Kubernetes", "CRD", "HeliosProxy resource", "Terraform", "TF provider", "Pulumi", or "IaC".
allowed-tools: Bash(kubectl *), Bash(helm *), Bash(terraform *), Bash(pulumi *), Read
related: [heliosproxy-overview, heliosproxy-install, heliosproxy-config]
---

# Infrastructure-as-Code Surfaces

Three managed IaC entry points exist for HeliosProxy (the Kubernetes
operator + Helm chart, Terraform provider, and Pulumi provider, available
on request from [sales@heliosdb.com](mailto:sales@heliosdb.com)). To
deploy HeliosProxy on Kubernetes directly with standard manifests and
`heliosdb-proxy check` initContainers, see the public
[Kubernetes deployment guide](https://heliosdb.com/docs/proxy/deployment/kubernetes/).

🟠 Mutating — IaC tools modify live cluster state.

## Pick a surface

| Surface | Best for | Availability |
|---|---|---|
| **Kubernetes operator** + `HeliosProxy` CRD | Kubernetes-native lifecycle & status reconciliation | On request (sales@heliosdb.com) |
| **Terraform provider** | Multi-cloud HCL pipelines | On request (sales@heliosdb.com) |
| **Pulumi provider** | TypeScript / Python IaC | On request (sales@heliosdb.com) |

## Recipes

### Recipe 1: Kubernetes operator quick-start

```bash
helm install heliosproxy <operator-chart> \
  --namespace heliosproxy --create-namespace
```

Declare a `HeliosProxy` custom resource:

```yaml
apiVersion: heliosproxy.heliosdatabase.io/v1
kind: HeliosProxy
metadata:
  name: prod-proxy
  namespace: heliosproxy
spec:
  image: ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.2.0
  replicas: 2
  nodes:
    - host: pg-primary.db
      port: 5432
      role: primary
      weight: 100
    - host: pg-replica-1.db
      port: 5432
      role: standby
      weight: 100
      tags: ["analytics", "vector"]
  pool:
    maxConnections: 200
  topology:
    provider: patroni
  service:
    type: ClusterIP
    pgPort: 5432
    adminPort: 9090
```

```bash
kubectl apply -f heliosproxy.yaml
kubectl -n heliosproxy get heliosproxy prod-proxy -w
```

### Recipe 2: Standard Kubernetes `initContainer` validation (`heliosdb-proxy check`)

When deploying without the operator, run `heliosdb-proxy check --strict`
as an `initContainer` so invalid ConfigMaps or expired TLS secrets fail
before traffic shifts:

```yaml
initContainers:
  - name: config-check
    image: ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.2.0
    args: ["check", "-c", "/etc/heliosproxy/proxy.toml", "--strict"]
    volumeMounts:
      - name: proxy-config
        mountPath: /etc/heliosproxy
        readOnly: true
```

### Recipe 3: Terraform provider

```hcl
terraform {
  required_providers {
    heliosproxy = {
      source  = "heliosdatabase/heliosproxy"
      version = "~> 3.0"
    }
  }
}

provider "heliosproxy" {
  kubeconfig = "~/.kube/config"
  namespace  = "heliosproxy"
}

resource "heliosproxy_instance" "prod" {
  name     = "prod-proxy"
  image    = "ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.2.0"
  replicas = 2

  node {
    host   = "pg-primary.db"
    port   = 5432
    role   = "primary"
    weight = 100
  }
  node {
    host   = "pg-replica-1.db"
    port   = 5432
    role   = "standby"
    weight = 100
  }
}
```

### Recipe 4: Pulumi (TypeScript)

```ts
import * as helios from "@heliosdatabase/pulumi-heliosproxy";

const prod = new helios.Instance("prod-proxy", {
  image:    "ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.2.0",
  replicas: 2,
  nodes: [
    { host: "pg-primary.db",   port: 5432, role: "primary", weight: 100 },
    { host: "pg-replica-1.db", port: 5432, role: "standby", weight: 100 },
  ],
});
```

### Recipe 5: Verify deployment & roll out an image upgrade

```bash
kubectl -n heliosproxy get all -l app.kubernetes.io/name=heliosproxy
kubectl -n heliosproxy port-forward svc/prod-proxy 9090:9090
curl -s http://127.0.0.1:9090/capabilities | jq .

kubectl -n heliosproxy patch heliosproxy prod-proxy \
  --type merge \
  -p '{"spec":{"image":"ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.2.0"}}'
```

## Pitfalls

- **Pin explicit `3.x` image tags** (`ghcr.io/heliosdatabase/hdb-heliosdb-proxy:3.2.0`),
  which are built with `--features all-features,postgres-topology`.
- **Set `terminationGracePeriodSeconds: 75`** (longer than
  `shutdown_drain_timeout_secs = 60`) and wire `readinessProbe` to
  `/readyz` and `livenessProbe` to `/livez`.
- **Multi-proxy HA**: when running `replicas >= 2`, keep
  `[auto_promote] enabled = false` and let Patroni (or your external HA
  manager) promote standbys while each proxy tracks the leader via
  `[topology] provider = "patroni"` or `"postgres"`.

## See also

- `heliosproxy-config` — rendered `proxy.toml` schema and `heliosdb-proxy check`
- `heliosproxy-shutdown` — pod drain and `terminationGracePeriodSeconds`
- `heliosproxy-health` — `/livez`, `/readyz`, and `/metrics/prometheus`
- Kubernetes deployment guide: <https://heliosdb.com/docs/proxy/deployment/kubernetes/>
