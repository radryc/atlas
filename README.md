# Atlas — P0-32 Capacity Management

Atlas is Strata's multi-cloud capacity brokerage and routing plane. It sits
above Kubernetes clusters (delegating node scaling to Karpenter / Cluster
Autoscaler / GKE Autopilot) and external API/LLM providers, with a fast control
loop separated from Guardian's audited slow loop.

## Binaries

- `atlasd` — control plane: gRPC `AtlasControl`, OIDC/ACL REST API, MonoFS
  `/atlas/v1/*` store, optimizer, guardrails, decision traces, leader lease,
  optional `/atlas/v1` region replication mirror, Doctor timeline emitter.
- `atlas-agent` — per-cluster daemon: supply snapshots (Nodes/Pods/Metrics/
  NodeClaim/events/RTT), monotonic epoch plan application, Deployment scaling,
  optional Tier-1 Envoy `HTTPRoute`/`Backend`/`BackendTLSPolicy` reconciliation
  (only when `ATLAS_GATEWAY_NAME` is set) with `X-Strata-Atlas-Hop: 1` loop
  prevention, fail-static local cache, and optional peer gossip fallback.
  `atlasd`, the agent's scaling/fail-static path, `atlas-gateway`, `atlasctl`
  and the Doctor UI proxy do not require Envoy Gateway or LB-Edge.
- `atlas-gateway` — L7 API/LLM proxy: virtual keys, RPM/TPM/concurrency/USD
  limits, provider adapters (OpenAI, Anthropic, Gemini, OpenAI-compatible),
  SSE token accounting, and pre-flush 429/502/503 failover.
- `atlasctl` — operator CLI: `pools`, `plan`, `explain`, `simulate`, `drain`,
  `restore`, `freeze`, `unfreeze`, `keys create|list|revoke`.

## Feature flags (dark-ship defaults)

| Flag | Default | Purpose |
|---|---|---|
| `ATLAS_ENABLED` | `false` | Enables Atlas control loop |
| `ATLAS_MODE` | `observe` | `observe` computes plans without mutation; `active` applies |
| `GUARDIAN_ATLAS_POOLS_ENABLED` | `false` | Allows Guardian Partitions to bind `defaults.capacity.poolSet` |
| `ATLAS_GATEWAY_ENABLED` | `false` | Enables `atlas-gateway` |
| `ATLAS_COST_BLEND` | `false` | Blends fresh (<48h) `doctor-cost` effective rates |
| `ATLAS_JOINS_GATE` | `false` | Enables Guardian joins downstream-health gate |
| `ATLAS_HA_MODE` | `single` | `active-active` uses leased regional `atlasd` ownership |

## Quick start (offline)

```bash
cd atlas
go test ./...
go build ./cmd/atlasctl
./atlasctl simulate --snapshot scenario.yaml --fail-pool aws-eu
./atlasctl explain prod/checkout --plan last-plan.json
```

## Storage layout

Durable state lives under MonoFS `/atlas/v1/` via the live MonoFS gRPC
GuardianPath CAS API (`ATLAS_MONOFS_ROUTER` + `ATLAS_MONOFS_TOKEN`), with a
MonoFS-layout filesystem/PVC backend as local fallback:

```
pools/ poolsets/ rates/ commitments/ workloads/ plans/ decisions/ keys/
drains/ freeze.yaml .lease/atlasd-leader.json
```

All writes use `versionID` CAS and record `MutationContext` audit entries.
`atlas-agent` and `atlas-gateway` keep a fail-static local plan/routing cache
and reject stale epochs. A remote-cluster agent can point at a primary
`atlasd` with `atlas.atlasdAddr` (Helm) / `ATLAS_ATLASD_ADDR`, and `atlasd` can
mirror `/atlas/v1` to a peer region's MonoFS router with
`ATLAS_REPLICA_MONOFS_ROUTER`.

## Endpoints

- `atlasd`: `/healthz`, `/readyz`, `/v1/pools`, `/v1/poolsets`, `/v1/rates`,
  `/v1/commitments`, `/v1/workloads/...`, `/v1/plans/...`,
  `/v1/decisions/...`, `/v1/simulate`, `/v1/pools/{name}/drain|restore`,
  `/v1/freeze`, `/v1/unfreeze`, `/v1/keys`; gRPC `AtlasControl`.
- `atlas-gateway`: `/healthz`, `/readyz`, provider proxy paths (e.g.
  `/v1/chat/completions`, `/v1/messages`) authenticated with `Authorization:
  Bearer sk-strata-...`.
- `doctor-query`: `/v1/cost/rates` (per-pool amortized effective rates),
  `/v1/atlas/events` (Atlas decision timeline), and `/v1/atlas/*` proxy to
  atlasd used by the Doctor UI **Atlas Capacity** page (pools, placement
  explain, simulation, freeze/drain).

## Post-Quantum TLS & mTLS (`STRATA_TLS_*`, `STRATA_TLS_PQC`)

`atlasd`, `atlas-agent`, `atlas-gateway`, and the MonoFS `/atlas/v1` store client implement Strata's shared `STRATA_TLS_*` and `STRATA_TLS_PQC` contract (`internal/tlsconfig` + `monofs/pkg/pqtls`). When TLS is enabled (`STRATA_TLS_MODE=optional|required`), Atlas enforces TLS 1.3 with hybrid **ML-KEM** key exchange (`X25519MLKEM768`, `SecP256r1MLKEM768`, `SecP384r1MLKEM1024`) by default (`STRATA_TLS_PQC=preferred`), and rejects classical-only handshakes when `STRATA_TLS_PQC=required`.
