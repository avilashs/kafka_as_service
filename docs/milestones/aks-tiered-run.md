# Run: Kafka on AKS with Azure Blob as tiered storage (December 2026)

A real run, not a design: a Kafka cluster rendered by the platform's engine and run by Strimzi on AKS, with the platform authorizer and topic policy, its old log segments in an Azure storage account (Blob). Done by hand with the Azure REST API (no OpenTofu: the credential was a bearer token, which OpenTofu cannot use), so `infra/azure` was **not** the thing that created this.

## What ran

| Piece | Value |
|---|---|
| Region / resource group | eastus2 / `streamcell-aks-test` (tag `purpose=streamcell-tiered-storage-test`) |
| AKS | Free tier, 6 × `Standard_D2s_v3` (a `system` pool labelled `streamcell.dev/pool=control` and a `shared` pool labelled `shared`), Azure CNI overlay, **Cilium** data plane and network policy, Kubernetes 1.36.6 |
| Image | `streamcell/kafka:4.3.1-tiered`, built by ACR Tasks from `deploy/images/kafka/Dockerfile.acr` of this repository (Strimzi Kafka 4.3.1 + the platform plugin + Aiven tiered storage 1.2.1) |
| Cluster | `cmd/streamcell-render` output for a shared-tier `dev.small`, 3 brokers, `tieredStorage: true`, internal TLS listener only (no gateway), Strimzi 1.3.0 |
| Blob store | storage account (StorageV2, LRS), one container named after the cluster, shared-key access |

## Results

- 3 brokers, 3 controllers, Cruise Control and the entity operator running; Kafka `Ready`.
- A tenant (TLS user `demo`) created a topic with `remote.storage.enable=true`, 1 MiB segments, `local.retention.bytes=2 MiB` through the platform's topic policy, and produced 200 000 records of 1 KiB (200 MB) with `acks=all`.
- **The storage account holds 594 objects, 206 MB** for that topic; each broker keeps about **7 MiB** of it on its disk (the rest of each partition is only in Blob).
- Earliest offsets 0, earliest local offsets 57 285 to 72 360 per partition.
- A consumer read all 200 000 records from offset 0 in 24 s; the older part comes from Blob.

Not measured here: broker replacement, throughput limits, latency, behaviour under faults, costs of Blob requests.

## What the real cloud taught

| Finding | What it means |
|---|---|
| This subscription has **no availability zones** for the VM sizes in eastus2 and **restricts most VM sizes** (the D2ds_v5 of `infra/azure` is refused; `Standard_D2s_v3` worked). | `infra/azure/cell` defaults need changing for this subscription (zones, VM size). Not tried against it. |
| The token **cannot create role assignments** (Contributor, not Owner). | AKS could not be given `AcrPull` on the registry; an image pull secret from the registry's admin credential was used instead. |
| Cilium evaluates the egress policy on the **real address of the API server**, not the `kubernetes` service address: with only `10.0.0.1/32` allowed, the brokers' init and the Strimzi config provider timed out. | `deploy/azure/up.sh` collects `endpoints/kubernetes` already; the render tool run here needed the same address in `apiServerCIDRs`. |
| Cruise Control with the dev size (500m CPU limit, 15 s probe delay) does not become ready on `D2s_v3` nodes and blocks the entity operator. | Probes and CPU had to be raised by patch (liveness 120 s, 1 CPU). The dev sizes need longer probes or more CPU on slow nodes. |
| Brokers reached the storage account through a `0.0.0.0/0:443` egress rule: Azure storage has no stable address range. | A private endpoint (tight CIDR) or FQDN-based policy is needed for a production design. |

## Open points

The storage account key is in the Kafka resource's plain configuration (the plugin reads it from there); production needs a workload identity scoped to the cluster's container. The container was created by hand. Nothing deletes the blobs when the cluster is deleted. The cluster, registry and storage account are running and cost about $0.6 per hour until deleted: delete the resource group `streamcell-aks-test` to remove everything.
