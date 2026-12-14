# ADR-0020: Tiered storage (KIP-405) on Azure Blob: a spike, optional per cluster

**Status:** Spike. Built and measured on kind against the Azurite emulator ([report](../milestones/spike-tiered-storage.md)); not run against real Azure Blob.

## Context

Kafka's data lives on the brokers' disks. Replacing or adding a broker therefore copies whole partitions, which is slow and loads the cluster (the "rebalance storm"), and disks must be sized for the full retention. The platform runs stock Apache Kafka (no fork), so the disks cannot be removed; Kafka has no diskless mode (KIP-1150 is not in Apache Kafka).

## Decision

Offer **KIP-405 tiered storage** as an option chosen when a cluster is created (`spec.tieredStorage: true`), with **Azure Blob** as the remote store through Aiven's `tiered-storage-for-apache-kafka` v1.2.1 (Apache-2.0; its CI covers Kafka 3.8 to 4.4), installed in the platform's Kafka image next to the authorizer plugin. Strimzi 1.3.0 already has the `tieredStorage` section; the engine fills it. Tenants decide per topic (`remote.storage.enable`, `local.retention.ms|bytes`, which the topic policy now allows).

- One blob **container per cluster**, one key prefix, so a cluster's segments are in a namespace of their own. The cell creates the container (in the spike: the test script).
- The brokers' namespace is default-deny; a dedicated egress policy `allow-blob-egress` opens the store's address and port and nothing else.
- Not changeable after creation (a topic that has been tiered cannot simply go back).

## Consequences

- Replacement, scale-out and node loss copy only the local window: measured on kind, a replaced broker held 9 MiB of the tiered topic against 185 MiB of the same data untiered.
- Disks can be sized for the local window plus headroom, not for retention; retention in Blob is cheaper than on disks.
- Brokers still need disks, leaders still move, compacted topics cannot be tiered, old reads are slower (16 s against 5 s for 190 MB on kind) and cost Blob requests.
- New things to run: a container lifecycle (creation, deletion with the cluster; nothing deletes the blobs yet), credentials (the spike uses the emulator's public key; Azure needs a workload identity per cluster, scoped to its container), a remote-bytes meter, and an alert on upload failures.
- Memory: the plugin runs inside the broker (chunk cache, upload block); the sizes are cell settings.

## Alternatives

- **Do nothing:** keep the full data on disks; rebalance cost stays proportional to retention.
- **Diskless topics (KIP-1150):** not in stock Kafka; out of scope by the no-fork rule.
- **Another remote storage plugin (S3, GCS):** the same mechanism; the plugin supports them, only Azure was built.
