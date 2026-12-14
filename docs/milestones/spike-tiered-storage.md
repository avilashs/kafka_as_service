# Spike: tiered storage (KIP-405) on Azure Blob, tested on kind with Azurite

**Status:** the spike works on kind. A cluster created with `tieredStorage: true` keeps only a short local window of a tiered topic on its disks and the rest in a blob store (Azure Blob API, emulated by Azurite); the whole topic reads back from offset 0 with no loss; and a replaced broker copies a fraction of the data. **Not run against real Azure Blob** (see [what is not done](#what-is-not-done-or-not-proven)). Decision record: [ADR-0020](../adr/0020-tiered-storage-azure-blob.md).

The question was whether Kafka's disks can be replaced by Azure Blob to avoid the rebalance storm. The answer: **not replaced, but most of the data can leave them**. Stock Kafka still writes and replicates the active log through local disks; with KIP-405 the older segments live once in Blob and every broker keeps only a local window, so replacing or adding a broker copies the window, not the retention.

## What was built

| Piece | Where |
|---|---|
| Remote storage manager in the Kafka image | `deploy/images/kafka/Dockerfile`: Aiven `tiered-storage-for-apache-kafka` v1.2.1 (Apache-2.0; core and Azure archives checked against recorded SHA-256 digests), under `/opt/kafka/tiered-storage`. Its CI covers Kafka 3.8 to 4.4. |
| Cluster option | `spec.tieredStorage` (create-only; `api/openapi.yaml`, `internal/engines/kafka`): renders Strimzi's `tieredStorage` section with a container and key prefix **per cluster**, the broker settings of the remote log manager, and a NetworkPolicy `allow-blob-egress` (the brokers' namespace is default-deny: only the store's address and port). Refused by a cell without remote storage. |
| Cell setting | `engine.CellEnv.TieredStorage` (`deploy/kind/cell.json`): endpoint, account, intervals, and the plugin's memory settings (chunk, cache, upload block, threads: the brokers of kind are small). |
| Topic settings | `remote.storage.enable`, `local.retention.ms`, `local.retention.bytes` allowed by the topic policy (Java, unit-tested). |
| Blob store on kind | `deploy/kind/azurite.yaml` (Azurite 3.33.0, MIT, public development account), `hack/azurite/blob.py` (standard-library SharedKey client to create a container and count what is in it). |
| Scenario | `deploy/kind/tiered.sh`, `deploy/kind/smoke.sh tiered`. |

## Results

### 1. Locally, before kind

A single-node Kafka 4.1.0 (KRaft) with the plugin and a local Azurite, using the same plugin settings the engine renders: a topic with `remote.storage.enable=true` and the same data in an untiered topic (40 000 records of 1 KiB, 1 MiB segments, 2 MiB local retention). Local size of the tiered partition 2.9 MB against 41.5 MB for the plain one; 117 objects, 40.7 MB in Azurite; all 40 000 records read back from offset 0 in 3.6 s; earliest offset 0, earliest local offset 37 185.

### 2. On the kind cell (CI job `kind-real-strimzi`, scenario `tiered`, run 49290084115, commit `6e4d3cc` and the fixes below; all checks pass)

One shared cluster (`dev.small`, 3 brokers, Kafka 4.3.1, 5 GiB volumes), Azure Blob backend, two topics with 3 partitions, RF 3, `min.insync.replicas=2`, 4 MiB segments: **`tiered`** (`remote.storage.enable=true`, `local.retention.bytes` 8 MiB, unlimited retention) and **`plain`**. The same load goes into both for 90 s (about 44 900 acknowledged records each, 2 KiB payloads, about 185 MiB per topic and replica).

| Measurement | Plain topic | Tiered topic |
|---|---|---|
| On one broker's disk after the segments moved (60 s) | 185 592 KiB | **37 888 KiB** (and still falling: 9 to 21 MiB in other runs) |
| In the blob store | – | **132 objects, 180 271 KiB** (the rest of the topic) |
| Earliest offset / earliest local offset | – | 0 / 19 882 (partition 0), 19 871 (partition 1) |
| Read back from offset 0 by the verifier (acknowledged records lost, duplicated, corrupt, reordered) | 0 / 0 / 0 / 0, 8 s | **0 / 0 / 0 / 0, 10 s** (older data comes from the blob store) |
| **Broker replaced** (pod and volume deleted with Strimzi's `delete-pod-and-pvc` annotation): data on the new volume | 185 588 KiB | **21 468 KiB** (about a ninth) |
| Time until every replica of the topic was in sync again | 65 s | 61 s |
| Read back again after the replacement | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |

Other runs of the same scenario (the first with all checks reaching the end, run 49285915824): tiered 8 936 KiB against 185 360 KiB on the replaced broker (about 1/21); time to in-sync 108 s against 111 s; the tiered topic read back in 16 s against 5 s.

**What this does and does not say.** The *bytes* a replaced broker has to copy fall by an order of magnitude, as designed. The *time* did not fall at this size: in both runs the two topics caught up within a few seconds of each other, because 185 MiB over the kind network is quick and the time is dominated by the pod and the broker starting (34 to 58 s to a new pod). With production volumes (terabytes per broker) copy time would dominate and the difference would follow the byte ratio; this run does not prove that. Reads of old data are slower (1.2 to 3 times in these runs, on a fast local emulator).

### 3. What the real cell found on the way

| Finding | Fix |
|---|---|
| Every upload got HTTP 404 although the container existed (the brokers reached the emulator by its service name). **Azurite takes the first label of a host name for the account name** (product-style URLs) unless told not to. | `--disableProductStyleUrl` on Azurite. Real Azure Blob is not affected; a private endpoint with a custom domain might need the right host style too. |
| The first runs showed nothing in the store and no reason: the scenario now prints what the brokers log about the remote log when nothing arrives, and CI diagnostics include it. | |
| Offsets from `kafka-get-offsets` were parsed with the partition prefix. | script fix |
| Maven Central resolution failed twice in CI (not my code; a rerun passed). | – |

## What is not done or not proven

1. **Not run against real Azure Blob.** Azurite is an emulator: latency, throttling, request costs, SAS and identity behaviour and Azure's own HTTP behaviour are not tested. Authentication on Azure should be a workload identity per cluster scoped to its container; the spike uses the emulator's public key, written into the cell's settings.
2. **The blob container is created by the test script**, not by the platform. A real implementation needs the cell (agent) to create the container with the cluster and delete it with the cluster. **Deleting a cluster deletes nothing in the store**: the script prints how many objects remain; it is a leak and a data-retention question.
3. **Time to recover was not shown to improve** at this data size (above). The claim about large volumes is reasoning, not measurement.
4. **Under load**: the replacement ran with the producers stopped (clean byte counts); the earlier chaos scenario's loss checks were not repeated on tiered topics under faults.
5. **Cruise Control** scale-out/in with tiered topics, version upgrades, and configuration changes on a tiered cluster were not exercised.
6. **Encryption at rest and compression** of the plugin are off (the store's own encryption is the assumption); no per-tenant keys.
7. **Metering and alerts**: no meter for remote bytes (storage in Blob is a cost the platform would have to bill), no alert on upload failures, backlog of segments waiting to upload, or remote read errors; the plugin's metrics are not scraped.
8. **Compacted topics cannot be tiered** (Kafka's rule), and nothing stops a tenant from asking: Kafka refuses at topic creation. Disabling tiering on a topic later has restrictions the platform does not explain.
9. **Plugin memory**: sizes are set for kind's small brokers in the cell settings; production values were not tuned.
10. **The plugin is a third-party dependency inside every tiered broker** (Apache-2.0, recorded in `docs/dependencies.md`); its release cadence and Kafka compatibility are now part of our upgrade story.

## Reproduce

```bash
cd plugins/kafka && mvn test                  # the topic policy tests
go test ./internal/engines/...                # rendering of the tieredStorage section and the egress policy
make kind-up && deploy/kind/smoke.sh tiered   # the scenario above (docker, kind, kubectl, helm, jq, python3)
```
