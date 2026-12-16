# ADR-0021: No diskless mode for now

**Status:** Decided by the project owner (after the question "can a cluster be created as disk, hybrid or diskless?").

## Context

Diskless topics (KIP-1150) write to object storage without replicating between brokers' local disks. They are a proposal for Apache Kafka, not part of a released Kafka. The only open implementation found is Aiven's Inkless:

- a **fork of Apache Kafka** (active branches for Kafka 4.1 to 4.4), which the project rule "stock Apache Kafka, no fork" excludes;
- its core module `storage/inkless` is **AGPL-3.0** (the rest stays Apache-2.0), which the licence rule excludes from what the platform ships;
- it needs a **PostgreSQL batch coordinator** and, for diskless topics, does not support transactions, `cleanup.policy=compact` or `read_committed` consumers;
- its maintainers state it is not meant as a long-term fork and does not accept patches (the work is being contributed upstream);
- it has to be combined with Strimzi, which expects its own Kafka distribution and a Kafka version it supports.

## Decision

The platform offers **two storage modes**, per cluster at creation:

1. **disk**: every topic on the brokers' disks (default);
2. **hybrid**: `spec.tieredStorage: true`; a topic then chooses per topic between disk only and disk plus object storage (`remote.storage.enable`), see [ADR-0020](0020-tiered-storage-azure-blob.md).

No diskless mode is built. Revisit when KIP-1150 ships in a released Apache Kafka (or when the owner decides to accept an exception to the fork and licence rules). If a third mode is added later, `tieredStorage: boolean` in the API becomes an enumeration `storageMode: disk | hybrid | diskless`; nothing built now depends on the boolean beyond the engine spec field and the OpenAPI schema.
