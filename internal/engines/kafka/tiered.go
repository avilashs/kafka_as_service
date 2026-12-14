package kafka

import (
	"strconv"

	"github.com/avilashs/kafka_as_service/internal/platform/engine"
)

// Tiered storage (KIP-405), spike: old log segments of topics that ask for it live in a blob store, the brokers keep
// only a short local window. The remote storage manager is Aiven's tiered-storage-for-apache-kafka (Apache-2.0),
// installed in the platform image under /opt/kafka/tiered-storage (deploy/images/kafka/Dockerfile). Strimzi writes
// the broker configuration of the feature (remote.log.storage.system.enable, the metadata manager on the replication
// listener, the rsm.config. prefix); this file supplies the plugin and its settings.
const (
	rsmClass     = "io.aiven.kafka.tieredstorage.RemoteStorageManager"
	rsmClassPath = "/opt/kafka/tiered-storage/core/*:/opt/kafka/tiered-storage/azure/*"
	azureBackend = "io.aiven.kafka.tieredstorage.storage.azure.AzureBlobStorage"
	chunkCache   = "io.aiven.kafka.tieredstorage.fetch.cache.MemoryChunkCache"
)

// tieredStorageBlock is the Strimzi `tieredStorage` section of a cluster. Every cluster has its own container
// (named after the cluster) and its own key prefix, so a cluster's segments are not in anyone else's namespace; the
// container has to exist before the first segment is uploaded (the cell creates it, see docs/milestones/spike-tiered-storage.md).
func tieredStorageBlock(clusterID string, ts *engine.TieredStorageEnv) map[string]any {
	orDefault := func(v, d int) string {
		if v <= 0 {
			v = d
		}
		return strconv.Itoa(v)
	}
	cfg := map[string]any{
		"chunk.size":                      orDefault(ts.ChunkSizeBytes, 4<<20),
		"storage.azure.upload.block.size": orDefault(ts.UploadBlockSizeBytes, 8<<20),
		"key.prefix":                      clusterID + "/",
		"storage.backend.class":           azureBackend,
		"storage.azure.container.name":    clusterID,
		"storage.azure.account.name":      ts.AccountName,
		"fetch.chunk.cache.class":         chunkCache,
		"fetch.chunk.cache.size":          orDefault(ts.CacheSizeBytes, 64<<20),
		"fetch.chunk.cache.retention.ms":  "600000",
	}
	if ts.AccountKey != "" {
		cfg["storage.azure.account.key"] = ts.AccountKey
	}
	if ts.EndpointURL != "" {
		cfg["storage.azure.endpoint.url"] = ts.EndpointURL
	}
	return map[string]any{
		"type": "custom",
		"remoteStorageManager": map[string]any{
			"className": rsmClass,
			"classPath": rsmClassPath,
			"config":    cfg,
		},
	}
}

// tieredConfig adds the broker settings the remote log manager needs on top of the platform and customer config.
func tieredConfig(cfg map[string]any, s Spec, env engine.CellEnv) map[string]any {
	if !s.TieredStorage || env.TieredStorage == nil {
		return cfg
	}
	if v := env.TieredStorage.RemoteTaskIntervalMs; v > 0 {
		cfg["remote.log.manager.task.interval.ms"] = int64(v)
	}
	if v := env.TieredStorage.RetentionCheckIntervalMs; v > 0 {
		cfg["log.retention.check.interval.ms"] = int64(v)
	}
	if v := env.TieredStorage.RemoteThreads; v > 0 {
		cfg["remote.log.manager.copier.thread.pool.size"] = int64(v)
		cfg["remote.log.manager.expiration.thread.pool.size"] = int64(v)
	}
	return cfg
}

// netpolBlobEgress lets the brokers reach the blob store, and only it: every tenant namespace is default-deny in
// both directions.
func netpolBlobEgress(ns string, common map[string]any, ts *engine.TieredStorageEnv) map[string]any {
	port := ts.EgressPort
	if port == 0 {
		port = 443
	}
	to := []any{}
	if ts.EgressNamespace != "" {
		to = append(to, map[string]any{"namespaceSelector": map[string]any{
			"matchLabels": map[string]any{"kubernetes.io/metadata.name": ts.EgressNamespace}}})
	}
	for _, c := range ts.EgressCIDRs {
		to = append(to, map[string]any{"ipBlock": map[string]any{"cidr": c}})
	}
	spec := map[string]any{
		"podSelector": map[string]any{"matchLabels": map[string]any{LabelRole: RoleBroker}},
		"policyTypes": []any{"Egress"},
	}
	if len(to) > 0 {
		spec["egress"] = []any{map[string]any{"to": to, "ports": []any{map[string]any{"protocol": "TCP", "port": int64(port)}}}}
	}
	return netpol("allow-blob-egress", ns, common, spec)
}
