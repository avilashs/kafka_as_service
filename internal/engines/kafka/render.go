package kafka

import (
	"encoding/json"
	"fmt"
	"strconv"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kjson "k8s.io/apimachinery/pkg/util/json"

	"github.com/avilashs/kafka_as_service/internal/platform/engine"
	"github.com/avilashs/kafka_as_service/internal/platform/labels"
)

// Label keys; the engine-neutral ones live in the labels package.
const (
	LabelPrefix    = labels.Prefix
	LabelCluster   = labels.Cluster
	LabelTenant    = labels.Tenant
	LabelTier      = labels.Tier
	LabelRole      = labels.Role
	LabelPool      = labels.NodePool
	LabelInventory = labels.Inventory
	LabelShard     = labels.Shard
	LabelDedOwner  = labels.DedicatedOwner
	TaintDedicated = labels.TaintDedicated
	TaintControl   = labels.TaintControl
	RoleBroker     = "kafka-broker"
	RoleController = "kafka-controller"
	ExternalPort   = 9094
	// MTLSPort is the external listener for certificate-authenticated clients (own hosts, own port: Q-4).
	MTLSPort = 9095
	// MetricsPort is where the Strimzi metrics reporter serves Prometheus text on every Kafka pod.
	MetricsPort     = 9404
	InternalTLSPort = 9093

	// AuthorizerClass is the platform authorizer in the derived Kafka image (plugins/kafka).
	AuthorizerClass = "dev.streamcell.kafka.PlatformAuthorizer"
)

// Render implements engine.Engine.
func (e *Engine) Render(rs engine.ResourceSpec, a engine.Assignment, env engine.CellEnv) (*engine.Bundle, error) {
	s, err := ParseSpec(rs)
	if err != nil {
		return nil, err
	}
	bt, ok := LookupBrokerType(s.BrokerType)
	if !ok {
		return nil, engine.Invalid("unknown brokerType %q", s.BrokerType)
	}
	if env.Domain == "" || env.CellID == "" {
		return nil, fmt.Errorf("cell env incomplete: domain and cellId are required")
	}
	if s.TieredStorage && (env.TieredStorage == nil || env.TieredStorage.Backend != "azure-blob") {
		return nil, engine.Invalid("this cell has no tiered storage")
	}
	ct := controllerFor(bt)
	ccRes, eoRes := cruiseControlResources(bt), entityOperatorResources(bt)
	ns := rs.ID
	common := map[string]any{
		LabelCluster:   rs.ID,
		LabelTenant:    rs.Tenant,
		LabelTier:      string(rs.Tier),
		LabelInventory: rs.ID,
	}
	host := func(prefix string) string {
		return fmt.Sprintf("%s.%s.%s.%s", prefix, rs.ID, env.CellID, env.Domain)
	}

	objs := []map[string]any{
		namespace(ns, common),
		netpolDefaultDeny(ns, common),
		netpolSameNamespace(ns, common),
		netpolDNS(ns, common),
		netpolGatewayIngress(ns, common, env),
	}
	if len(env.APIServerCIDRs) > 0 {
		objs = append(objs, netpolAPIServer(ns, common, env.APIServerCIDRs))
	}
	objs = append(objs, netpolMetricsIngress(ns, common, env), netpolOperatorIngress(ns, common, env))
	if s.TieredStorage {
		objs = append(objs, netpolBlobEgress(ns, common, env.TieredStorage))
	}

	kafka := map[string]any{
		"apiVersion": "kafka.strimzi.io/v1",
		"kind":       "Kafka",
		"metadata": map[string]any{
			"name":      rs.ID,
			"namespace": ns,
			"labels":    merge(common, map[string]any{LabelShard: strconv.Itoa(a.OperatorShard)}),
		},
		"spec": map[string]any{
			"kafka": map[string]any{
				"version": s.KafkaVersion,
				"listeners": []any{
					map[string]any{
						"name": "tls", "port": InternalTLSPort, "type": "internal", "tls": true,
						"authentication": map[string]any{"type": "tls"},
						// Only pods of this cluster's namespace (entity operator, Cruise Control). Without
						// peers Strimzi would add a NetworkPolicy that opens the port to every pod.
						"networkPolicyPeers": []any{map[string]any{"podSelector": map[string]any{}}},
					},
					map[string]any{
						"name": "mtls", "port": MTLSPort, "type": "tlsroute", "tls": true,
						"authentication":     map[string]any{"type": "tls"},
						"networkPolicyPeers": gatewayPeers(env),
						"configuration": map[string]any{
							"bootstrap":    map[string]any{"host": host("mtls-bootstrap")},
							"hostTemplate": host("m{nodeId}"),
							"parentRefs": []any{map[string]any{
								"group": "gateway.networking.k8s.io", "kind": "Gateway",
								"name": env.GatewayName, "namespace": env.GatewayNS,
							}},
						},
					},
					map[string]any{
						"name": "external", "port": ExternalPort, "type": "tlsroute", "tls": true,
						"authentication": map[string]any{"type": "scram-sha-512"},
						// Only the gateway's proxy pods. Strimzi would otherwise open the port to everyone.
						"networkPolicyPeers": gatewayPeers(env),
						"configuration": map[string]any{
							"bootstrap":    map[string]any{"host": host("bootstrap")},
							"hostTemplate": host("b{nodeId}"),
							"parentRefs": []any{map[string]any{
								"group": "gateway.networking.k8s.io", "kind": "Gateway",
								"name": env.GatewayName, "namespace": env.GatewayNS,
							}},
						},
					},
				},
				// StandardAuthorizer plus the platform's hard rules (plugins/kafka). supportsAdminApi lets the
				// User Operator manage ACLs through the Admin API, as it does with the simple authorizer.
				"authorization": map[string]any{
					"type":             "custom",
					"authorizerClass":  AuthorizerClass,
					"supportsAdminApi": true,
					"superUsers":       []any{"CN=" + rs.ID + "-entity-user-operator", "CN=" + rs.ID + "-cruise-control", PlatformCanaryUser},
				},
				"rack": map[string]any{"topologyKey": "topology.kubernetes.io/zone"},
				// Broker and controller metrics for the cell's Prometheus, the health probes and the data meters.
				// (Patterns with an alternation matched nothing on the kind cell, the plain prefix pattern works.)
				// An allow list keeps the series count (and what a scraper could learn) small.
				"metricsConfig": map[string]any{"type": "strimziMetricsReporter", "values": map[string]any{"allowList": []any{
					"kafka_server_brokertopicmetrics_.*",
					"kafka_server_replicamanager_.*", "kafka_controller_kafkacontroller_.*", "kafka_server_kafkaserver_brokerstate",
					"kafka_cluster_partition_underminisr", "kafka_log_log_size",
				}}},
				"config": tieredConfig(effectiveConfig(s.Config), s, env),
				"template": map[string]any{
					"podDisruptionBudget": map[string]any{"maxUnavailable": 0},
				},
			},
			"entityOperator": map[string]any{
				"userOperator": map[string]any{
					"resources": res(eoRes.CPURequestMilli, eoRes.CPULimitMilli, eoRes.MemoryMiB),
				},
				"template": map[string]any{
					"pod":                   withPodSecurity(controlPoolPod(rs.ID, "entity-operator", common)),
					"userOperatorContainer": map[string]any{"securityContext": containerSecurityContext()},
				},
			},
			"cruiseControl": map[string]any{
				"resources": res(ccRes.CPURequestMilli, ccRes.CPULimitMilli, ccRes.MemoryMiB),
				"autoRebalance": []any{
					map[string]any{"mode": "add-brokers"},
					map[string]any{"mode": "remove-brokers"},
				},
				"template": map[string]any{
					"pod":                    withPodSecurity(controlPoolPod(rs.ID, "cruise-control", common)),
					"cruiseControlContainer": map[string]any{"securityContext": containerSecurityContext()},
				},
			},
		},
	}
	// The plugins (authorizer, topic policies) live in a derived image. A cell without an image for the
	// version would start brokers that cannot load the authorizer class, so refuse to render instead.
	img := env.EngineImages[s.KafkaVersion]
	if img == "" {
		return nil, fmt.Errorf("cell %s has no platform Kafka image for version %s", env.CellID, s.KafkaVersion)
	}
	kafka["spec"].(map[string]any)["kafka"].(map[string]any)["image"] = img

	controllers := nodePool(rs.ID, "controllers", common, []any{"controller"}, 3,
		res(ct.CPURequestMilli, ct.CPULimitMilli, ct.MemoryMiB), ct.HeapMiB,
		pvc(ct.StorageGiB, env.StorageClass),
		controllerPod(rs.ID, common))

	brokerPod := sharedBrokerPod(rs.ID, common)
	if rs.Tier == engine.TierDedicated {
		brokerPod = dedicatedBrokerPod(rs.ID, common)
	}
	brokerStorage := pvc(s.Storage.SizeGiB, env.StorageClass)
	if bt.LocalNVMe {
		brokerStorage = pvc(s.Storage.SizeGiB, env.LocalStorageClass)
	}
	brokers := nodePool(rs.ID, "brokers", common, []any{"broker"}, s.BrokerCount,
		res(bt.CPURequestMilli, bt.CPULimitMilli, bt.MemoryMiB), bt.HeapMiB, brokerStorage, brokerPod)
	// The broker type on the pods themselves, so metering bills each pod at the size it is running at,
	// also in the middle of a rolling resize.
	brokerPodMeta := brokers["spec"].(map[string]any)["template"].(map[string]any)["pod"].(map[string]any)["metadata"].(map[string]any)
	brokerPodMeta["labels"].(map[string]any)[labels.Prefix+"broker-type"] = bt.Name
	if bt.EgressMbit > 0 {
		meta := brokers["spec"].(map[string]any)["template"].(map[string]any)["pod"].(map[string]any)["metadata"].(map[string]any)
		meta["annotations"] = map[string]any{"kubernetes.io/egress-bandwidth": fmt.Sprintf("%dM", bt.EgressMbit)}
	}

	if s.TieredStorage {
		kafka["spec"].(map[string]any)["kafka"].(map[string]any)["tieredStorage"] = tieredStorageBlock(rs.ID, env.TieredStorage)
	}
	objs = append(objs, kafka, controllers, brokers)
	userObjs, userSecrets, userCerts := renderUsers(rs.ID, env.CellID, s, common)
	platformUser, platformSecret := renderPlatformUsers(rs.ID, env.CellID, common)
	userObjs = append(userObjs, platformUser)
	userSecrets = append(userSecrets, platformSecret)
	objs = append(objs, userObjs...)

	b := &engine.Bundle{}
	for _, o := range objs {
		u, err := toUnstructured(o)
		if err != nil {
			return nil, err
		}
		b.Objects = append(b.Objects, u)
	}
	b.DeleteGraceSeconds = 20
	b.Probes = []engine.ProbeSource{
		{Name: "underMinIsrPartitions", Namespace: rs.ID, Selector: "strimzi.io/kind=Kafka,strimzi.io/broker-role=true", Port: MetricsPort, Path: "/metrics",
			Metric: "kafka_server_replicamanager_underminisrpartitioncount", Agg: "sum"},
	}
	b.Meters = []engine.MeterSource{
		{Meter: "data_in_bytes", Kind: "counter", Unit: "bytes", Source: "metrics", Namespace: rs.ID, Selector: "strimzi.io/kind=Kafka,strimzi.io/broker-role=true",
			Port: MetricsPort, Path: "/metrics", Metric: "kafka_server_brokertopicmetrics_bytesinpersec_total", ExcludeTopics: []string{"__platform_canary"}},
		{Meter: "data_out_bytes", Kind: "counter", Unit: "bytes", Source: "metrics", Namespace: rs.ID, Selector: "strimzi.io/kind=Kafka,strimzi.io/broker-role=true",
			Port: MetricsPort, Path: "/metrics", Metric: "kafka_server_brokertopicmetrics_bytesoutpersec_total", ExcludeTopics: []string{"__platform_canary"}},
		{Meter: "broker_hours", Kind: "gauge", Unit: "broker-seconds", Source: "pods", Namespace: rs.ID,
			Selector: "strimzi.io/kind=Kafka,strimzi.io/broker-role=true", GroupByLabel: labels.Prefix + "broker-type", LabelName: "size"},
		{Meter: "storage_gb_hours", Kind: "gauge", Unit: "GiB-seconds", Source: "pvc-gib", Namespace: rs.ID,
			NamePrefix: "data-" + rs.ID + "-brokers-"},
	}
	b.Secrets = userSecrets
	b.CertRequests = userCerts
	// The cluster CA certificate is public; tenants need it to trust the brokers.
	b.Outputs = []engine.Output{{Name: "cluster-ca.crt", APIVersion: "v1", Kind: "Secret", Namespace: rs.ID,
		ObjectName: rs.ID + "-cluster-ca-cert", Key: "ca.crt"}}
	if rs.Tier == engine.TierDedicated {
		zones := a.GroupZones["brokers"]
		if len(zones) == 0 {
			return nil, fmt.Errorf("dedicated placement has no broker zones in the assignment")
		}
		b.NodePools = []engine.NodePoolSpec{{
			ID: "ded-" + rs.ID, Owner: rs.ID, InstanceType: bt.InstanceType,
			NodesPerZone: engine.SpreadReplicas(s.BrokerCount, zones), Surge: env.DedicatedSurge,
			Labels: map[string]string{labels.NodePool: labels.PoolDedicated, labels.DedicatedOwner: rs.ID},
			Taints: []engine.Taint{{Key: labels.TaintDedicated, Value: rs.ID, Effect: "NoSchedule"}},
		}}
	}
	if s.Storage.AutoExpand {
		max := s.Storage.MaxSizeGiB
		if max == 0 {
			max = bt.MaxStorageGiB
		}
		b.Bounds = map[string]int64{"storage.brokers.maxGiB": max}
	}
	return b, nil
}

func toUnstructured(m map[string]any) (*unstructured.Unstructured, error) {
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := kjson.Unmarshal(raw, &out); err != nil { // yields int64 for integers
		return nil, err
	}
	return &unstructured.Unstructured{Object: out}, nil
}

func merge(ms ...map[string]any) map[string]any {
	out := map[string]any{}
	for _, m := range ms {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

func res(reqMilli, limMilli, memMiB int64) map[string]any {
	return map[string]any{
		"requests": map[string]any{"cpu": fmt.Sprintf("%dm", reqMilli), "memory": fmt.Sprintf("%dMi", memMiB)},
		"limits":   map[string]any{"cpu": fmt.Sprintf("%dm", limMilli), "memory": fmt.Sprintf("%dMi", memMiB)},
	}
}

func pvc(sizeGiB int64, class string) map[string]any {
	p := map[string]any{"type": "persistent-claim", "size": fmt.Sprintf("%dGi", sizeGiB), "deleteClaim": false}
	if class != "" {
		p["class"] = class
	}
	return p
}

func nodePool(cluster, name string, common map[string]any, roles []any, replicas int, resources map[string]any, heapMiB int64, storage, pod map[string]any) map[string]any {
	heap := fmt.Sprintf("%dm", heapMiB)
	return map[string]any{
		"apiVersion": "kafka.strimzi.io/v1",
		"kind":       "KafkaNodePool",
		"metadata": map[string]any{
			"name":      name,
			"namespace": cluster,
			"labels":    merge(common, map[string]any{"strimzi.io/cluster": cluster}),
		},
		"spec": map[string]any{
			"replicas":   replicas,
			"roles":      roles,
			"resources":  resources,
			"jvmOptions": map[string]any{"-Xms": heap, "-Xmx": heap},
			"storage":    storage,
			"template": map[string]any{
				"pod":            withPodSecurity(pod),
				"kafkaContainer": map[string]any{"securityContext": containerSecurityContext()},
				"initContainer":  map[string]any{"securityContext": containerSecurityContext()},
			},
		},
	}
}

// podSecurityContext is the pod-level part of the Restricted Pod Security profile. Strimzi sets no
// security context on operand pods (seen in CI, spike S-4), so the platform must. Setting a pod
// security context replaces Strimzi's default one, so fsGroup 0 (its default) is kept: the Kafka
// image's user (1001) is in group 0 and needs it to write to freshly formatted volumes.
func podSecurityContext() map[string]any {
	return map[string]any{
		"runAsNonRoot":   true,
		"fsGroup":        0,
		"seccompProfile": map[string]any{"type": "RuntimeDefault"},
	}
}

// containerSecurityContext is the container-level part. readOnlyRootFilesystem is not set yet:
// it needs a verified list of writable paths for Strimzi's images (see docs/milestones/m3.md).
func containerSecurityContext() map[string]any {
	return map[string]any{
		"allowPrivilegeEscalation": false,
		"capabilities":             map[string]any{"drop": []any{"ALL"}},
	}
}

func withPodSecurity(pod map[string]any) map[string]any {
	pod["securityContext"] = podSecurityContext()
	return pod
}

func zoneSpread(selector map[string]any) []any {
	return []any{map[string]any{
		"maxSkew": 1, "topologyKey": "topology.kubernetes.io/zone", "whenUnsatisfiable": "DoNotSchedule",
		"labelSelector": map[string]any{"matchLabels": selector},
	}}
}

func hostnameAntiAffinity(selector map[string]any, allNamespaces bool) map[string]any {
	term := map[string]any{
		"topologyKey":   "kubernetes.io/hostname",
		"labelSelector": map[string]any{"matchLabels": selector},
	}
	if allNamespaces {
		term["namespaceSelector"] = map[string]any{}
	}
	return map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": []any{term}}
}

func requirePool(pool string) map[string]any {
	return requireLabel(labels.NodePool, pool)
}

func requireLabel(key, value string) map[string]any {
	return map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{
		"nodeSelectorTerms": []any{map[string]any{"matchExpressions": []any{
			map[string]any{"key": key, "operator": "In", "values": []any{value}},
		}}},
	}}
}

func controlToleration() []any {
	return []any{map[string]any{"key": TaintControl, "operator": "Exists", "effect": "NoSchedule"}}
}

func controllerPod(cluster string, common map[string]any) map[string]any {
	sel := map[string]any{LabelCluster: cluster, LabelRole: RoleController}
	return map[string]any{
		"metadata": map[string]any{"labels": merge(common, map[string]any{
			LabelRole: RoleController, labels.RequiredPool: labels.PoolControl, labels.Exclusive: labels.ExclusivePerResource})},
		"terminationGracePeriodSeconds": 120,
		"affinity": map[string]any{
			"nodeAffinity":    requirePool("control"),
			"podAntiAffinity": hostnameAntiAffinity(sel, true),
		},
		"tolerations":               controlToleration(),
		"topologySpreadConstraints": zoneSpread(sel),
	}
}

func controlPoolPod(cluster, component string, common map[string]any) map[string]any {
	return map[string]any{
		"metadata": map[string]any{"labels": merge(common, map[string]any{
			LabelRole: component, labels.RequiredPool: labels.PoolControl})},
		"affinity":    map[string]any{"nodeAffinity": requirePool("control")},
		"tolerations": controlToleration(),
	}
}

// sharedBrokerPod: many tenants per node, never two brokers of this cluster on one node.
func sharedBrokerPod(cluster string, common map[string]any) map[string]any {
	sel := map[string]any{LabelCluster: cluster, LabelRole: RoleBroker}
	return map[string]any{
		"metadata": map[string]any{"labels": merge(common, map[string]any{
			LabelRole: RoleBroker, labels.RequiredPool: labels.PoolShared, labels.Exclusive: labels.ExclusivePerResource})},
		"terminationGracePeriodSeconds": 300,
		"affinity": map[string]any{
			"nodeAffinity":    requirePool("shared"),
			"podAntiAffinity": hostnameAntiAffinity(sel, true),
		},
		"topologySpreadConstraints": zoneSpread(sel),
	}
}

// dedicatedBrokerPod: own node pool, own taint, and no other Kafka broker of any tenant on the node.
func dedicatedBrokerPod(cluster string, common map[string]any) map[string]any {
	return map[string]any{
		"metadata": map[string]any{"labels": merge(common, map[string]any{
			LabelRole: RoleBroker, labels.RequiredPool: labels.PoolDedicated, labels.Exclusive: labels.ExclusiveWholeNode})},
		"terminationGracePeriodSeconds": 300,
		"affinity": map[string]any{
			"nodeAffinity":    requireLabel(LabelDedOwner, cluster),
			"podAntiAffinity": hostnameAntiAffinity(map[string]any{LabelRole: RoleBroker}, true),
		},
		"tolerations":               []any{map[string]any{"key": TaintDedicated, "operator": "Equal", "value": cluster, "effect": "NoSchedule"}},
		"topologySpreadConstraints": zoneSpread(map[string]any{LabelCluster: cluster, LabelRole: RoleBroker}),
	}
}

func meta(kind, apiVersion, name, ns string, labels map[string]any) map[string]any {
	m := map[string]any{"name": name, "labels": labels}
	if ns != "" {
		m["namespace"] = ns
	}
	return map[string]any{"apiVersion": apiVersion, "kind": kind, "metadata": m}
}

func namespace(ns string, common map[string]any) map[string]any {
	o := meta("Namespace", "v1", ns, "", merge(common, map[string]any{
		// Enforce baseline now; restricted is warned/audited until spike S-4 confirms Strimzi pods comply.
		"pod-security.kubernetes.io/enforce": "baseline",
		"pod-security.kubernetes.io/warn":    "restricted",
		"pod-security.kubernetes.io/audit":   "restricted",
	}))
	return o
}

func netpol(name, ns string, common map[string]any, spec map[string]any) map[string]any {
	o := meta("NetworkPolicy", "networking.k8s.io/v1", name, ns, common)
	o["spec"] = spec
	return o
}

func netpolDefaultDeny(ns string, common map[string]any) map[string]any {
	return netpol("default-deny", ns, common, map[string]any{
		"podSelector": map[string]any{}, "policyTypes": []any{"Ingress", "Egress"},
	})
}

func netpolSameNamespace(ns string, common map[string]any) map[string]any {
	peer := []any{map[string]any{"podSelector": map[string]any{}}}
	return netpol("allow-same-namespace", ns, common, map[string]any{
		"podSelector": map[string]any{}, "policyTypes": []any{"Ingress", "Egress"},
		"ingress": []any{map[string]any{"from": peer}},
		"egress":  []any{map[string]any{"to": peer}},
	})
}

func netpolDNS(ns string, common map[string]any) map[string]any {
	return netpol("allow-dns-egress", ns, common, map[string]any{
		"podSelector": map[string]any{}, "policyTypes": []any{"Egress"},
		"egress": []any{map[string]any{
			"to": []any{map[string]any{
				"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": "kube-system"}},
				"podSelector":       map[string]any{"matchLabels": map[string]any{"k8s-app": "kube-dns"}},
			}},
			"ports": []any{
				map[string]any{"protocol": "UDP", "port": 53},
				map[string]any{"protocol": "TCP", "port": 53},
			},
		}},
	})
}

func netpolGatewayIngress(ns string, common map[string]any, env engine.CellEnv) map[string]any {
	return netpol("allow-gateway-ingress", ns, common, map[string]any{
		"podSelector": map[string]any{"matchLabels": map[string]any{LabelRole: RoleBroker}},
		"policyTypes": []any{"Ingress"},
		"ingress": []any{map[string]any{
			"from": gatewayPeers(env),
			"ports": []any{
				map[string]any{"protocol": "TCP", "port": ExternalPort},
				map[string]any{"protocol": "TCP", "port": MTLSPort},
			},
		}},
	})
}

// gatewayPeers selects the gateway's data-plane pods: the only clients allowed to reach the external
// listener from outside the namespace. Envoy Gateway labels its proxy pods with the owning Gateway.
func gatewayPeers(env engine.CellEnv) []any {
	ns := env.GatewayDataPlaneNS
	if ns == "" {
		ns = env.GatewayNS
	}
	return []any{map[string]any{
		"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": ns}},
		"podSelector": map[string]any{"matchLabels": map[string]any{
			"gateway.envoyproxy.io/owning-gateway-name":      env.GatewayName,
			"gateway.envoyproxy.io/owning-gateway-namespace": env.GatewayNS,
		}},
	}}
}

// netpolMetricsIngress lets the cell's Prometheus (and the API server, which carries the agent's pod-proxy
// scrapes) reach the metrics port, and nothing else.
func netpolMetricsIngress(ns string, common map[string]any, env engine.CellEnv) map[string]any {
	from := []any{}
	if env.MonitoringNS != "" {
		from = append(from, map[string]any{"namespaceSelector": map[string]any{
			"matchLabels": map[string]any{"kubernetes.io/metadata.name": env.MonitoringNS}}})
	}
	for _, c := range env.APIServerCIDRs {
		from = append(from, map[string]any{"ipBlock": map[string]any{"cidr": c}})
	}
	spec := map[string]any{"podSelector": map[string]any{}, "policyTypes": []any{"Ingress"}}
	if len(from) > 0 {
		spec["ingress"] = []any{map[string]any{"from": from, "ports": []any{map[string]any{"protocol": "TCP", "port": MetricsPort}}}}
	}
	return netpol("allow-metrics-ingress", ns, common, spec)
}

// netpolOperatorIngress lets the Strimzi operator reach the pods it manages (rolling restarts, Admin API checks).
// The operator runs with STRIMZI_NETWORK_POLICY_GENERATION=false: its own policies open the metrics port to
// every pod in the cell, which the M5 kind run caught.
func netpolOperatorIngress(ns string, common map[string]any, env engine.CellEnv) map[string]any {
	opns := env.OperatorNS
	if opns == "" {
		opns = "streamcell-operators"
	}
	return netpol("allow-operator-ingress", ns, common, map[string]any{
		"podSelector": map[string]any{},
		"policyTypes": []any{"Ingress"},
		"ingress": []any{map[string]any{"from": []any{map[string]any{
			"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": opns}},
			"podSelector":       map[string]any{"matchLabels": map[string]any{"strimzi.io/kind": "cluster-operator"}},
		}}}},
	})
}

func netpolAPIServer(ns string, common map[string]any, cidrs []string) map[string]any {
	to := []any{}
	for _, c := range cidrs {
		to = append(to, map[string]any{"ipBlock": map[string]any{"cidr": c}})
	}
	return netpol("allow-apiserver-egress", ns, common, map[string]any{
		"podSelector": map[string]any{}, "policyTypes": []any{"Egress"},
		"egress": []any{map[string]any{"to": to, "ports": []any{
			map[string]any{"protocol": "TCP", "port": 443},
			map[string]any{"protocol": "TCP", "port": 6443},
		}}},
	})
}
