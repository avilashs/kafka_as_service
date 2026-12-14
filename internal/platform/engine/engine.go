// Package engine defines the contract between the engine-neutral platform core and
// data-engine implementations (Kafka today, ClickHouse next). Nothing in this
// package, or anywhere under internal/platform, may import an engine package.
package engine

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/avilashs/kafka_as_service/internal/platform/secrets"
)

// Tier is the placement tier of a resource.
type Tier string

const (
	TierShared    Tier = "shared"
	TierDedicated Tier = "dedicated"
)

// PoolKind identifies a class of node pool in a cell.
type PoolKind string

const (
	PoolShared    PoolKind = "shared"
	PoolDedicated PoolKind = "dedicated"
	PoolControl   PoolKind = "control"
)

// ResourceSpec is the engine-neutral envelope around an engine-specific spec.
type ResourceSpec struct {
	ID     string          `json:"id"`
	Name   string          `json:"name"`
	Tenant string          `json:"tenant"`
	Engine string          `json:"engine"`
	Tier   Tier            `json:"tier"`
	Spec   json.RawMessage `json:"spec"` // opaque to the platform
}

// Resources is the per-pod demand used for capacity accounting.
type Resources struct {
	CPURequestMilli int64 `json:"cpuRequestMilli"`
	CPULimitMilli   int64 `json:"cpuLimitMilli"`
	MemoryMiB       int64 `json:"memoryMiB"`
	Volumes         int64 `json:"volumes"`    // attachment slots
	VolumeMBps      int64 `json:"volumeMBps"` // provisioned throughput, counted against node EBS bandwidth
	VolumeGiB       int64 `json:"volumeGiB"`
}

// Exclusivity describes how a pod group shares nodes.
type Exclusivity string

const (
	// ExclusivePerGroupPerNode: at most one pod of this group per node (others may share).
	ExclusivePerGroupPerNode Exclusivity = "per-group-per-node"
	// ExclusiveWholeNode: the node hosts no other pod of this kind from any tenant.
	ExclusiveWholeNode Exclusivity = "whole-node"
)

// PodGroup is a set of identical replicas with placement constraints.
type PodGroup struct {
	Name      string      `json:"name"`
	Replicas  int         `json:"replicas"`
	Pool      PoolKind    `json:"pool"`
	PerPod    Resources   `json:"perPod"`
	Zones     int         `json:"zones"` // spread evenly across this many zones (maxSkew 1)
	Exclusive Exclusivity `json:"exclusive"`
	// InstanceType selects the node shape for dedicated groups (one pod per node).
	InstanceType string `json:"instanceType,omitempty"`
}

// SpreadReplicas assigns replica i to zones[i%len(zones)] and returns the count per zone.
// The allocator and the engines both use it so that capacity accounting and node pools agree.
func SpreadReplicas(replicas int, zones []string) map[string]int {
	out := map[string]int{}
	for i := 0; i < replicas && len(zones) > 0; i++ {
		out[zones[i%len(zones)]]++
	}
	return out
}

// PlacementRequest is what an engine asks the capacity allocator for.
type PlacementRequest struct {
	Groups []PodGroup `json:"groups"`
}

// Assignment is the allocator's answer: where the resource lives.
type Assignment struct {
	CellID string `json:"cellId"`
	// Zones lists the zone names used, in order; replica i of a group goes to Zones[i % len].
	Zones []string `json:"zones"`
	// GroupZones lists, per pod group name, the zones that group was placed in.
	GroupZones map[string][]string `json:"groupZones,omitempty"`
	// OperatorShard is the operator shard label value chosen for this resource.
	OperatorShard int `json:"operatorShard"`
}

// CellEnv is the per-cell environment an engine renders against.
type CellEnv struct {
	CellID       string   `json:"cellId"`
	Domain       string   `json:"domain"`
	Zones        []string `json:"zones"`
	StorageClass string   `json:"storageClass"`
	// LocalStorageClass provisions local NVMe volumes (dedicated NVMe sizes only).
	LocalStorageClass string `json:"localStorageClass,omitempty"`
	// APIServerCIDRs are allowed as egress targets (Strimzi init container, operators).
	APIServerCIDRs []string `json:"apiServerCIDRs,omitempty"`
	GatewayName    string   `json:"gatewayName"`
	GatewayNS      string   `json:"gatewayNamespace"`
	// GatewayDataPlaneNS is where the gateway implementation runs the proxy pods that carry client
	// traffic (Envoy Gateway: its own namespace, not the Gateway object's). Defaults to GatewayNS.
	GatewayDataPlaneNS string `json:"gatewayDataPlaneNamespace,omitempty"`
	LabelPrefix        string `json:"labelPrefix"`
	// MonitoringNS is the namespace of the cell's Prometheus; it may scrape the metrics port of the pods.
	MonitoringNS string `json:"monitoringNamespace,omitempty"`
	// OperatorNS is where the engine's operator runs (Strimzi). Its generated NetworkPolicies are switched off
	// (they open the metrics port to every pod), so the engine's own policies let the operator in.
	OperatorNS     string            `json:"operatorNamespace,omitempty"`
	EngineImages   map[string]string `json:"engineImages,omitempty"`
	OperatorShards int               `json:"operatorShards"`
	// DedicatedSurge is the number of extra nodes a dedicated pool may temporarily hold during rotation.
	DedicatedSurge int `json:"dedicatedSurge,omitempty"`
	// TieredStorage is the remote storage tiered clusters use (KIP-405). Nil: the cell has none, and a cluster that asks
	// for tiered storage is refused when it is rendered.
	TieredStorage *TieredStorageEnv `json:"tieredStorage,omitempty"`
}

// TieredStorageEnv describes the blob store behind tiered storage (spike, ADR-0020).
type TieredStorageEnv struct {
	// Backend: "azure-blob".
	Backend string `json:"backend"`
	// EndpointURL overrides the storage endpoint (Azurite on kind: http://azurite.streamcell-storage:10000/devstoreaccount1);
	// empty for Azure itself.
	EndpointURL string `json:"endpointUrl,omitempty"`
	AccountName string `json:"accountName"`
	// AccountKey is for the emulator only (it is the public development key). On Azure the brokers authenticate with a
	// workload identity, which the spike does not build.
	AccountKey string `json:"accountKey,omitempty"`
	// EgressNamespace and EgressCIDRs say where the brokers may connect on EgressPort (in-cluster emulator,
	// or the private endpoint of the storage account).
	EgressNamespace string   `json:"egressNamespace,omitempty"`
	EgressCIDRs     []string `json:"egressCidrs,omitempty"`
	EgressPort      int      `json:"egressPort,omitempty"`
	// RemoteTaskIntervalMs and RetentionCheckIntervalMs speed up upload and local deletion (defaults of Kafka: 30 s, 5 min).
	RemoteTaskIntervalMs     int `json:"remoteTaskIntervalMs,omitempty"`
	RetentionCheckIntervalMs int `json:"retentionCheckIntervalMs,omitempty"`
	// Memory the plugin uses inside the broker (heap): the size of a chunk fetched from the store (default 4 MiB), of
	// the chunk cache (64 MiB), of an upload block (8 MiB), and the number of copy and expiry threads (Kafka: 10 each).
	// Small brokers (kind) need them lowered.
	ChunkSizeBytes       int `json:"chunkSizeBytes,omitempty"`
	CacheSizeBytes       int `json:"cacheSizeBytes,omitempty"`
	UploadBlockSizeBytes int `json:"uploadBlockSizeBytes,omitempty"`
	RemoteThreads        int `json:"remoteThreads,omitempty"`
}

// Taint is a node taint.
type Taint struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Effect string `json:"effect"`
}

// NodePoolSpec asks the cell's node pool provider for nodes reserved for one resource.
type NodePoolSpec struct {
	ID           string            `json:"id"`
	Owner        string            `json:"owner"` // resource ID the nodes are reserved for
	InstanceType string            `json:"instanceType"`
	NodesPerZone map[string]int    `json:"nodesPerZone"`
	Surge        int               `json:"surge,omitempty"` // extra nodes allowed during rotation
	Labels       map[string]string `json:"labels"`
	Taints       []Taint           `json:"taints"`
}

// TotalNodes is the number of steady-state nodes in the pool.
func (n NodePoolSpec) TotalNodes() int {
	t := 0
	for _, c := range n.NodesPerZone {
		t += c
	}
	return t
}

// SecretMaterial asks the cell agent to create a Kubernetes Secret whose values come from the
// secret manager. The bundle carries references only; the database never sees the values.
type SecretMaterial struct {
	Namespace string                 `json:"namespace"`
	Name      string                 `json:"name"`
	Labels    map[string]string      `json:"labels,omitempty"`
	Data      map[string]secrets.Ref `json:"data"` // Secret data key -> where the value is
}

// Output names one piece of public data the agent reads back from the cell and reports in its
// status (for example the cluster CA certificate). Only public material may be published this way.
type Output struct {
	Name       string `json:"name"`
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Namespace  string `json:"namespace"`
	ObjectName string `json:"objectName"`
	Key        string `json:"key"`
}

// MeterSource tells the cell agent what to read for one meter of a resource (design §17). The agent
// samples it and does the accounting; the engine only says where the quantity lives.
type MeterSource struct {
	Meter string `json:"meter"` // billing meter name, for example broker_hours
	Kind  string `json:"kind"`  // "gauge": value x seconds; "counter": increase
	Unit  string `json:"unit"`
	// Source is what is read: "pods" (count of running pods), "pvc-gib" (provisioned GiB of bound
	// volume claims).
	Source     string `json:"source"`
	Namespace  string `json:"namespace"`
	Selector   string `json:"selector,omitempty"`   // label selector
	NamePrefix string `json:"namePrefix,omitempty"` // object name prefix (when labels cannot select)
	// GroupByLabel splits a "pods" gauge by the value of a pod label; the value becomes the record label LabelName.
	GroupByLabel string `json:"groupByLabel,omitempty"`
	LabelName    string `json:"labelName,omitempty"`
	// For Source "metrics" (a counter per matching pod, label "broker"): the pod's Prometheus endpoint, the
	// metric to read, and topics whose share is left out (the platform's own traffic is not billed).
	Port          int      `json:"port,omitempty"`
	Path          string   `json:"path,omitempty"`
	Metric        string   `json:"metric,omitempty"`
	ExcludeTopics []string `json:"excludeTopics,omitempty"`
}

// ProbeSource tells the agent to read a health gauge from the pods' Prometheus endpoints; the value goes into
// Observed.Probe[Name]. Agg is "sum" or "max" over the pods that answered. No answer reports nothing.
type ProbeSource struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Selector  string `json:"selector"`
	Port      int    `json:"port"`
	Path      string `json:"path"`
	Metric    string `json:"metric"`
	Agg       string `json:"agg,omitempty"`
}

// CertOutputPrefix prefixes the Observed.Outputs name under which the agent reports a signed certificate.
const CertOutputPrefix = "cert."

// CertRequest asks the cell agent to sign a client certificate for a public key the tenant holds. The
// private key never reaches the platform. The agent, not the requester, decides the subject: it is
// CommonName, whatever the CSR says, so a tenant cannot ask for another principal's name. The CA key
// stays in the cell, where the engine's operator keeps it.
type CertRequest struct {
	Name         string `json:"name"`       // result is reported as Outputs[CertOutputPrefix+Name]
	Namespace    string `json:"namespace"`  // where the CA secrets live
	CommonName   string `json:"commonName"` // subject CN of the issued certificate
	CSR          string `json:"csr"`        // PEM PKCS#10; only its public key is used
	CACertSecret string `json:"caCertSecret"`
	CACertKey    string `json:"caCertKey"`
	CAKeySecret  string `json:"caKeySecret"`
	CAKeyKey     string `json:"caKeyKey"`
	ValidDays    int    `json:"validDays"`
}

// Bundle is the complete rendered desired state of one resource in one cell.
// Objects are applied in slice order and deleted in reverse order.
type Bundle struct {
	Objects []*unstructured.Unstructured `json:"objects"`
	// Secrets are materialised in the cell, right after the namespace they live in is created and
	// before any other object of that namespace.
	Secrets []SecretMaterial `json:"secrets,omitempty"`
	// Outputs are public values the agent reports back in Observed.Outputs.
	Outputs []Output `json:"outputs,omitempty"`
	// Meters say what the agent samples for billing.
	Meters []MeterSource `json:"meters,omitempty"`
	// Probes are health gauges the agent reports in Observed.Probe.
	Probes []ProbeSource `json:"probes,omitempty"`
	// CertRequests are signed by the agent once the CA exists (the operator creates it after the first
	// reconcile), and reported as outputs.
	CertRequests []CertRequest `json:"certRequests,omitempty"`
	// NodePools are provisioned before Objects are applied and released, after all
	// pods are gone, when the resource is deleted.
	NodePools []NodePoolSpec `json:"nodePools,omitempty"`
	// DeleteGraceSeconds, if > 0, is the termination grace the agent gives the
	// resource's pods when it is deleted (the data is being destroyed anyway, so
	// waiting out a long graceful shutdown only slows deletion down).
	DeleteGraceSeconds int64 `json:"deleteGraceSeconds,omitempty"`
	// Bounds are pre-authorised limits within which the cell agent may act
	// locally (for example storage auto-expansion) while the control plane is down.
	Bounds map[string]int64 `json:"bounds,omitempty"`
}

// Condition is a wait target for a Step.
type Condition struct {
	Type  string `json:"type"`
	Value string `json:"value,omitempty"`
	// StableSeconds, if > 0, asks that the condition has held continuously for that long before the wait
	// ends. Operators finish some work (a rebalance that starts only after the new pods are ready) after
	// the status already looks done; this bounds how long we believe a status that has just turned true.
	StableSeconds int `json:"stableSeconds,omitempty"`
}

// Step is one publish-then-wait unit of an engine plan.
type Step struct {
	Name    string        `json:"name"`
	Bundle  *Bundle       `json:"bundle,omitempty"` // nil with Tombstone=true means delete everything
	Tomb    bool          `json:"tombstone"`
	WaitFor Condition     `json:"waitFor"`
	Timeout time.Duration `json:"timeout"`
}

// ObjectStatus is what the cell agent reports for one object of a bundle.
type ObjectStatus struct {
	APIVersion string          `json:"apiVersion"`
	Kind       string          `json:"kind"`
	Namespace  string          `json:"namespace,omitempty"`
	Name       string          `json:"name"`
	Exists     bool            `json:"exists"`
	Generation int64           `json:"generation,omitempty"`
	Status     json.RawMessage `json:"status,omitempty"`
}

// PodStatus is what the agent reports about one pod of the resource's namespace. It lets an engine check
// that the cell has converged on what was published by looking at the pods themselves, instead of
// trusting an operator's status field to say so at the right moment.
type PodStatus struct {
	Name        string            `json:"name"`
	Ready       bool              `json:"ready"`
	Terminating bool              `json:"terminating,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"` // only the operator's and the platform's labels
	Containers  []ContainerStatus `json:"containers,omitempty"`
}

// ContainerStatus is the part of a container's spec an engine checks after a change.
type ContainerStatus struct {
	Name           string `json:"name"`
	Image          string `json:"image"`
	MemoryLimitMiB int64  `json:"memoryLimitMiB,omitempty"`
}

// Observed is the raw observation of a resource, as reported by the cell agent.
type Observed struct {
	// Pods are the pods of the resource's namespaces (absent when the agent does not report them).
	Pods       []PodStatus       `json:"pods,omitempty"`
	Generation int64             `json:"generation"` // bundle generation the agent last applied
	Deleted    bool              `json:"deleted"`    // tombstone fully applied
	Objects    []ObjectStatus    `json:"objects"`
	Probe      map[string]any    `json:"probe,omitempty"`
	Outputs    map[string]string `json:"outputs,omitempty"`
	ApplyError string            `json:"applyError,omitempty"`
}

// Status is the engine's interpretation of an observation.
type Status struct {
	Ready   bool              `json:"ready"`
	Deleted bool              `json:"deleted"`
	Reason  string            `json:"reason,omitempty"`
	Values  map[string]string `json:"values,omitempty"` // e.g. MetadataVersion
}

// Satisfies reports whether status meets the wait condition.
func (s Status) Satisfies(c Condition) bool {
	switch c.Type {
	case "Ready":
		return s.Ready
	case "Deleted":
		return s.Deleted
	default:
		return s.Values != nil && s.Values[c.Type] == c.Value
	}
}

// Engine is implemented by each data engine. All methods are pure and deterministic.
type Engine interface {
	Name() string
	Validate(spec ResourceSpec, prior *ResourceSpec) error
	PlanPlacement(spec ResourceSpec) (PlacementRequest, error)
	Render(spec ResourceSpec, a Assignment, env CellEnv) (*Bundle, error)
	PlanChange(from, to ResourceSpec, a Assignment, env CellEnv) ([]Step, error)
	PlanDelete(spec ResourceSpec, a Assignment) ([]Step, error)
	ObserveStatus(spec ResourceSpec, obs Observed) (Status, error)
}

// Change describes one lifecycle change of a live resource.
type Change struct {
	// Kind names the operation: "config", "size", "scale", "storage" or "version" for Kafka.
	Kind string `json:"kind"`
	// NeedsCapacity is true when the change alters what the resource asks of the cell's pools, so a new
	// reservation must succeed before anything is published.
	NeedsCapacity bool `json:"needsCapacity"`
}

// Changer is implemented by engines that support lifecycle changes. ClassifyChange is pure: it checks
// that to is a valid successor of from (Validate has already accepted to on its own) and that it is exactly
// one kind of change, which keeps every operation's safety argument local to that kind.
type Changer interface {
	ClassifyChange(from, to ResourceSpec) (Change, error)
}

// HealthSignal is one unhealthy condition an engine sees in an observation. The platform decides what a
// condition that lasts means (design §17); the engine only says that it holds right now.
type HealthSignal struct {
	Kind   string `json:"kind"` // for example "brokerDown", "underMinIsr"
	Detail string `json:"detail"`
}

// Healther is implemented by engines that can read health from what the agent observed.
type Healther interface {
	Health(spec ResourceSpec, obs Observed) []HealthSignal
}

// UserManager is implemented by engines whose resources have client users (Kafka: SCRAM users).
// All methods are pure transformations of the engine's opaque spec, so the platform can run them
// inside the transaction that takes the per-resource lock.
type UserManager interface {
	// AddUser adds the user described by req (engine-specific JSON) and returns the new spec and the user's name.
	AddUser(spec json.RawMessage, req json.RawMessage) (newSpec json.RawMessage, name string, err error)
	// RemoveUser removes a user.
	RemoveUser(spec json.RawMessage, name string) (json.RawMessage, error)
	// RotateUser marks the user's secret as changed, which makes the rendered state change.
	RotateUser(spec json.RawMessage, name string) (json.RawMessage, error)
	// SetUserSecretVersion records which secret version the user's rendered state refers to.
	SetUserSecretVersion(spec json.RawMessage, name string, version int) (json.RawMessage, error)
	// SetUserCSR replaces the certificate request of a certificate-authenticated user (renewal).
	SetUserCSR(spec json.RawMessage, name, csr string) (json.RawMessage, error)
	// ListUsers returns the public view of the users (never credentials).
	ListUsers(spec json.RawMessage) (json.RawMessage, error)
}

// ValidationError is returned by Validate for user-correctable problems.
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

// NotFoundError is returned by UserManager when a named sub-resource (for example a user) does not exist.
type NotFoundError struct{ What string }

func (e *NotFoundError) Error() string { return e.What + " not found" }

// Invalid builds a ValidationError.
func Invalid(format string, args ...any) error {
	return &ValidationError{Msg: fmt.Sprintf(format, args...)}
}

// Registry holds the engines compiled into a binary.
type Registry struct {
	mu      sync.RWMutex
	engines map[string]Engine
}

// NewRegistry returns a registry containing the given engines.
func NewRegistry(es ...Engine) *Registry {
	r := &Registry{engines: map[string]Engine{}}
	for _, e := range es {
		r.engines[e.Name()] = e
	}
	return r
}

// Get looks up an engine by name.
func (r *Registry) Get(name string) (Engine, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.engines[name]
	if !ok {
		return nil, Invalid("unknown engine %q", name)
	}
	return e, nil
}

// Names lists registered engines.
func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.engines))
	for n := range r.engines {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}
