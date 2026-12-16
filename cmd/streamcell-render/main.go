// Command streamcell-render prints what the Kafka engine would apply to a cell for one cluster, as Kubernetes
// YAML, without a control plane: for trying the engine's output on a plain Kubernetes cluster (the AKS test with
// Azure Blob as tiered storage). It is not part of the platform.
//
//	streamcell-render -env cell-env.json -id kc-demo0001 -name demo -spec spec.json [-internal-only]
//
// Secrets that the platform would take from the secret manager get random values here. -internal-only drops the
// gateway listeners (they need Gateway API and Envoy, which a bare cluster does not have).
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"

	"github.com/avilashs/kafka_as_service/internal/engines/kafka"
	"github.com/avilashs/kafka_as_service/internal/platform/engine"
)

func fail(format string, a ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", a...)
	os.Exit(1)
}

func main() {
	var envFile, specFile, id, name, tenant, tier string
	var internalOnly bool
	flag.StringVar(&envFile, "env", "", "CellEnv as JSON")
	flag.StringVar(&specFile, "spec", "", "Kafka spec as JSON")
	flag.StringVar(&id, "id", "", "cluster id (also its namespace)")
	flag.StringVar(&name, "name", "demo", "cluster name")
	flag.StringVar(&tenant, "tenant", "demo-tenant", "tenant id")
	flag.StringVar(&tier, "tier", "shared", "shared or dedicated")
	flag.BoolVar(&internalOnly, "internal-only", false, "drop the gateway (tlsroute) listeners")
	flag.Parse()
	if envFile == "" || specFile == "" || id == "" {
		fail("usage: streamcell-render -env cell-env.json -id <cluster id> -spec spec.json [-name n] [-internal-only]")
	}
	var env engine.CellEnv
	raw, err := os.ReadFile(envFile)
	if err != nil {
		fail("%v", err)
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		fail("env: %v", err)
	}
	spec, err := os.ReadFile(specFile)
	if err != nil {
		fail("%v", err)
	}
	rs := engine.ResourceSpec{ID: id, Name: name, Tenant: tenant, Engine: kafka.Name, Tier: engine.Tier(tier), Spec: spec}
	e := kafka.New()
	if err := e.Validate(rs, nil); err != nil {
		fail("invalid: %v", err)
	}
	b, err := e.Render(rs, engine.Assignment{CellID: env.CellID, Zones: env.Zones}, env)
	if err != nil {
		fail("render: %v", err)
	}
	emit := func(o map[string]any) {
		out, err := yaml.Marshal(o)
		if err != nil {
			fail("%v", err)
		}
		fmt.Printf("---\n%s", out)
	}
	for _, o := range b.Objects {
		if internalOnly && o.GetKind() == "Kafka" {
			dropGatewayListeners(o)
		}
		emit(o.Object)
	}
	for _, s := range b.Secrets {
		data := map[string]any{}
		for k := range s.Data {
			buf := make([]byte, 16)
			_, _ = rand.Read(buf)
			data[k] = hex.EncodeToString(buf)
		}
		labels := map[string]any{}
		for k, v := range s.Labels {
			labels[k] = v
		}
		emit(map[string]any{"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
			"metadata": map[string]any{"name": s.Name, "namespace": s.Namespace, "labels": labels}, "stringData": data})
	}
}

func dropGatewayListeners(o *unstructured.Unstructured) {
	ls, _, _ := unstructured.NestedSlice(o.Object, "spec", "kafka", "listeners")
	var keep []any
	for _, l := range ls {
		if m, ok := l.(map[string]any); ok && m["type"] == "tlsroute" {
			continue
		}
		keep = append(keep, l)
	}
	_ = unstructured.SetNestedSlice(o.Object, keep, "spec", "kafka", "listeners")
}
