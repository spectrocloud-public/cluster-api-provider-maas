package maintenance

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestDefaultDeadHostPolicy(t *testing.T) {
	p := DefaultDeadHostPolicy()
	if !p.Enabled || !p.LXD.Enabled || !p.BMC.Enabled {
		t.Fatalf("gates should be enabled by default: %+v", p)
	}
	// A host whose power controller says "on" can still be dead, and an appliance
	// without a BMC in the trusted set should not be withheld by default.
	if p.BMC.WhenNotAvailable != "skip" || p.BMC.OnState != "unknown" || p.BMC.OffSamples != 3 {
		t.Fatalf("unexpected BMC defaults: %+v", p.BMC)
	}
	if p.LXD.Source != "cached" {
		t.Fatalf("the live probe is opt-in, got source %q", p.LXD.Source)
	}
	if p.Grace.Period != 10*time.Minute || p.Grace.MinSamples != 3 {
		t.Fatalf("unexpected grace defaults: %+v", p.Grace)
	}
	if p.UnhealthyNoScheduleAfter != 5*time.Minute || p.EvacuationTimeout != 2*time.Hour {
		t.Fatalf("unexpected HMC defaults: %+v", p)
	}
	if p.Guards.Rack.Scope != "pool" || p.Guards.Rack.MinPeers != 1 || p.Guards.Rack.MaxPeers != 3 {
		t.Fatalf("unexpected rack guard defaults: %+v", p.Guards.Rack)
	}
}

func TestParseDeadHostPolicyOverrides(t *testing.T) {
	raw := []byte(`
enabled: false
lxd:
  source: cached
  timeout: 5s
bmc:
  trustedPowerTypes: [ipmi]
  whenNotAvailable: skip
  timeout: 45s
  offSamples: 2
unreachable:
  httpStatuses: [503]
guards:
  rack: {scope: zone, minPeers: 0, maxPeers: 4}
  cacheTTL: 2m
grace:
  period: 5m
  minSamples: 2
checkInterval: 45s
`)
	p, warns := ParseDeadHostPolicy(raw)
	if len(warns) != 0 {
		t.Fatalf("unexpected warnings: %v", warns)
	}
	if p.Enabled {
		t.Fatal("enabled should be false")
	}
	if p.LXD.Source != "cached" || p.LXD.Timeout != 5*time.Second {
		t.Fatalf("lxd not applied: %+v", p.LXD)
	}
	if p.BMC.WhenNotAvailable != "skip" || p.BMC.OffSamples != 2 || p.BMC.Timeout != 45*time.Second {
		t.Fatalf("bmc not applied: %+v", p.BMC)
	}
	if len(p.Unreachable.HTTPStatuses) != 1 || p.Unreachable.HTTPStatuses[0] != 503 {
		t.Fatalf("statuses not applied: %v", p.Unreachable.HTTPStatuses)
	}
	if p.Guards.Rack.Scope != "zone" || p.Guards.Rack.MinPeers != 0 || p.Guards.Rack.MaxPeers != 4 || p.Guards.CacheTTL != 2*time.Minute {
		t.Fatalf("guards not applied: %+v", p.Guards)
	}
	if p.Grace.Period != 5*time.Minute || p.Grace.MinSamples != 2 || p.CheckInterval != 45*time.Second {
		t.Fatalf("grace/interval not applied: %+v", p)
	}
}

func TestParseDeadHostPolicyInvalidFieldsFallBack(t *testing.T) {
	raw := []byte(`
lxd:
  source: bogus
  timeout: not-a-duration
bmc:
  offSamples: 0
  whenNotAvailable: whatever
grace:
  minSamples: -1
unreachable:
  httpStatuses: [42]
guards:
  rack: {scope: nowhere, minPeers: 5, maxPeers: 2}
`)
	p, warns := ParseDeadHostPolicy(raw)
	def := DefaultDeadHostPolicy()
	if len(warns) < 8 {
		t.Fatalf("expected a warning per invalid field, got %d: %v", len(warns), warns)
	}
	if p.LXD.Source != def.LXD.Source || p.LXD.Timeout != def.LXD.Timeout {
		t.Fatalf("lxd should fall back: %+v", p.LXD)
	}
	if p.BMC.OffSamples != def.BMC.OffSamples || p.BMC.WhenNotAvailable != def.BMC.WhenNotAvailable {
		t.Fatalf("bmc should fall back: %+v", p.BMC)
	}
	if p.Grace.MinSamples != def.Grace.MinSamples {
		t.Fatalf("grace should fall back: %+v", p.Grace)
	}
	if len(p.Unreachable.HTTPStatuses) != len(def.Unreachable.HTTPStatuses) || p.Unreachable.HTTPStatuses[0] != def.Unreachable.HTTPStatuses[0] {
		t.Fatalf("statuses should fall back: %v", p.Unreachable.HTTPStatuses)
	}
	if p.Guards.Rack.Scope != def.Guards.Rack.Scope || p.Guards.Rack.MinPeers != def.Guards.Rack.MinPeers {
		t.Fatalf("rack guard should fall back: %+v", p.Guards.Rack)
	}
}

func TestParseDeadHostPolicyMalformed(t *testing.T) {
	p, warns := ParseDeadHostPolicy([]byte("enabled: [unterminated"))
	if len(warns) != 1 || !strings.Contains(warns[0], "policy") {
		t.Fatalf("expected one parse warning, got %v", warns)
	}
	if !p.Enabled {
		t.Fatal("malformed input must leave the defaults")
	}
}

func TestParseDeadHostPolicyEmpty(t *testing.T) {
	p, warns := ParseDeadHostPolicy([]byte(""))
	def := DefaultDeadHostPolicy()
	if len(warns) != 0 || p.Enabled != def.Enabled || p.Grace.Period != def.Grace.Period || p.BMC.OffSamples != def.BMC.OffSamples {
		t.Fatalf("empty document must equal defaults: %+v %v", p, warns)
	}
}

func TestParseDeadHostPolicyGraceFloor(t *testing.T) {
	p, warns := ParseDeadHostPolicy([]byte("grace:\n  period: 1m\n"))
	if p.Grace.Period != minDeadHostGracePeriod {
		t.Fatalf("grace period = %s, want the %s floor", p.Grace.Period, minDeadHostGracePeriod)
	}
	if len(warns) != 1 || !strings.Contains(warns[0], "floor") {
		t.Fatalf("expected a floor warning, got %v", warns)
	}

	p, warns = ParseDeadHostPolicy([]byte("grace:\n  period: 45m\n"))
	if p.Grace.Period != 45*time.Minute || len(warns) != 0 {
		t.Fatalf("a period above the floor must be kept: %s %v", p.Grace.Period, warns)
	}
}

func TestLoadDeadHostPolicy(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DeadHostPolicyConfigMap, Namespace: "ns"},
		Data: map[string]string{DeadHostPolicyDataKey: "enabled: false\ngrace:\n  period: 8m\n" +
			"unhealthyNoScheduleAfter: 2m\nevacuationTimeout: 45m\nbmc:\n  enabled: false\n"},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cm).Build()
	p, warns := LoadDeadHostPolicy(context.Background(), c, "ns")
	if len(warns) != 0 || p.Enabled || p.Grace.Period != 8*time.Minute ||
		p.UnhealthyNoScheduleAfter != 2*time.Minute || p.EvacuationTimeout != 45*time.Minute || p.BMC.Enabled {
		t.Fatalf("configmap not applied: %+v %v", p, warns)
	}

	empty := fake.NewClientBuilder().WithScheme(scheme).Build()
	p2, warns2 := LoadDeadHostPolicy(context.Background(), empty, "ns")
	def2 := DefaultDeadHostPolicy()
	if len(warns2) != 0 || p2.Enabled != def2.Enabled || p2.Grace.Period != def2.Grace.Period || p2.BMC.OffSamples != def2.BMC.OffSamples {
		t.Fatalf("missing configmap must mean defaults: %+v %v", p2, warns2)
	}
}
