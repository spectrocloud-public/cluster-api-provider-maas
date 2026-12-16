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
	if p.DryRun {
		t.Fatal("the default must publish; dry run is opt-in")
	}
	if !p.Checks.LXD || !p.Checks.BMC || !p.Checks.PeerLXD {
		t.Fatalf("all checks must default on: %+v", p.Checks)
	}
	if p.GracePeriod != 10*time.Minute {
		t.Fatalf("gracePeriod = %s, want 10m", p.GracePeriod)
	}
	if p.LXDRefreshOp != LXDOpVMPowerState {
		t.Fatalf("lxdRefreshOp = %q, want %s", p.LXDRefreshOp, LXDOpVMPowerState)
	}
	if p.ComparePeersIn != "pool" {
		t.Fatalf("comparePeersIn = %q, want pool", p.ComparePeersIn)
	}
}

func TestParseDeadHostPolicyOverrides(t *testing.T) {
	raw := []byte(`
dryRun: true
gracePeriod: 15m
checks:
  lxd: false
  bmc: false
  peerLxd: false
lxdRefreshOp: refreshHost
comparePeersIn: zone
`)
	p, warns := ParseDeadHostPolicy(raw)
	if len(warns) != 0 {
		t.Fatalf("unexpected warnings: %v", warns)
	}
	if !p.DryRun || p.GracePeriod != 15*time.Minute {
		t.Fatalf("top-level defaults not applied: %+v", p)
	}
	if p.Checks.LXD || p.Checks.BMC || p.Checks.PeerLXD {
		t.Fatalf("checks not applied: %+v", p.Checks)
	}
	if p.LXDRefreshOp != LXDOpRefreshHost || p.ComparePeersIn != "zone" {
		t.Fatalf("operation settings not applied: %+v", p)
	}
}

func TestParseDeadHostPolicyPartial(t *testing.T) {
	p, warns := ParseDeadHostPolicy([]byte("checks:\n  bmc: false\n"))
	if len(warns) != 0 {
		t.Fatalf("unexpected warnings: %v", warns)
	}
	if p.Checks.BMC || !p.Checks.LXD || !p.Checks.PeerLXD {
		t.Fatalf("partial document must keep the other checks on: %+v", p.Checks)
	}
	if p.GracePeriod != 10*time.Minute || p.LXDRefreshOp != LXDOpVMPowerState {
		t.Fatalf("partial document must keep defaults: %+v", p)
	}
}

func TestParseDeadHostPolicyValidation(t *testing.T) {
	tests := []struct {
		name  string
		raw   string
		want  string
		check func(t *testing.T, p DeadHostPolicy)
	}{
		{
			name: "grace floor",
			raw:  "gracePeriod: 1m\n",
			want: "clamped",
			check: func(t *testing.T, p DeadHostPolicy) {
				if p.GracePeriod != DeadHostGraceFloor {
					t.Fatalf("grace = %s, want %s", p.GracePeriod, DeadHostGraceFloor)
				}
			},
		},
		{
			name: "invalid lxd operation",
			raw:  "lxdRefreshOp: live\n",
			want: "lxdRefreshOp",
			check: func(t *testing.T, p DeadHostPolicy) {
				if p.LXDRefreshOp != LXDOpVMPowerState {
					t.Fatalf("op = %q, want %s", p.LXDRefreshOp, LXDOpVMPowerState)
				}
			},
		},
		{
			name: "retired keys are reported",
			raw:  "lxdSource: live\ntrustBmcPowerOn: true\ntrustedPowerTypes: [ipmi]\nchecks:\n  peerBmc: false\n",
			want: "unknown field",
			check: func(t *testing.T, p DeadHostPolicy) {
				if p.LXDRefreshOp != LXDOpVMPowerState || !p.Checks.BMC {
					t.Fatal("retired keys must not change the policy")
				}
			},
		},
		{
			name: "invalid peer scope",
			raw:  "comparePeersIn: rack\n",
			want: "comparePeersIn",
			check: func(t *testing.T, p DeadHostPolicy) {
				if p.ComparePeersIn != "pool" {
					t.Fatalf("scope = %q, want pool", p.ComparePeersIn)
				}
			},
		},
		{
			name: "unknown field",
			raw:  "gates:\n  bmc: false\n",
			want: "unknown field",
			check: func(t *testing.T, p DeadHostPolicy) {
				if !p.Checks.BMC {
					t.Fatal("unknown fields must not change defaults")
				}
			},
		},
		{
			name: "wrong type",
			raw:  "checks:\n  bmc: nope\n",
			want: "expected boolean",
			check: func(t *testing.T, p DeadHostPolicy) {
				if !p.Checks.BMC {
					t.Fatal("invalid values must keep the default")
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, warns := ParseDeadHostPolicy([]byte(tt.raw))
			if len(warns) == 0 || !strings.Contains(strings.Join(warns, "; "), tt.want) {
				t.Fatalf("warnings %v do not contain %q", warns, tt.want)
			}
			tt.check(t, p)
		})
	}
}

func TestParseDeadHostPolicyGraceAboveFloor(t *testing.T) {
	p, warns := ParseDeadHostPolicy([]byte("gracePeriod: 45m\n"))
	if p.GracePeriod != 45*time.Minute || len(warns) != 0 {
		t.Fatalf("a period above the floor must be kept: %s %v", p.GracePeriod, warns)
	}
}

func TestParseDeadHostPolicyMalformed(t *testing.T) {
	p, warns := ParseDeadHostPolicy([]byte("checks: [unterminated"))
	if len(warns) != 1 || !strings.Contains(warns[0], "policy") {
		t.Fatalf("expected one parse warning, got %v", warns)
	}
	if !p.Checks.LXD || p.DryRun {
		t.Fatal("malformed input must leave the defaults")
	}
}

func TestParseDeadHostPolicyEmpty(t *testing.T) {
	p, warns := ParseDeadHostPolicy([]byte(""))
	def := DefaultDeadHostPolicy()
	if len(warns) != 0 || p.DryRun != def.DryRun || p.GracePeriod != def.GracePeriod || p.Checks != def.Checks {
		t.Fatalf("empty document must equal defaults: %+v %v", p, warns)
	}
}

func TestLoadDeadHostPolicy(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DeadHostPolicyConfigMap, Namespace: "ns"},
		Data:       map[string]string{DeadHostPolicyDataKey: "dryRun: true\ngracePeriod: 8m\nchecks:\n  bmc: false\n"},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cm).Build()
	p, warns := LoadDeadHostPolicy(context.Background(), c, "ns")
	if len(warns) != 0 || !p.DryRun || p.GracePeriod != 8*time.Minute || p.Checks.BMC {
		t.Fatalf("configmap not applied: %+v %v", p, warns)
	}

	empty := fake.NewClientBuilder().WithScheme(scheme).Build()
	p2, warns2 := LoadDeadHostPolicy(context.Background(), empty, "ns")
	def2 := DefaultDeadHostPolicy()
	if len(warns2) != 0 || p2.DryRun != def2.DryRun || p2.Checks != def2.Checks {
		t.Fatalf("missing configmap must mean defaults: %+v %v", p2, warns2)
	}
}

func TestQueryablePowerType(t *testing.T) {
	for _, pt := range []string{"ipmi", "IPMI", " redfish ", "amt", "virsh"} {
		if !QueryablePowerType(pt) {
			t.Errorf("%q should be queryable", pt)
		}
	}
	for _, pt := range []string{"manual", "webhook", "lxd", ""} {
		if QueryablePowerType(pt) {
			t.Errorf("%q should not be queryable", pt)
		}
	}
}
