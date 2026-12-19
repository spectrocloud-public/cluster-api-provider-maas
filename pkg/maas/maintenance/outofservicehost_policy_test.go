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

func TestDefaultOutOfServiceHostPolicy(t *testing.T) {
	p := DefaultOutOfServiceHostPolicy()
	if p.DryRun {
		t.Fatal("the default must publish; dry run is opt-in")
	}
	if !p.LXD.Enable || !p.BMC.Enable || !p.LXD.PeerLXD {
		t.Fatalf("all checks must default on: %+v", p)
	}
	if p.GracePeriod != 10*time.Minute {
		t.Fatalf("gracePeriod = %s, want 10m", p.GracePeriod)
	}
	if p.LXD.HealthCheckMethod != LXDCheckVMPowerState {
		t.Fatalf("lxd.lxdHealthCheckMethod = %q, want %s", p.LXD.HealthCheckMethod, LXDCheckVMPowerState)
	}
	if p.ComparePeersIn != "pool" {
		t.Fatalf("comparePeersIn = %q, want pool", p.ComparePeersIn)
	}
}

func TestParseOutOfServiceHostPolicyOverrides(t *testing.T) {
	raw := []byte(`
dryRun: true
gracePeriod: 15m
lxd:
  enable: false
  peerLxd: false
  lxdHealthCheckMethod: refreshHost
bmc:
  enable: false
comparePeersIn: zone
`)
	p, warns := ParseOutOfServiceHostPolicy(raw)
	if len(warns) != 0 {
		t.Fatalf("unexpected warnings: %v", warns)
	}
	if !p.DryRun || p.GracePeriod != 15*time.Minute {
		t.Fatalf("top-level defaults not applied: %+v", p)
	}
	if p.LXD.Enable || p.BMC.Enable || p.LXD.PeerLXD {
		t.Fatalf("checks not applied: %+v", p)
	}
	if p.LXD.HealthCheckMethod != LXDCheckRefreshHost || p.ComparePeersIn != "zone" {
		t.Fatalf("operation settings not applied: %+v", p)
	}
}

func TestParseOutOfServiceHostPolicyPartial(t *testing.T) {
	p, warns := ParseOutOfServiceHostPolicy([]byte("bmc:\n  enable: false\n"))
	if len(warns) != 0 {
		t.Fatalf("unexpected warnings: %v", warns)
	}
	if p.BMC.Enable || !p.LXD.Enable || !p.LXD.PeerLXD {
		t.Fatalf("partial document must keep the other checks on: %+v", p)
	}
	if p.GracePeriod != 10*time.Minute || p.LXD.HealthCheckMethod != LXDCheckVMPowerState {
		t.Fatalf("partial document must keep defaults: %+v", p)
	}
}

func TestParseOutOfServiceHostPolicyValidation(t *testing.T) {
	tests := []struct {
		name  string
		raw   string
		want  string
		check func(t *testing.T, p OutOfServiceHostPolicy)
	}{
		{
			name: "grace floor",
			raw:  "gracePeriod: 1m\n",
			want: "clamped",
			check: func(t *testing.T, p OutOfServiceHostPolicy) {
				if p.GracePeriod != OutOfServiceHostGraceFloor {
					t.Fatalf("grace = %s, want %s", p.GracePeriod, OutOfServiceHostGraceFloor)
				}
			},
		},
		{
			name: "string dryRun is a dry run",
			raw:  "dryRun: \"false\"\n",
			want: "treated as true",
			check: func(t *testing.T, p OutOfServiceHostPolicy) {
				if !p.DryRun {
					t.Fatal("an invalid dryRun must be a dry run")
				}
			},
		},
		{
			name: "numeric dryRun is a dry run",
			raw:  "dryRun: 0\n",
			want: "treated as true",
			check: func(t *testing.T, p OutOfServiceHostPolicy) {
				if !p.DryRun {
					t.Fatal("an invalid dryRun must be a dry run")
				}
			},
		},
		{
			name: "invalid lxd operation",
			raw:  "lxd:\n  lxdHealthCheckMethod: live\n",
			want: "lxd.lxdHealthCheckMethod",
			check: func(t *testing.T, p OutOfServiceHostPolicy) {
				if p.LXD.HealthCheckMethod != LXDCheckVMPowerState {
					t.Fatalf("op = %q, want %s", p.LXD.HealthCheckMethod, LXDCheckVMPowerState)
				}
			},
		},
		{
			name: "retired keys are reported",
			raw:  "lxdRefreshOp: refreshHost\nlxdSource: live\ntrustBmcPowerOn: true\ntrustedPowerTypes: [ipmi]\nchecks:\n  bmc: false\n  peerLxd: false\n",
			want: "unknown field",
			check: func(t *testing.T, p OutOfServiceHostPolicy) {
				if p.LXD.HealthCheckMethod != LXDCheckVMPowerState || !p.BMC.Enable || !p.LXD.PeerLXD {
					t.Fatal("retired keys must not change the policy")
				}
			},
		},
		{
			name: "invalid peer scope",
			raw:  "comparePeersIn: rack\n",
			want: "comparePeersIn",
			check: func(t *testing.T, p OutOfServiceHostPolicy) {
				if p.ComparePeersIn != "pool" {
					t.Fatalf("scope = %q, want pool", p.ComparePeersIn)
				}
			},
		},
		{
			name: "unknown field",
			raw:  "gates:\n  bmc: false\n",
			want: "unknown field",
			check: func(t *testing.T, p OutOfServiceHostPolicy) {
				if !p.BMC.Enable {
					t.Fatal("unknown fields must not change defaults")
				}
			},
		},
		{
			name: "wrong type",
			raw:  "bmc:\n  enable: nope\n",
			want: "expected boolean",
			check: func(t *testing.T, p OutOfServiceHostPolicy) {
				if !p.BMC.Enable {
					t.Fatal("invalid values must keep the default")
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, warns := ParseOutOfServiceHostPolicy([]byte(tt.raw))
			if len(warns) == 0 || !strings.Contains(strings.Join(warns, "; "), tt.want) {
				t.Fatalf("warnings %v do not contain %q", warns, tt.want)
			}
			tt.check(t, p)
		})
	}
}

func TestParseOutOfServiceHostPolicyGraceAboveFloor(t *testing.T) {
	p, warns := ParseOutOfServiceHostPolicy([]byte("gracePeriod: 45m\n"))
	if p.GracePeriod != 45*time.Minute || len(warns) != 0 {
		t.Fatalf("a period above the floor must be kept: %s %v", p.GracePeriod, warns)
	}
}

func TestParseOutOfServiceHostPolicyMalformed(t *testing.T) {
	p, warns := ParseOutOfServiceHostPolicy([]byte("lxd: [unterminated"))
	if len(warns) != 1 || !strings.Contains(warns[0], "policy") {
		t.Fatalf("expected one parse warning, got %v", warns)
	}
	if !p.LXD.Enable || !p.DryRun {
		t.Fatal("malformed input must keep the other defaults and run as a dry run")
	}
}

func TestParseOutOfServiceHostPolicyEmpty(t *testing.T) {
	p, warns := ParseOutOfServiceHostPolicy([]byte(""))
	def := DefaultOutOfServiceHostPolicy()
	if len(warns) != 0 || p.DryRun != def.DryRun || p.GracePeriod != def.GracePeriod || p.LXD != def.LXD || p.BMC != def.BMC {
		t.Fatalf("empty document must equal defaults: %+v %v", p, warns)
	}
}

func TestLoadOutOfServiceHostPolicy(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: OutOfServiceHostPolicyConfigMap, Namespace: "ns"},
		Data:       map[string]string{OutOfServiceHostPolicyDataKey: "dryRun: true\ngracePeriod: 8m\nbmc:\n  enable: false\n"},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cm).Build()
	p, warns := LoadOutOfServiceHostPolicy(context.Background(), c, "ns")
	if len(warns) != 0 || !p.DryRun || p.GracePeriod != 8*time.Minute || p.BMC.Enable {
		t.Fatalf("configmap not applied: %+v %v", p, warns)
	}

	empty := fake.NewClientBuilder().WithScheme(scheme).Build()
	p2, warns2 := LoadOutOfServiceHostPolicy(context.Background(), empty, "ns")
	def2 := DefaultOutOfServiceHostPolicy()
	if len(warns2) != 0 || p2.DryRun != def2.DryRun || p2.LXD != def2.LXD || p2.BMC != def2.BMC {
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
