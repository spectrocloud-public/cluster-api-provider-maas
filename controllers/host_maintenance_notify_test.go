package controllers

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

// Palette shows an event's message but not its reason or object, so a withheld
// verdict must be explained in the message alone and sent once, not every pass.

func countWithheld(events string) int {
	return strings.Count(events, OutOfServiceHostVerdictWithheldEvent)
}

func TestWithheldEventBMCOn(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOn, nil }

	for i := 0; i < 2; i++ {
		if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
			t.Fatal(err)
		}
	}
	events := drainEvents(r)
	if countWithheld(events) != 1 {
		t.Fatalf("want exactly one withheld event across two passes, got:\n%s", events)
	}
	for _, want := range []string{
		"Warning " + OutOfServiceHostVerdictWithheldEvent,
		"host host (MaasMachine mm)",
		`NodeHealthy reason "NodeNotHealthy"`,
		"LXD unreachable",
		"the BMC reports the host powered on",
		"cluster.outOfServiceHostPolicy.bmc.enable: false",
	} {
		if !strings.Contains(events, want) {
			t.Fatalf("event missing %q:\n%s", want, events)
		}
	}
}

func TestWithheldEventBMCGuard(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcUnreachable, nil }

	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	events := drainEvents(r)
	if countWithheld(events) != 1 || !strings.Contains(events, "its BMC is unreachable and no other host's BMC in any pool or zone answered") ||
		!strings.Contains(events, "comparePeersIn: any") {
		t.Fatalf("unexpected events:\n%s", events)
	}
}

func TestWithheldEventPeerLXD(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.peerLXDProbe = func(context.Context, string) (bool, error) { return false, nil }

	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	events := drainEvents(r)
	if countWithheld(events) != 1 || !strings.Contains(events, "no other host's LXD in any pool or zone answered") ||
		!strings.Contains(events, "lxd.peerLxd: false") {
		t.Fatalf("unexpected events:\n%s", events)
	}
}

// A dry run reports through the evaluation record only.
func TestWithheldEventNotSentInDryRun(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
		p.DryRun = true
	})
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOn, nil }

	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	if events := drainEvents(r); countWithheld(events) != 0 {
		t.Fatalf("dry run must not send a withheld event:\n%s", events)
	}
}

// Normal clears (healthy node, reachable LXD) are not notable.
func TestWithheldEventNotSentForNormalClears(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOn, nil }
	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, healthyMachine(), svc, "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return true, nil }
	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	if events := drainEvents(r); countWithheld(events) != 0 {
		t.Fatalf("normal clears must not send a withheld event:\n%s", events)
	}
}

func TestPolicyIgnoredFieldsEvent(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.outOfServiceHostPolicy = func(context.Context, string) (maintenance.OutOfServiceHostPolicy, []string) {
		p := maintenance.DefaultOutOfServiceHostPolicy()
		return p, []string{"checks.bmc: unknown field"}
	}
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOn, nil }

	for i := 0; i < 2; i++ {
		if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, healthyMachine(), svc, "host", logr.Discard()); err != nil {
			t.Fatal(err)
		}
	}
	events := drainEvents(r)
	if strings.Count(events, OutOfServiceHostPolicyIgnoredFieldsEvent) != 1 {
		t.Fatalf("want exactly one ignored-fields event across two passes:\n%s", events)
	}
	for _, want := range []string{"cluster.outOfServiceHostPolicy", "ns/" + maintenance.OutOfServiceHostPolicyConfigMap, "ignored: checks.bmc: unknown field"} {
		if !strings.Contains(events, want) {
			t.Fatalf("event missing %q:\n%s", want, events)
		}
	}
}

func TestHostOutOfServiceEventNamesMachine(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	outOfService, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService {
		t.Fatalf("expected a published verdict: outOfService=%v err=%v", outOfService, err)
	}
	events := drainEvents(r)
	if !strings.Contains(events, "Host host (MaasMachine mm) is out of service") {
		t.Fatalf("HostOutOfService event must name the MaasMachine:\n%s", events)
	}
}

// The HostOutOfService evidence names the checks that ran; a disabled check must never
// read as passed.
func TestOutOfServiceHostEvidence(t *testing.T) {
	base := maintenance.DefaultOutOfServiceHostPolicy()
	noLXD := base
	noLXD.LXD.Enable = false
	noPeer := base
	noPeer.LXD.PeerLXD = false
	cases := []struct {
		name      string
		policy    maintenance.OutOfServiceHostPolicy
		probed    bool
		bmc       bool
		bmcEv     string
		held      time.Duration
		want      []string
		mustNotIn []string
	}{
		{name: "refreshHost, BMC off", policy: base, probed: true, bmc: true, bmcEv: "BMC reports off", held: 5*time.Minute + 18*time.Second,
			want: []string{"LXD unreachable", "another host's LXD answered", "BMC reports off", "held for 5m18s"}},
		{name: "BMC disabled", policy: base, probed: true,
			want: []string{"LXD unreachable", "BMC not checked (bmc.enable: false)"}, mustNotIn: []string{"guards ok"}},
		{name: "LXD disabled", policy: noLXD, bmc: true, bmcEv: "BMC reports off",
			want: []string{"LXD check disabled"}, mustNotIn: []string{"LXD unreachable", "power_state"}},
		{name: "peer LXD disabled", policy: noPeer, probed: true,
			want: []string{"peer LXD check disabled"}, mustNotIn: []string{"another host's LXD answered", "rack guard ok"}},
		{name: "vmPowerState", policy: base,
			want: []string{"LXD VMs report power_state=error"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := outOfServiceHostEvidence(tc.policy, tc.probed, tc.bmc, tc.bmcEv, tc.held)
			for _, w := range tc.want {
				if !strings.Contains(got, w) {
					t.Errorf("evidence %q missing %q", got, w)
				}
			}
			for _, n := range tc.mustNotIn {
				if strings.Contains(got, n) {
					t.Errorf("evidence %q must not contain %q", got, n)
				}
			}
		})
	}
}

// PCP-8363: an invalid policy is reported when the ConfigMap is written, without
// waiting for a host to be evaluated.
func policyConfigMapFixture(t *testing.T, policyYAML string, objs ...client.Object) (*HMCMaintenanceReconciler, *corev1.ConfigMap) {
	t.Helper()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: maintenance.OutOfServiceHostPolicyConfigMap, Namespace: "ns"},
		Data:       map[string]string{maintenance.OutOfServiceHostPolicyDataKey: policyYAML},
	}
	objs = append(objs, cm)
	r, _ := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...), &outOfServicePathTags{}, &fakeInventory{})
	// Read the real ConfigMap, not the test default policy.
	r.outOfServiceHostPolicy = nil
	return r, cm
}

func reconcilePolicyConfigMap(t *testing.T, r *HMCMaintenanceReconciler) {
	t.Helper()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: maintenance.OutOfServiceHostPolicyConfigMap}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatal(err)
	}
}

func TestPolicyConfigMapInvalidReportedOnMaasCluster(t *testing.T) {
	mc := &infrav1beta1.MaasCluster{ObjectMeta: metav1.ObjectMeta{Name: "hcp", Namespace: "ns"}}
	r, _ := policyConfigMapFixture(t, "dryRun: true\ngracePeriod: 1m\nbogusKey: 1\nlxd:\n  unknownNested: x\n", mc)

	reconcilePolicyConfigMap(t, r)
	events := drainEvents(r)
	if strings.Count(events, OutOfServiceHostPolicyIgnoredFieldsEvent) != 1 {
		t.Fatalf("want one ignored-fields event, got:\n%s", events)
	}
	for _, want := range []string{
		"Warning " + OutOfServiceHostPolicyIgnoredFieldsEvent,
		"ConfigMap ns/" + maintenance.OutOfServiceHostPolicyConfigMap,
		"bogusKey: unknown field",
		"lxd.unknownNested: unknown field",
		"gracePeriod: clamped",
	} {
		if !strings.Contains(events, want) {
			t.Errorf("event missing %q:\n%s", want, events)
		}
	}

	// A resync with the same warnings is not reported again.
	reconcilePolicyConfigMap(t, r)
	if events := drainEvents(r); events != "" {
		t.Fatalf("same warnings must not repeat on resync, got:\n%s", events)
	}
}

func TestPolicyConfigMapChangedWarningsReportedAtOnce(t *testing.T) {
	mc := &infrav1beta1.MaasCluster{ObjectMeta: metav1.ObjectMeta{Name: "hcp", Namespace: "ns"}}
	r, cm := policyConfigMapFixture(t, "bogusKey: 1\n", mc)
	reconcilePolicyConfigMap(t, r)
	_ = drainEvents(r)

	cm.Data[maintenance.OutOfServiceHostPolicyDataKey] = "otherKey: 1\n"
	if err := r.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	reconcilePolicyConfigMap(t, r)
	if events := drainEvents(r); !strings.Contains(events, "otherKey: unknown field") {
		t.Fatalf("changed warnings must be reported at once, got:\n%s", events)
	}

	// Fixed, then the first mistake again: reported at once, not held for an hour.
	cm.Data[maintenance.OutOfServiceHostPolicyDataKey] = "dryRun: true\n"
	if err := r.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	reconcilePolicyConfigMap(t, r)
	if events := drainEvents(r); events != "" {
		t.Fatalf("a valid policy must not send an event, got:\n%s", events)
	}
	cm.Data[maintenance.OutOfServiceHostPolicyDataKey] = "otherKey: 1\n"
	if err := r.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	reconcilePolicyConfigMap(t, r)
	if events := drainEvents(r); !strings.Contains(events, "otherKey: unknown field") {
		t.Fatalf("a mistake repeated after a fix must be reported at once, got:\n%s", events)
	}
}

func TestPolicyConfigMapWithoutMaasClusterReportedOnConfigMap(t *testing.T) {
	r, _ := policyConfigMapFixture(t, "bogusKey: 1\n")
	reconcilePolicyConfigMap(t, r)
	if events := drainEvents(r); strings.Count(events, OutOfServiceHostPolicyIgnoredFieldsEvent) != 1 {
		t.Fatalf("want one ignored-fields event with no MaasCluster, got:\n%s", events)
	}
}
