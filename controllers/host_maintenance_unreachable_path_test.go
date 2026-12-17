package controllers

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

// ---- fakes -----------------------------------------------------------------

type unreachablePathTags struct {
	ensured []string
	added   []string
	removed []string
	err     error
}

func (f *unreachablePathTags) record(dst *[]string, v string) error {
	if f.err != nil {
		return f.err
	}
	*dst = append(*dst, v)
	return nil
}
func (f *unreachablePathTags) EnsureTagInInventory(name string) error {
	return f.record(&f.ensured, name)
}
func (f *unreachablePathTags) AddTagToMachine(s, t string) error { return f.record(&f.added, s+"/"+t) }
func (f *unreachablePathTags) RemoveTagFromMachine(s, t string) error {
	return f.record(&f.removed, s+"/"+t)
}
func (f *unreachablePathTags) AddTagToHost(s, t string) error { return f.record(&f.added, s+"/"+t) }
func (f *unreachablePathTags) RemoveTagFromHost(s, t string) error {
	return f.record(&f.removed, s+"/"+t)
}

type fakeInventory struct {
	vms   map[string][]maintenance.Machine
	hosts map[string]maintenance.Machine
	errOn map[string]error
	calls int
}

func (f *fakeInventory) ListHostVMs(host string) ([]maintenance.Machine, error) {
	f.calls++
	if e, ok := f.errOn[host]; ok {
		return nil, e
	}
	return f.vms[host], nil
}
func (f *fakeInventory) ListAllVMs() ([]maintenance.Machine, error)       { return nil, nil }
func (f *fakeInventory) ResolveSystemIDByHostname(string) (string, error) { return "", nil }
func (f *fakeInventory) GetMachine(string) (maintenance.Machine, error) {
	return maintenance.Machine{}, nil
}
func (f *fakeInventory) GetHost(id string) (maintenance.Machine, error) {
	if f.hosts != nil {
		if h, ok := f.hosts[id]; ok {
			return h, nil
		}
	}
	// Default to a trusted driver so verdict tests are not gated by power type.
	return maintenance.Machine{SystemID: id, PowerType: "ipmi"}, nil
}
func (f *fakeInventory) GetVM(string) (maintenance.Machine, error) {
	return maintenance.Machine{}, nil
}
func (f *fakeInventory) GetVMHostForVM(string) (string, error) { return "", nil }

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := infrav1beta1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func healthyMachine() *clusterv1.Machine {
	return &clusterv1.Machine{Status: clusterv1.MachineStatus{Conditions: []metav1.Condition{
		{Type: clusterv1.MachineNodeHealthyCondition, Status: metav1.ConditionTrue, Reason: clusterv1.MachineNodeHealthyReason},
	}}}
}

func unreachableNodeMachine() *clusterv1.Machine {
	return &clusterv1.Machine{Status: clusterv1.MachineStatus{Conditions: []metav1.Condition{
		{Type: clusterv1.MachineNodeHealthyCondition, Status: metav1.ConditionFalse, Reason: "NodeNotHealthy"},
	}}}
}

func testHMC(client *fake.ClientBuilder, tags maintenance.TagService, inv maintenance.InventoryService) (*HMCMaintenanceReconciler, *HostMaintenanceService) {
	c := client.WithStatusSubresource(&infrav1beta1.MaasMachine{}).Build()
	r := &HMCMaintenanceReconciler{
		Client:                     c,
		Log:                        logr.Discard(),
		UnreachableHostGracePeriod: time.Minute,
		EvacuationTimeout:          time.Hour,
		UnreachableHostMinSamples:  1,
		UnreachableHostOffSamples:  1,
		// Tests evaluate back to back; the per-host throttle has its own test.
		unreachableHostEvalInterval: -1,
		Recorder:                    record.NewFakeRecorder(100),
		newTagService:               func(string) (maintenance.TagService, error) { return tags, nil },
	}
	// Single-shot policy by default so existing tests need one evaluation. The
	// sampling defaults are covered by their own tests.
	r.unreachableHostPolicy = func(context.Context, string) (maintenance.UnreachableHostPolicy, []string) {
		p := maintenance.DefaultUnreachableHostPolicy()
		// Tests without an explicit probe seam use the cached LXD signal and skip
		// the BMC gate; tests that exercise them opt in with a seam or a flag.
		p.LXD.HealthCheckMethod = maintenance.LXDCheckVMPowerState
		p.BMC.Enable = false
		return p, nil
	}
	// Peer LXD answers whenever the fake inventory lists the VM as on or off.
	r.peerLXDProbe = func(_ context.Context, vmSystemID string) (bool, error) {
		if fi, ok := inv.(*fakeInventory); ok {
			for _, list := range fi.vms {
				for _, vm := range list {
					if vm.SystemID == vmSystemID {
						return vm.PowerState == "on" || vm.PowerState == "off", nil
					}
				}
			}
		}
		return false, nil
	}
	return r, &HostMaintenanceService{client: c, namespace: "ns", tagService: tags, inventoryService: inv}
}

// ---- evaluateUnreachableHost ------------------------------------------------------

func TestEvaluateUnreachableHostHealthyNodeReturnsNoVerdict(t *testing.T) {
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns"}}
	tags := &unreachablePathTags{}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm), tags,
		&fakeInventory{vms: map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: "error"}}}})

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, healthyMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("healthy node must not produce a verdict: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("no tags expected, got %v", tags.added)
	}
}

// A visibly recovered local LXD signal must invalidate the verdict before the
// rack guard is consulted, so an unrelated rack read failure cannot preserve it.
func TestEvaluateUnreachableHostLocalRecoverySkipsRackGuard(t *testing.T) {
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns"}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	tags := &unreachablePathTags{}
	inv := &fakeInventory{
		vms:   map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: "on"}}},
		errOn: map[string]error{"otherhost": errors.New("rack read failed")},
	}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("local recovery must clear, not pend: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
}

func TestEvaluateUnreachableHostHoldsGracePeriod(t *testing.T) {
	sys := "host"
	now := time.Now().UTC().Add(-10 * time.Second).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostUnreachableSinceAnnotation: now}}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	mm.Spec.SystemID = &sys
	tags := &unreachablePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "error"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || !pending {
		t.Fatalf("inside the grace period it must pend: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing should be published during grace, got %v", tags.added)
	}
}

func TestEvaluateUnreachableHostPublishesAfterGrace(t *testing.T) {
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostUnreachableSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	tags := &unreachablePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "error"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("expected a verdict after the grace period: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
	found := false
	for _, a := range tags.added {
		if a == "host/"+maintenance.TagHostUnreachable {
			found = true
		}
	}
	if !found {
		t.Fatalf("host-unreachable tag not published, added=%v", tags.added)
	}
}

func TestEvaluateUnreachableHostRackGuardErrorKeepsGrace(t *testing.T) {
	sys := "host"
	now := time.Now().UTC().Add(-10 * time.Second).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostUnreachableSinceAnnotation: now}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	tags := &unreachablePathTags{}
	inv := &fakeInventory{
		vms:   map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: "error"}}},
		errOn: map[string]error{"otherhost": errors.New("rack read failed")},
	}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err == nil {
		t.Fatal("expected the rack read failure to surface")
	}
	if unreachable || !pending {
		t.Fatalf("a read failure is unknown, not a verdict: unreachable=%v pending=%v", unreachable, pending)
	}
}

func TestEvaluateUnreachableHostClearsWhenSignalsRecover(t *testing.T) {
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{
			HostUnreachableAnnotation:      "unreachable-op",
			HostUnreachableSinceAnnotation: old,
		}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	tags := &unreachablePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host": {{SystemID: "vm1", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm), tags, inv)

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("expected clear: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	removedUnreachable := false
	for _, x := range tags.removed {
		if x == "host/"+maintenance.TagHostUnreachable {
			removedUnreachable = true
		}
	}
	if !removedUnreachable {
		t.Fatalf("host-unreachable tag should have been removed, removed=%v", tags.removed)
	}
}

// ---- releaseSessionForUnreachableVerdict -----------------------------------------

func TestReleaseSessionForUnreachableVerdict(t *testing.T) {
	session := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: maintenance.SessionCMName, Namespace: "ns"},
		Data: map[string]string{
			"status":         string(maintenance.StatusActive),
			"currentHost":    "host",
			"opId":           "op-1",
			"activeSessions": "1",
			"startedAt":      time.Now().UTC().Format(time.RFC3339),
		},
	}
	tags := &unreachablePathTags{}
	r, _ := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(session), tags, &fakeInventory{})

	if err := r.releaseSessionForUnreachableVerdict(context.Background(), "ns", "host", logr.Discard()); err != nil {
		t.Fatalf("release: %v", err)
	}
	st, _, err := maintenance.LoadSession(context.Background(), r.Client, "ns")
	if err != nil {
		t.Fatal(err)
	}
	if st.Status != maintenance.StatusCompleted {
		t.Fatalf("session should be Completed, got %q", st.Status)
	}
	if len(tags.removed) == 0 {
		t.Fatal("expected session tags to be removed")
	}
}

// A session owned by a different host must be left untouched.
func TestReleaseSessionForUnreachableVerdictIgnoresOtherOwner(t *testing.T) {
	session := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: maintenance.SessionCMName, Namespace: "ns"},
		Data: map[string]string{
			"status":         string(maintenance.StatusActive),
			"currentHost":    "someone-else",
			"opId":           "op-2",
			"activeSessions": "1",
			"startedAt":      time.Now().UTC().Format(time.RFC3339),
		},
	}
	tags := &unreachablePathTags{}
	r, _ := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(session), tags, &fakeInventory{})

	if err := r.releaseSessionForUnreachableVerdict(context.Background(), "ns", "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	if len(tags.removed) != 0 {
		t.Fatalf("another owner's tags must not be touched: %v", tags.removed)
	}
}

// ---- LXD reachability probe ------------------------------------------------

// With the probe enabled, an unreachable LXD API is the LXD signal even when the
// cached VM power states still say "on" — which is exactly the case MAAS leaves
// behind when a host stops answering.
func TestEvaluateUnreachableHostProbeUnreachablePublishes(t *testing.T) {
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostUnreachableSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	tags := &unreachablePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}}, // stale cache
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	r.UnreachableHostLXDProbe = true
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return false, nil }

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("unreachable LXD should publish despite cached 'on': unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
}

// A reachable LXD API is positive evidence the host is alive, so the verdict is
// cleared even if the grace clock is running.
func TestEvaluateUnreachableHostProbeReachableClears(t *testing.T) {
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{
			HostUnreachableAnnotation:      "unreachable-op",
			HostUnreachableSinceAnnotation: old,
		}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	tags := &unreachablePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host": {{SystemID: "vm1", PowerState: "error"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm), tags, inv)
	r.UnreachableHostLXDProbe = true
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return true, nil }

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("reachable LXD must clear the verdict: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
}

// A probe that cannot be evaluated (credentials, unexpected status) is unknown,
// not evidence that the host is down.
func TestEvaluateUnreachableHostProbeErrorPends(t *testing.T) {
	sys := "host"
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	tags := &unreachablePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: "error"}}}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm), tags, inv)
	r.UnreachableHostLXDProbe = true
	r.lxdProbe = func(context.Context, string, string) (bool, error) {
		return false, errors.New("cannot read MAAS credentials")
	}

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err == nil {
		t.Fatal("a probe failure should surface")
	}
	if unreachable || !pending {
		t.Fatalf("an unevaluable probe must keep the host pending: unreachable=%v pending=%v", unreachable, pending)
	}
}

func TestPercentEncode(t *testing.T) {
	cases := map[string]string{
		"a b":        "a%20b",
		"a:b/c":      "a%3Ab%2Fc",
		"AZaz09-._~": "AZaz09-._~",
		"op=refresh": "op%3Drefresh",
	}
	for in, want := range cases {
		if got := percentEncode(in); got != want {
			t.Errorf("percentEncode(%q) = %q, want %q", in, got, want)
		}
	}
}

// ---- BMC probe -------------------------------------------------------------

// bmcVerdictFixture is a host whose node is unreachable, whose grace period has passed
// and whose LXD probe says unreachable, plus one other HCP host.
func bmcVerdictFixture(t *testing.T) (*HMCMaintenanceReconciler, *HostMaintenanceService, *infrav1beta1.MaasMachine, *unreachablePathTags) {
	t.Helper()
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostUnreachableSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	otherSys := "otherhost"
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &otherSys}}
	tags := &unreachablePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	r.UnreachableHostBMCProbe = true
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) { p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost })
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return false, nil }
	return r, svc, mm, tags
}

func addedTag(added []string, want string) bool {
	for _, a := range added {
		if a == want {
			return true
		}
	}
	return false
}

// With the BMC check on, its answer is taken as-is: "on" means the host is alive
// and the normal release path runs.
func TestEvaluateUnreachableHostBMCOnClears(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) { return bmcOn, nil }

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("BMC on must clear the verdict: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
	if got := mm.Annotations[UnreachableHostEvaluationAnnotation]; !strings.Contains(got, "clear: BMC reports on") {
		t.Fatalf("record must show the clear: %s", got)
	}
}

// bmc.enable: false is how a site where unreachable hosts still report "on" gets a verdict.
func TestEvaluateUnreachableHostBMCCheckOffIgnoresOn(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.UnreachableHostBMCProbe = false
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
		p.BMC.Enable = false
	})
	bmcCalls := 0
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) {
		if sys == "host" {
			bmcCalls++
		}
		return bmcOn, nil
	}

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("with the BMC check off the remaining checks must publish: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
	if bmcCalls != 0 {
		t.Fatalf("the host BMC must not be queried with the check off, calls=%d", bmcCalls)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostUnreachable) {
		t.Fatalf("host-unreachable not published: %v", tags.added)
	}
}

// A powered-off host is unreachable evidence on its own: the BMC answered, so the
// management path is healthy and the guard is not consulted.
func TestEvaluateUnreachableHostBMCPoweredOffPublishes(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	calls := 0
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { calls++; return bmcOff, nil }

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("a powered-off host should publish: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
	if calls != 1 {
		t.Fatalf("the BMC guard must not be consulted for a powered-off host, probe calls=%d", calls)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostUnreachable) {
		t.Fatalf("host-unreachable not published: %v", tags.added)
	}
	// The evaluator names the evidence in the HostUnreachable event; the condition is
	// written by reconcileUnreachableHost.
	if ev := drainEvents(r); !strings.Contains(ev, "BMC reports off") {
		t.Fatalf("the HostUnreachable event must name the powered-off evidence: %s", ev)
	}
}

// A guard host that is itself powered off still proves the management path works.
func TestEvaluateUnreachableHostBMCGuardSatisfiedByPoweredOffHost(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) {
		if sys == "otherhost" {
			return bmcOff, nil
		}
		return bmcUnreachable, nil
	}

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("an answering guard host should permit the verdict: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
}

// Every independent path down and the BMC guard met: publish.
func TestEvaluateUnreachableHostBMCUnreachableWithGuardPublishes(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) {
		if sys == "otherhost" {
			return bmcOn, nil
		}
		return bmcUnreachable, nil
	}

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("expected a verdict: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostUnreachable) {
		t.Fatalf("host-unreachable not published: %v", tags.added)
	}
	// The evaluator names the evidence in the HostUnreachable event; the condition is
	// written by reconcileUnreachableHost.
	if ev := drainEvents(r); !strings.Contains(ev, "BMC unreachable") {
		t.Fatalf("the HostUnreachable event must name the BMC evidence: %s", ev)
	}
}

// No other BMC answers either: the management network is the likelier fault, so
// a single-host verdict must not be published.
func TestEvaluateUnreachableHostBMCGuardNotMetWithholdsVerdict(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcUnreachable, nil }

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("a failed BMC guard must withhold the verdict: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if addedTag(tags.added, "host/"+maintenance.TagHostUnreachable) {
		t.Fatalf("host-unreachable must not be published: %v", tags.added)
	}
}

// A power query that cannot be evaluated proves nothing: stay pending.
func TestEvaluateUnreachableHostBMCUnknownPends(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) {
		return bmcUnknown, errors.New("MAAS unreachable while querying power state")
	}

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err == nil || unreachable || !pending {
		t.Fatalf("an unknown BMC result must pend with an error: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published while unknown: %v", tags.added)
	}
}

// The guard's own read failure is unknown too, not a passed or failed guard.
func TestEvaluateUnreachableHostBMCGuardErrorPends(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) {
		if sys == "otherhost" {
			return bmcUnknown, errors.New("timeout")
		}
		return bmcUnreachable, nil
	}

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err == nil || unreachable || !pending {
		t.Fatalf("a guard read failure must pend: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published while unknown: %v", tags.added)
	}
}

// Enabling the BMC method turns the live LXD probe on: a reachable LXD API
// clears the verdict before the BMC is even asked.
func TestEvaluateUnreachableHostBMCModeUsesLiveLXDProbe(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) { p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost })
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return true, nil }
	bmcCalls := 0
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { bmcCalls++; return bmcUnreachable, nil }

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("a reachable LXD API must clear: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if bmcCalls != 0 {
		t.Fatalf("BMC must not be queried once LXD answers, got %d calls", bmcCalls)
	}
}

// With the verdict disabled, the gates still run and are recorded (dry run), but
// nothing is published and a host that would have been declared unreachable is held
// pending instead of being released.
func TestEvaluateUnreachableHostDisabledIsDryRun(t *testing.T) {
	sys := "host"
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	otherSys := "otherhost"
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &otherSys}}
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm.Annotations = map[string]string{UnreachableHostEvaluationAnnotation: `{"since":"` + old + `"}`}
	tags := &unreachablePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	probes := 0
	r.UnreachableHostBMCProbe = true
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) { p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost })
	r.lxdProbe = func(context.Context, string, string) (bool, error) { probes++; return false, nil }
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { probes++; return bmcOff, nil }
	r.UnreachableHostVerdictDisabled = true

	unreachable, pending, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || !pending || opID != "" {
		t.Fatalf("disabled verdict must withhold, not publish: unreachable=%v pending=%v opID=%q err=%v", unreachable, pending, opID, err)
	}
	if probes != 2 {
		t.Fatalf("gates must still run in a dry run, probes=%d", probes)
	}
	if len(tags.added) != 0 || len(tags.ensured) != 0 {
		t.Fatalf("nothing may be published: added=%v ensured=%v", tags.added, tags.ensured)
	}
	if got := mm.Annotations[HostUnreachableAnnotation]; got != "" {
		t.Fatalf("no opID may be recorded, got %q", got)
	}
	if got := mm.Annotations[HostUnreachableSinceAnnotation]; got != "" {
		t.Fatalf("a dry run must not persist the grace clock, got %q", got)
	}
	record := mm.Annotations[UnreachableHostEvaluationAnnotation]
	if !strings.Contains(record, `"outcome":"would-publish (disabled)"`) {
		t.Fatalf("evaluation record must explain the withhold: %s", record)
	}
}

// The policy ConfigMap can disable the verdict without the flag.
func TestEvaluateUnreachableHostPolicyDisabledIsDryRun(t *testing.T) {
	sys := "host"
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	otherSys := "otherhost"
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &otherSys}}
	tags := &unreachablePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	r.UnreachableHostBMCProbe = true
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return false, nil }
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOff, nil }
	r.unreachableHostPolicy = func(context.Context, string) (maintenance.UnreachableHostPolicy, []string) {
		p := maintenance.DefaultUnreachableHostPolicy()
		p.DryRun = true
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
		return p, nil
	}

	unreachable, pending, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || !pending || opID != "" {
		t.Fatalf("policy disabled must withhold: unreachable=%v pending=%v opID=%q err=%v", unreachable, pending, opID, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
}

// ---- policy gates: power type, samples -----------------------------------

func unreachableHostPolicyWith(mutate func(*maintenance.UnreachableHostPolicy)) func(context.Context, string) (maintenance.UnreachableHostPolicy, []string) {
	return func(context.Context, string) (maintenance.UnreachableHostPolicy, []string) {
		p := maintenance.DefaultUnreachableHostPolicy()
		mutate(&p)
		return p, nil
	}
}

func verdictFixtureWith(t *testing.T, inv *fakeInventory) (*HMCMaintenanceReconciler, *HostMaintenanceService, *infrav1beta1.MaasMachine, *unreachablePathTags) {
	t.Helper()
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostUnreachableSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	otherSys := "otherhost"
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &otherSys}}
	tags := &unreachablePathTags{}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	r.UnreachableHostBMCProbe = true
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) { p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost })
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return false, nil }
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOff, nil }
	return r, svc, mm, tags
}

func trustedInventory() *fakeInventory {
	return &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
}

// skip decides without a BMC when the customer opts in.
func TestEvaluateUnreachableHostUntrustedPowerTypeSkipPublishes(t *testing.T) {
	inv := trustedInventory()
	inv.hosts = map[string]maintenance.Machine{"host": {SystemID: "host", PowerType: "webhook"}}
	r, svc, mm, tags := verdictFixtureWith(t, inv)
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
	})
	bmcCalls := 0
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { bmcCalls++; return bmcOff, nil }

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("skip should allow the verdict: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
	if bmcCalls != 0 {
		t.Fatalf("skip must not query the BMC, calls=%d", bmcCalls)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostUnreachable) {
		t.Fatalf("host-unreachable not published: %v", tags.added)
	}
}

// A single "off" is not enough: consecutive readings are required.
func TestEvaluateUnreachableHostOffSamples(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.UnreachableHostOffSamples = 2
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
	})

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || !pending {
		t.Fatalf("first off sample must pend: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if got := mm.Annotations[UnreachableHostEvaluationAnnotation]; !strings.Contains(got, "BMC off samples") {
		t.Fatalf("record must show the sample shortfall: %s", got)
	}

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("second consecutive off must publish: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
}

// The sample count requires agreeing evaluations, not just elapsed time.
func TestEvaluateUnreachableHostGraceMinSamples(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.UnreachableHostMinSamples = 2
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
	})

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || !pending {
		t.Fatalf("first agreeing sample must pend: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("second agreeing sample must publish: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
}

// A "on" reading resets the off-sample counter.
func TestEvaluateUnreachableHostOffSamplesResetOnOn(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.UnreachableHostOffSamples = 2
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
	})

	if _, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard()); err != nil || !pending {
		t.Fatalf("first off sample must pend")
	}
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOn, nil }
	r.UnreachableHostOffSamples = 2
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
	})
	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("BMC on must clear, not pend: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
}

// The Machine controller owns NodeHealthy, so a missing condition is silence, not
// evidence either way: the verdict is held until the condition exists.
func TestEvaluateUnreachableHostMissingNodeConditionHolds(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOff, nil }

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, &clusterv1.Machine{}, svc, "host", logr.Discard())
	if err != nil || unreachable || !pending {
		t.Fatalf("missing condition must hold the verdict: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
	if got := mm.Annotations[UnreachableHostEvaluationAnnotation]; !strings.Contains(got, "pending: node condition missing") {
		t.Fatalf("record must show the hold: %s", got)
	}
}

// ---- policy gates: lxd, guards, opt-out, interval ------------------------

func strPtr(s string) *string { return &s }

// lxd.enable: false removes the gate; its probe must not run.
func TestEvaluateUnreachableHostLXDDisabled(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) { p.LXD.Enable = false })
	lxdCalls := 0
	r.lxdProbe = func(context.Context, string, string) (bool, error) { lxdCalls++; return true, nil }

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("LXD-disabled host should publish on the remaining gates: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
	if lxdCalls != 0 {
		t.Fatalf("the LXD probe must not run when the gate is disabled, calls=%d", lxdCalls)
	}
	if got := mm.Annotations[UnreachableHostEvaluationAnnotation]; !strings.Contains(got, `"lxd":"disabled"`) {
		t.Fatalf("record must show the gate was disabled: %s", got)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostUnreachable) {
		t.Fatalf("host-unreachable not published: %v", tags.added)
	}
}

// lxd.source=cached uses the VM power states and never calls the probe.
func TestEvaluateUnreachableHostLXDCachedSource(t *testing.T) {
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "error"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc, mm, _ := verdictFixtureWith(t, inv)
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckVMPowerState
		p.BMC.Enable = false
	})
	lxdCalls := 0
	r.lxdProbe = func(context.Context, string, string) (bool, error) { lxdCalls++; return false, nil }

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("cached unreachable signal should publish: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
	if lxdCalls != 0 {
		t.Fatalf("cached source must not probe, calls=%d", lxdCalls)
	}
}

// guards.rack.enabled=false removes the rack guard entirely.
func TestEvaluateUnreachableHostRackGuardDisabled(t *testing.T) {
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: "on"}}}}
	r, svc, mm, tags := verdictFixtureWith(t, inv)
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
		p.LXD.PeerLXD = false
	})

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("disabled rack guard should not block: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostUnreachable) {
		t.Fatalf("host-unreachable not published: %v", tags.added)
	}
}

// An unreachable BMC counts only when another host's BMC answers.
func TestEvaluateUnreachableHostBMCUnreachableNeedsPeer(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcUnreachable, nil }

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("no peer BMC answering must clear: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
}

// The peer LXD check asks the peer live; a peer whose stored VM state still says
// "on" but whose LXD does not answer does not satisfy it.
func TestEvaluateUnreachableHostPeerLXDLiveProbe(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	asked := []string{}
	r.peerLXDProbe = func(_ context.Context, vm string) (bool, error) {
		asked = append(asked, vm)
		return false, nil
	}

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("a peer that does not answer live must fail the guard: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if len(asked) != 1 || asked[0] != "vm2" {
		t.Fatalf("expected one live query on the peer's VM, got %v", asked)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
}

// A peer probe error is unknown, not a failed guard.
func TestEvaluateUnreachableHostPeerLXDProbeErrorPends(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.peerLXDProbe = func(context.Context, string) (bool, error) { return false, errors.New("MAAS timeout") }

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err == nil || unreachable || !pending {
		t.Fatalf("a peer probe error must hold pending: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
}

// A power driver without a power query skips the BMC check instead of reading
// its errors as an unreachable BMC.
func TestEvaluateUnreachableHostNonQueryablePowerTypeSkips(t *testing.T) {
	inv := trustedInventory()
	inv.hosts = map[string]maintenance.Machine{"host": {SystemID: "host", PowerType: "manual"}}
	r, svc, mm, _ := verdictFixtureWith(t, inv)
	hostCalls := 0
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) {
		if sys == "host" {
			hostCalls++
		}
		return bmcUnreachable, nil
	}

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("a manual-power host must be decided on the other checks: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
	if hostCalls != 0 {
		t.Fatalf("the power query must not run for a driver without one, calls=%d", hostCalls)
	}
	if got := mm.Annotations[UnreachableHostEvaluationAnnotation]; !strings.Contains(got, "not-applicable") {
		t.Fatalf("record must show the BMC check was skipped: %s", got)
	}
}

// Scope=pool compares only peers in the same resource pool.
func TestEvaluateUnreachableHostRackGuardScopePool(t *testing.T) {
	inv := trustedInventory()
	r, svc, mm, _ := verdictFixtureWith(t, inv)
	mm.Spec.ResourcePool = strPtr("pool-a")
	// The fixture's "other" host has no pool: with scope=pool it is excluded.
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) { p.ComparePeersIn = "pool" })

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("a peer outside the pool must fail the guard, not pend: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}

}

// A guard needs at least one answering peer.
func TestEvaluateUnreachableHostGuardRequiresPeer(t *testing.T) {
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host": {{SystemID: "vm1", PowerState: "on"}},
	}}
	r, svc, mm, _ := verdictFixtureWith(t, inv)

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending {
		t.Fatalf("no answering peer must fail the guard: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
}

// Per-host opt-out: nothing is evaluated and nothing is recorded.
func TestEvaluateUnreachableHostPerHostOptOut(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	mm.Annotations[UnreachableHostVerdictAnnotation] = "disabled"
	probes := 0
	r.lxdProbe = func(context.Context, string, string) (bool, error) { probes++; return false, nil }
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { probes++; return bmcOff, nil }

	unreachable, pending, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || pending || opID != "" {
		t.Fatalf("opt-out must do nothing: unreachable=%v pending=%v opID=%q err=%v", unreachable, pending, opID, err)
	}
	if probes != 0 {
		t.Fatalf("opt-out must not probe, calls=%d", probes)
	}
	if len(tags.added) != 0 {
		t.Fatalf("opt-out must not publish: %v", tags.added)
	}
	if _, ok := mm.Annotations[UnreachableHostEvaluationAnnotation]; ok {
		t.Fatal("opt-out must not record an evaluation")
	}
}

// The evaluation cadence is fixed, not customer policy.
func TestUnreachableHostCheckInterval(t *testing.T) {
	r := &HMCMaintenanceReconciler{Log: logr.Discard()}
	if got := r.checkInterval(); got != maintenance.UnreachableHostCheckInterval {
		t.Fatalf("checkInterval = %v, want %v", got, maintenance.UnreachableHostCheckInterval)
	}
}

// guardPeers filters by scope and caps the sample deterministically.
func TestGuardPeers(t *testing.T) {
	host := func(name, sys, pool, zone string) infrav1beta1.MaasMachine {
		return infrav1beta1.MaasMachine{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: infrav1beta1.MaasMachineSpec{
				SystemID:      strPtr(sys),
				ResourcePool:  strPtr(pool),
				FailureDomain: strPtr(zone),
			},
		}
	}
	vm := infrav1beta1.MaasMachine{
		ObjectMeta: metav1.ObjectMeta{Name: "vm"},
		Spec:       infrav1beta1.MaasMachineSpec{SystemID: strPtr("vm1"), Parent: strPtr("a")},
	}
	items := []infrav1beta1.MaasMachine{
		host("c", "c1", "pool-a", "az1"),
		host("a", "a1", "pool-a", "az1"),
		host("b", "b1", "pool-b", "az2"),
		host("d", "d1", "pool-a", "az1"),
		vm,
	}
	current := func(pool, zone string) GuardOptions {
		return GuardOptions{Scope: "pool", MinPeers: 1, MaxPeers: 10, Pool: pool, Zone: zone}
	}

	if got := guardPeers(items, "current", current("pool-a", "az1")); len(got) != 3 {
		t.Fatalf("pool scope should keep 3 peers, got %d", len(got))
	}
	zoneOpts := GuardOptions{Scope: "zone", MinPeers: 1, MaxPeers: 10, Zone: "az2"}
	if got := guardPeers(items, "current", zoneOpts); len(got) != 1 || got[0].Name != "b" {
		t.Fatalf("zone scope should keep only b, got %v", names(got))
	}
	capped := GuardOptions{Scope: "any", MinPeers: 1, MaxPeers: 2}
	if got := guardPeers(items, "current", capped); len(got) != 2 || got[0].Name != "a" || got[1].Name != "b" {
		t.Fatalf("cap should keep the first two by name, got %v", names(got))
	}
}

func names(ms []*infrav1beta1.MaasMachine) []string {
	out := make([]string, 0, len(ms))
	for _, m := range ms {
		out = append(out, m.Name)
	}
	return out
}

func drainEvents(r *HMCMaintenanceReconciler) string {
	fr, ok := r.Recorder.(*record.FakeRecorder)
	if !ok {
		return ""
	}
	var out []string
	for {
		select {
		case e := <-fr.Events:
			out = append(out, e)
		default:
			return strings.Join(out, "\n")
		}
	}
}

// A pending evaluation is not repeated within the check interval, so writing the
// record (which re-enqueues the host) does not turn back-to-back reconciles into
// consecutive samples.
func TestEvaluateUnreachableHostThrottlesWithinInterval(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.unreachableHostEvalInterval = time.Hour
	r.UnreachableHostMinSamples = 3
	probes := 0
	r.lxdProbe = func(context.Context, string, string) (bool, error) { probes++; return false, nil }

	if _, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard()); err != nil || !pending {
		t.Fatalf("first evaluation must pend: err=%v", err)
	}
	first := mm.Annotations[UnreachableHostEvaluationAnnotation]
	for i := 0; i < 3; i++ {
		if _, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard()); err != nil || !pending {
			t.Fatalf("throttled evaluation must stay pending: err=%v", err)
		}
	}
	if probes != 1 {
		t.Fatalf("throttled evaluations must not probe again, probes=%d", probes)
	}
	if got := mm.Annotations[UnreachableHostEvaluationAnnotation]; got != first {
		t.Fatalf("throttled evaluations must not rewrite the record:\n%s\n%s", first, got)
	}
}

// Sample counters stop growing once satisfied, so unchanged evidence keeps the
// record stable.
func TestEvaluateUnreachableHostSampleCountersAreCapped(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.UnreachableHostMinSamples = 2
	r.UnreachableHostGracePeriod = time.Hour
	for i := 0; i < 5; i++ {
		if _, _, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard()); err != nil {
			t.Fatal(err)
		}
	}
	if got := previousEvaluation(mm); got.GraceSamples != 2 {
		t.Fatalf("grace samples = %d, want capped at 2", got.GraceSamples)
	}
}

// With publication disabled, an existing verdict is neither published nor
// cleared: recovering evidence must not strip leave-allocated protection.
func TestEvaluateUnreachableHostDryRunKeepsExistingVerdict(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	mm.Annotations[HostUnreachableAnnotation] = "op-existing"
	r.unreachableHostPolicy = unreachableHostPolicyWith(func(p *maintenance.UnreachableHostPolicy) { p.DryRun = true })

	unreachable, pending, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, healthyMachine(), svc, "host", logr.Discard())
	if err != nil || unreachable || !pending {
		t.Fatalf("dry run must hold an existing verdict pending: unreachable=%v pending=%v err=%v", unreachable, pending, err)
	}
	if mm.Annotations[HostUnreachableAnnotation] != "op-existing" {
		t.Fatal("dry run must not clear the existing verdict")
	}
	if len(tags.removed) != 0 {
		t.Fatalf("dry run must not remove tags: %v", tags.removed)
	}
	if got := mm.Annotations[UnreachableHostEvaluationAnnotation]; !strings.Contains(got, "held: node healthy") {
		t.Fatalf("record must show the hold: %s", got)
	}
}

// A published verdict is re-checked once per interval, not on every reconcile:
// in the lab the record write re-enqueued the host and the unreachable host was probed
// every ~6s for 35 minutes.
func TestEvaluateUnreachableHostThrottlesAfterPublish(t *testing.T) {
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostUnreachableSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	tags := &unreachablePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	r.UnreachableHostLXDProbe = true
	probes := 0
	r.lxdProbe = func(context.Context, string, string) (bool, error) { probes++; return false, nil }

	unreachable, _, opID, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !unreachable || opID == "" {
		t.Fatalf("first evaluation must publish: unreachable=%v opID=%q err=%v", unreachable, opID, err)
	}
	record := mm.Annotations[UnreachableHostEvaluationAnnotation]
	r.unreachableHostEvalInterval = time.Hour
	for i := 0; i < 3; i++ {
		d, p, gotOp, since, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard())
		if err != nil || !d || p || gotOp != opID || since.IsZero() {
			t.Fatalf("throttled evaluation must keep the published verdict: unreachable=%v pending=%v op=%q since=%v err=%v", d, p, gotOp, since, err)
		}
	}
	if probes != 1 {
		t.Fatalf("a published host must not be probed again within the interval, probes=%d", probes)
	}
	if got := mm.Annotations[UnreachableHostEvaluationAnnotation]; got != record {
		t.Fatalf("throttled evaluations must not rewrite the record:\n%s\n%s", record, got)
	}

	// Once the interval has passed the verdict is re-checked.
	r.unreachableHostEvalInterval = -1
	if d, _, _, _, err := r.evaluateUnreachableHost(context.Background(), mm, unreachableNodeMachine(), svc, "host", logr.Discard()); err != nil || !d {
		t.Fatalf("re-check must keep the verdict while the signals hold: unreachable=%v err=%v", d, err)
	}
	if probes != 2 {
		t.Fatalf("the re-check after the interval must probe, probes=%d", probes)
	}
}
