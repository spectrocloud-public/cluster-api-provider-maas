package controllers

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	conditions "sigs.k8s.io/cluster-api/util/conditions/deprecated/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

// ---- fakes -----------------------------------------------------------------

type outOfServicePathTags struct {
	ensured []string
	added   []string
	removed []string
	err     error
	// failOn fails only writes whose value ends with it.
	failOn string
}

func (f *outOfServicePathTags) record(dst *[]string, v string) error {
	if f.err != nil {
		return f.err
	}
	if f.failOn != "" && strings.HasSuffix(v, f.failOn) {
		return errors.New("MAAS 503")
	}
	*dst = append(*dst, v)
	return nil
}
func (f *outOfServicePathTags) EnsureTagInInventory(name string) error {
	return f.record(&f.ensured, name)
}
func (f *outOfServicePathTags) AddTagToMachine(s, t string) error { return f.record(&f.added, s+"/"+t) }
func (f *outOfServicePathTags) RemoveTagFromMachine(s, t string) error {
	return f.record(&f.removed, s+"/"+t)
}
func (f *outOfServicePathTags) AddTagToHost(s, t string) error { return f.record(&f.added, s+"/"+t) }
func (f *outOfServicePathTags) RemoveTagFromHost(s, t string) error {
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

func outOfServiceNodeMachine() *clusterv1.Machine {
	return &clusterv1.Machine{Status: clusterv1.MachineStatus{
		NodeRef: clusterv1.MachineNodeReference{Name: "host-node"},
		Conditions: []metav1.Condition{
			{Type: clusterv1.MachineNodeHealthyCondition, Status: metav1.ConditionFalse, Reason: "NodeNotHealthy"},
		}}}
}

func testHMC(client *fake.ClientBuilder, tags maintenance.TagService, inv maintenance.InventoryService) (*HMCMaintenanceReconciler, *HostMaintenanceService) {
	c := client.WithStatusSubresource(&infrav1beta1.MaasMachine{}).Build()
	r := &HMCMaintenanceReconciler{
		Client:                      c,
		Log:                         logr.Discard(),
		OutOfServiceHostGracePeriod: time.Minute,
		EvacuationTimeout:           time.Hour,
		OutOfServiceHostMinSamples:  1,
		OutOfServiceHostOffSamples:  1,
		// Tests evaluate back to back; the per-host throttle has its own test.
		outOfServiceHostEvalInterval: -1,
		Recorder:                     record.NewFakeRecorder(100),
		newTagService:                func(string) (maintenance.TagService, error) { return tags, nil },
	}
	// Single-shot policy by default so existing tests need one evaluation. The
	// sampling defaults are covered by their own tests.
	r.outOfServiceHostPolicy = func(context.Context, string) (maintenance.OutOfServiceHostPolicy, []string) {
		p := maintenance.DefaultOutOfServiceHostPolicy()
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

// ---- evaluateOutOfServiceHost ------------------------------------------------------

func TestEvaluateOutOfServiceHostHealthyNodeReturnsNoVerdict(t *testing.T) {
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns"}}
	tags := &outOfServicePathTags{}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm), tags,
		&fakeInventory{vms: map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: "error"}}}})

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, healthyMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("healthy node must not produce a verdict: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("no tags expected, got %v", tags.added)
	}
}

// A visibly recovered local LXD signal must invalidate the verdict before the
// rack guard is consulted, so an unrelated rack read failure cannot preserve it.
func TestEvaluateOutOfServiceHostLocalRecoverySkipsRackGuard(t *testing.T) {
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns"}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{
		vms:   map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: "on"}}},
		errOn: map[string]error{"otherhost": errors.New("rack read failed")},
	}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("local recovery must clear, not pend: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
}

func TestEvaluateOutOfServiceHostHoldsGracePeriod(t *testing.T) {
	sys := "host"
	now := time.Now().UTC().Add(-10 * time.Second).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostOutOfServiceSinceAnnotation: now}}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	mm.Spec.SystemID = &sys
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "error"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || !pending {
		t.Fatalf("inside the grace period it must pend: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing should be published during grace, got %v", tags.added)
	}
}

func TestEvaluateOutOfServiceHostPublishesAfterGrace(t *testing.T) {
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostOutOfServiceSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "error"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("expected a verdict after the grace period: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	found := false
	for _, a := range tags.added {
		if a == "host/"+maintenance.TagHostOutOfService {
			found = true
		}
	}
	if !found {
		t.Fatalf("host-out-of-service tag not published, added=%v", tags.added)
	}
}

func TestEvaluateOutOfServiceHostRackGuardErrorKeepsGrace(t *testing.T) {
	sys := "host"
	now := time.Now().UTC().Add(-10 * time.Second).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostOutOfServiceSinceAnnotation: now}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{
		vms:   map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: "error"}}},
		errOn: map[string]error{"otherhost": errors.New("rack read failed")},
	}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err == nil {
		t.Fatal("expected the rack read failure to surface")
	}
	if outOfService || !pending {
		t.Fatalf("a read failure is unknown, not a verdict: outOfService=%v pending=%v", outOfService, pending)
	}
}

func TestEvaluateOutOfServiceHostClearsWhenSignalsRecover(t *testing.T) {
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{
			HostOutOfServiceAnnotation:      "out-of-service-op",
			HostOutOfServiceSinceAnnotation: old,
		}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host": {{SystemID: "vm1", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm), tags, inv)

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("expected clear: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	removedOutOfService := false
	for _, x := range tags.removed {
		if x == "host/"+maintenance.TagHostOutOfService {
			removedOutOfService = true
		}
	}
	if !removedOutOfService {
		t.Fatalf("host-out-of-service tag should have been removed, removed=%v", tags.removed)
	}
}

// ---- releaseSessionForOutOfServiceVerdict -----------------------------------------

func TestReleaseSessionForOutOfServiceVerdict(t *testing.T) {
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
	tags := &outOfServicePathTags{}
	r, _ := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(session), tags, &fakeInventory{})

	if err := r.releaseSessionForOutOfServiceVerdict(context.Background(), "ns", "host", logr.Discard()); err != nil {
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
func TestReleaseSessionForOutOfServiceVerdictIgnoresOtherOwner(t *testing.T) {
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
	tags := &outOfServicePathTags{}
	r, _ := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(session), tags, &fakeInventory{})

	if err := r.releaseSessionForOutOfServiceVerdict(context.Background(), "ns", "host", logr.Discard()); err != nil {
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
func TestEvaluateOutOfServiceHostProbeUnreachablePublishes(t *testing.T) {
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostOutOfServiceSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}}, // stale cache
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	r.OutOfServiceHostLXDProbe = true
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return false, nil }

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("unreachable LXD should publish despite cached 'on': outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
}

// A reachable LXD API is positive evidence the host is alive, so the verdict is
// cleared even if the grace clock is running.
func TestEvaluateOutOfServiceHostProbeReachableClears(t *testing.T) {
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{
			HostOutOfServiceAnnotation:      "out-of-service-op",
			HostOutOfServiceSinceAnnotation: old,
		}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host": {{SystemID: "vm1", PowerState: "error"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm), tags, inv)
	r.OutOfServiceHostLXDProbe = true
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return true, nil }

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("reachable LXD must clear the verdict: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
}

// A probe that cannot be evaluated (credentials, unexpected status) is unknown,
// not evidence that the host is down.
func TestEvaluateOutOfServiceHostProbeErrorPends(t *testing.T) {
	sys := "host"
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: "error"}}}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm), tags, inv)
	r.OutOfServiceHostLXDProbe = true
	r.lxdProbe = func(context.Context, string, string) (bool, error) {
		return false, errors.New("cannot read MAAS credentials")
	}

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err == nil {
		t.Fatal("a probe failure should surface")
	}
	if outOfService || !pending {
		t.Fatalf("an unevaluable probe must keep the host pending: outOfService=%v pending=%v", outOfService, pending)
	}
}

// ---- BMC probe -------------------------------------------------------------

// bmcVerdictFixture is a host whose node is unhealthy, whose grace period has passed
// and whose LXD probe says unreachable, plus one other HCP host.
func bmcVerdictFixture(t *testing.T) (*HMCMaintenanceReconciler, *HostMaintenanceService, *infrav1beta1.MaasMachine, *outOfServicePathTags) {
	t.Helper()
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostOutOfServiceSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	otherSys := "otherhost"
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &otherSys}}
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	r.OutOfServiceHostBMCProbe = true
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) { p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost })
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
func TestEvaluateOutOfServiceHostBMCOnClears(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) { return bmcOn, nil }

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("BMC on must clear the verdict: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
	if got := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; !strings.Contains(got, "clear: BMC reports on") {
		t.Fatalf("record must show the clear: %s", got)
	}
}

// bmc.enable: false is how a site where out-of-service hosts still report "on" gets a verdict.
func TestEvaluateOutOfServiceHostBMCCheckOffIgnoresOn(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.OutOfServiceHostBMCProbe = false
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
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

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("with the BMC check off the remaining checks must publish: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	if bmcCalls != 0 {
		t.Fatalf("the host BMC must not be queried with the check off, calls=%d", bmcCalls)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service not published: %v", tags.added)
	}
}

// A powered-off host is out-of-service evidence on its own: the BMC answered, so the
// management path is healthy and the guard is not consulted.
func TestEvaluateOutOfServiceHostBMCPoweredOffPublishes(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	calls := 0
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { calls++; return bmcOff, nil }

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("a powered-off host should publish: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	if calls != 1 {
		t.Fatalf("the BMC guard must not be consulted for a powered-off host, probe calls=%d", calls)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service not published: %v", tags.added)
	}
	// The evaluator names the evidence in the HostOutOfService event; the condition is
	// written by reconcileOutOfServiceHost.
	if ev := drainEvents(r); !strings.Contains(ev, "BMC reports off") {
		t.Fatalf("the HostOutOfService event must name the powered-off evidence: %s", ev)
	}
}

// A guard host that is itself powered off still proves the management path works.
func TestEvaluateOutOfServiceHostBMCGuardSatisfiedByPoweredOffHost(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) {
		if sys == "otherhost" {
			return bmcOff, nil
		}
		return bmcUnreachable, nil
	}

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("an answering guard host should permit the verdict: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
}

// Every independent path down and the BMC guard met: publish.
func TestEvaluateOutOfServiceHostBMCUnreachableWithGuardPublishes(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) {
		if sys == "otherhost" {
			return bmcOn, nil
		}
		return bmcUnreachable, nil
	}

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("expected a verdict: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service not published: %v", tags.added)
	}
	// The evaluator names the evidence in the HostOutOfService event; the condition is
	// written by reconcileOutOfServiceHost.
	if ev := drainEvents(r); !strings.Contains(ev, "BMC unreachable") {
		t.Fatalf("the HostOutOfService event must name the BMC evidence: %s", ev)
	}
}

// A dead BMC (no answer within the timeout, or 504) counts as unreachable for
// the host itself, so the BMC guard decides, and the event says it did not answer.
func TestEvaluateOutOfServiceHostBMCNoAnswerWithGuardPublishes(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) {
		if sys == "otherhost" {
			return bmcOn, nil
		}
		return bmcUnknown, fmt.Errorf("%w within 30s: context deadline exceeded", errBMCNoAnswer)
	}

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("a BMC that does not answer, with the guard met, must publish: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service not published: %v", tags.added)
	}
	if ev := drainEvents(r); !strings.Contains(ev, "BMC did not answer while another host's BMC answered") {
		t.Fatalf("the HostOutOfService event must say the BMC did not answer: %s", ev)
	}
}

// The host's BMC does not answer and no peer BMC answers either: withhold.
func TestEvaluateOutOfServiceHostBMCNoAnswerGuardNotMetWithholds(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) {
		if sys == "otherhost" {
			return bmcUnreachable, nil
		}
		return bmcUnknown, fmt.Errorf("%w: power query returned 504", errBMCNoAnswer)
	}

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("a failed BMC guard must withhold the verdict: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service must not be published: %v", tags.added)
	}
}

// A peer BMC that does not answer proves nothing about the management network:
// the guard stays unknown and the host pends.
func TestEvaluateOutOfServiceHostPeerBMCNoAnswerPends(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) {
		return bmcUnknown, fmt.Errorf("%w within 30s: context deadline exceeded", errBMCNoAnswer)
	}

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err == nil || outOfService || !pending {
		t.Fatalf("a peer BMC that does not answer must keep the host pending: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service must not be published: %v", tags.added)
	}
}

// No other BMC answers either: the management network is the likelier fault, so
// a single-host verdict must not be published.
func TestEvaluateOutOfServiceHostBMCGuardNotMetWithholdsVerdict(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcUnreachable, nil }

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("a failed BMC guard must withhold the verdict: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service must not be published: %v", tags.added)
	}
}

// A power query that cannot be evaluated proves nothing: stay pending.
func TestEvaluateOutOfServiceHostBMCUnknownPends(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) {
		return bmcUnknown, errors.New("MAAS unreachable while querying power state")
	}

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err == nil || outOfService || !pending {
		t.Fatalf("an unknown BMC result must pend with an error: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published while unknown: %v", tags.added)
	}
}

// The guard's own read failure is unknown too, not a passed or failed guard.
func TestEvaluateOutOfServiceHostBMCGuardErrorPends(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(_ context.Context, _, sys string) (bmcState, error) {
		if sys == "otherhost" {
			return bmcUnknown, errors.New("timeout")
		}
		return bmcUnreachable, nil
	}

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err == nil || outOfService || !pending {
		t.Fatalf("a guard read failure must pend: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published while unknown: %v", tags.added)
	}
}

// Enabling the BMC method turns the live LXD probe on: a reachable LXD API
// clears the verdict before the BMC is even asked.
func TestEvaluateOutOfServiceHostBMCModeUsesLiveLXDProbe(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) { p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost })
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return true, nil }
	bmcCalls := 0
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { bmcCalls++; return bmcUnreachable, nil }

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("a reachable LXD API must clear: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if bmcCalls != 0 {
		t.Fatalf("BMC must not be queried once LXD answers, got %d calls", bmcCalls)
	}
}

// With the verdict disabled, the gates still run and are recorded (dry run), but
// nothing is published and a host that would have been declared out of service is held
// pending instead of being released.
func TestEvaluateOutOfServiceHostDisabledIsDryRun(t *testing.T) {
	sys := "host"
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	otherSys := "otherhost"
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &otherSys}}
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm.Annotations = map[string]string{OutOfServiceHostEvaluationAnnotation: `{"since":"` + old + `"}`}
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	probes := 0
	r.OutOfServiceHostBMCProbe = true
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) { p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost })
	r.lxdProbe = func(context.Context, string, string) (bool, error) { probes++; return false, nil }
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { probes++; return bmcOff, nil }
	r.OutOfServiceHostVerdictDisabled = true

	outOfService, pending, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || !pending || opID != "" {
		t.Fatalf("disabled verdict must withhold, not publish: outOfService=%v pending=%v opID=%q err=%v", outOfService, pending, opID, err)
	}
	if probes != 2 {
		t.Fatalf("gates must still run in a dry run, probes=%d", probes)
	}
	if len(tags.added) != 0 || len(tags.ensured) != 0 {
		t.Fatalf("nothing may be published: added=%v ensured=%v", tags.added, tags.ensured)
	}
	if got := mm.Annotations[HostOutOfServiceAnnotation]; got != "" {
		t.Fatalf("no opID may be recorded, got %q", got)
	}
	if got := mm.Annotations[HostOutOfServiceSinceAnnotation]; got != "" {
		t.Fatalf("a dry run must not persist the grace clock, got %q", got)
	}
	record := mm.Annotations[OutOfServiceHostEvaluationAnnotation]
	if !strings.Contains(record, `"outcome":"would-publish (disabled)"`) {
		t.Fatalf("evaluation record must explain the withhold: %s", record)
	}
}

// The policy ConfigMap can disable the verdict without the flag.
func TestEvaluateOutOfServiceHostPolicyDisabledIsDryRun(t *testing.T) {
	sys := "host"
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	otherSys := "otherhost"
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &otherSys}}
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	r.OutOfServiceHostBMCProbe = true
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return false, nil }
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOff, nil }
	r.outOfServiceHostPolicy = func(context.Context, string) (maintenance.OutOfServiceHostPolicy, []string) {
		p := maintenance.DefaultOutOfServiceHostPolicy()
		p.DryRun = true
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
		return p, nil
	}

	outOfService, pending, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || !pending || opID != "" {
		t.Fatalf("policy disabled must withhold: outOfService=%v pending=%v opID=%q err=%v", outOfService, pending, opID, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
}

// ---- policy gates: power type, samples -----------------------------------

func outOfServiceHostPolicyWith(mutate func(*maintenance.OutOfServiceHostPolicy)) func(context.Context, string) (maintenance.OutOfServiceHostPolicy, []string) {
	return func(context.Context, string) (maintenance.OutOfServiceHostPolicy, []string) {
		p := maintenance.DefaultOutOfServiceHostPolicy()
		mutate(&p)
		return p, nil
	}
}

func verdictFixtureWith(t *testing.T, inv *fakeInventory) (*HMCMaintenanceReconciler, *HostMaintenanceService, *infrav1beta1.MaasMachine, *outOfServicePathTags) {
	t.Helper()
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostOutOfServiceSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	otherSys := "otherhost"
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &otherSys}}
	tags := &outOfServicePathTags{}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	r.OutOfServiceHostBMCProbe = true
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) { p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost })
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
func TestEvaluateOutOfServiceHostUntrustedPowerTypeSkipPublishes(t *testing.T) {
	inv := trustedInventory()
	inv.hosts = map[string]maintenance.Machine{"host": {SystemID: "host", PowerType: "webhook"}}
	r, svc, mm, tags := verdictFixtureWith(t, inv)
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
	})
	bmcCalls := 0
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { bmcCalls++; return bmcOff, nil }

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("skip should allow the verdict: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	if bmcCalls != 0 {
		t.Fatalf("skip must not query the BMC, calls=%d", bmcCalls)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service not published: %v", tags.added)
	}
}

// A single "off" is not enough: consecutive readings are required.
func TestEvaluateOutOfServiceHostOffSamples(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.OutOfServiceHostOffSamples = 2
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
	})

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || !pending {
		t.Fatalf("first off sample must pend: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if got := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; !strings.Contains(got, "BMC off samples") {
		t.Fatalf("record must show the sample shortfall: %s", got)
	}

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("second consecutive off must publish: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
}

// The sample count requires agreeing evaluations, not just elapsed time.
func TestEvaluateOutOfServiceHostGraceMinSamples(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.OutOfServiceHostMinSamples = 2
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
	})

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || !pending {
		t.Fatalf("first agreeing sample must pend: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("second agreeing sample must publish: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
}

// A "on" reading resets the off-sample counter.
func TestEvaluateOutOfServiceHostOffSamplesResetOnOn(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.OutOfServiceHostOffSamples = 2
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
	})

	if _, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil || !pending {
		t.Fatalf("first off sample must pend")
	}
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOn, nil }
	r.OutOfServiceHostOffSamples = 2
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
	})
	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("BMC on must clear, not pend: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
}

// The Machine controller owns NodeHealthy, so a missing condition is silence, not
// evidence either way: the verdict is held until the condition exists.
func TestEvaluateOutOfServiceHostMissingNodeConditionHolds(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOff, nil }

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, &clusterv1.Machine{}, svc, "host", logr.Discard())
	if err != nil || outOfService || !pending {
		t.Fatalf("missing condition must hold the verdict: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
	if got := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; !strings.Contains(got, "pending: node condition missing") {
		t.Fatalf("record must show the hold: %s", got)
	}
}

// A Machine whose Node never joined (still deploying, or failed to) has no
// workloads to fence: the verdict clears so the normal release path runs,
// instead of holding on a NodeHealthy that only says "no providerID yet".
func TestEvaluateOutOfServiceHostNodeNeverJoinedClears(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	delete(mm.Annotations, HostOutOfServiceSinceAnnotation)
	delete(mm.Annotations, HostOutOfServiceAnnotation)
	deploying := &clusterv1.Machine{Status: clusterv1.MachineStatus{Conditions: []metav1.Condition{
		{Type: clusterv1.MachineNodeHealthyCondition, Status: metav1.ConditionUnknown, Reason: "InspectionFailed"},
	}}}

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, deploying, svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("a Machine whose Node never joined must clear: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
	if got := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; !strings.Contains(got, "clear: node never joined") {
		t.Fatalf("record must show why it cleared: %s", got)
	}
}

// Once a verdict has started, a Machine without a Node is never cleared by the
// never-joined rule: the evaluation keeps going on its other evidence.
func TestEvaluateOutOfServiceHostNodeNeverJoinedDoesNotClearStartedVerdict(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	if mm.Annotations[HostOutOfServiceSinceAnnotation] == "" {
		mm.Annotations[HostOutOfServiceSinceAnnotation] = time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	}
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOff, nil }
	noNode := &clusterv1.Machine{Status: clusterv1.MachineStatus{Conditions: []metav1.Condition{
		{Type: clusterv1.MachineNodeHealthyCondition, Status: metav1.ConditionFalse, Reason: "NodeNotHealthy"},
	}}}

	_, _, _, _, _ = r.evaluateOutOfServiceHost(context.Background(), mm, noNode, svc, "host", logr.Discard())
	if got := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; strings.Contains(got, "node never joined") {
		t.Fatalf("a started verdict must not be cleared by the never-joined rule: %s", got)
	}
}

// ---- policy gates: lxd, guards, opt-out, interval ------------------------

func strPtr(s string) *string { return &s }

// lxd.enable: false removes the gate; its probe must not run.
func TestEvaluateOutOfServiceHostLXDDisabled(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) { p.LXD.Enable = false })
	lxdCalls := 0
	r.lxdProbe = func(context.Context, string, string) (bool, error) { lxdCalls++; return true, nil }

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("LXD-disabled host should publish on the remaining gates: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	if lxdCalls != 0 {
		t.Fatalf("the LXD probe must not run when the gate is disabled, calls=%d", lxdCalls)
	}
	if got := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; !strings.Contains(got, `"lxd":"disabled"`) {
		t.Fatalf("record must show the gate was disabled: %s", got)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service not published: %v", tags.added)
	}
}

// lxd.source=cached uses the VM power states and never calls the probe.
func TestEvaluateOutOfServiceHostLXDCachedSource(t *testing.T) {
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "error"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc, mm, _ := verdictFixtureWith(t, inv)
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckVMPowerState
		p.BMC.Enable = false
	})
	lxdCalls := 0
	r.lxdProbe = func(context.Context, string, string) (bool, error) { lxdCalls++; return false, nil }

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("cached unreachable signal should publish: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	if lxdCalls != 0 {
		t.Fatalf("cached source must not probe, calls=%d", lxdCalls)
	}
}

// guards.rack.enabled=false removes the rack guard entirely.
func TestEvaluateOutOfServiceHostRackGuardDisabled(t *testing.T) {
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: "on"}}}}
	r, svc, mm, tags := verdictFixtureWith(t, inv)
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
		p.LXD.PeerLXD = false
	})

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("disabled rack guard should not block: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	if !addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service not published: %v", tags.added)
	}
}

// An unreachable BMC counts only when another host's BMC answers.
func TestEvaluateOutOfServiceHostBMCUnreachableNeedsPeer(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcUnreachable, nil }

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("no peer BMC answering must clear: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
}

// The peer LXD check asks the peer live; a peer whose stored VM state still says
// "on" but whose LXD does not answer does not satisfy it.
func TestEvaluateOutOfServiceHostPeerLXDLiveProbe(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	asked := []string{}
	r.peerLXDProbe = func(_ context.Context, vm string) (bool, error) {
		asked = append(asked, vm)
		return false, nil
	}

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("a peer that does not answer live must fail the guard: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if len(asked) != 1 || asked[0] != "vm2" {
		t.Fatalf("expected one live query on the peer's VM, got %v", asked)
	}
	if len(tags.added) != 0 {
		t.Fatalf("nothing may be published: %v", tags.added)
	}
}

// A peer probe error is unknown, not a failed guard.
func TestEvaluateOutOfServiceHostPeerLXDProbeErrorPends(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.peerLXDProbe = func(context.Context, string) (bool, error) { return false, errors.New("MAAS timeout") }

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err == nil || outOfService || !pending {
		t.Fatalf("a peer probe error must hold pending: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
}

// A power driver without a power query skips the BMC check instead of reading
// its errors as an unreachable BMC.
func TestEvaluateOutOfServiceHostNonQueryablePowerTypeSkips(t *testing.T) {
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

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("a manual-power host must be decided on the other checks: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	if hostCalls != 0 {
		t.Fatalf("the power query must not run for a driver without one, calls=%d", hostCalls)
	}
	if got := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; !strings.Contains(got, "not-applicable") {
		t.Fatalf("record must show the BMC check was skipped: %s", got)
	}
}

// Scope=pool compares only peers in the same resource pool.
func TestEvaluateOutOfServiceHostRackGuardScopePool(t *testing.T) {
	inv := trustedInventory()
	r, svc, mm, _ := verdictFixtureWith(t, inv)
	mm.Spec.ResourcePool = strPtr("pool-a")
	// The fixture's "other" host has no pool: with scope=pool it is excluded.
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) { p.ComparePeersIn = "pool" })

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("a peer outside the pool must fail the guard, not pend: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}

}

// A guard needs at least one answering peer.
func TestEvaluateOutOfServiceHostGuardRequiresPeer(t *testing.T) {
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host": {{SystemID: "vm1", PowerState: "on"}},
	}}
	r, svc, mm, _ := verdictFixtureWith(t, inv)

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending {
		t.Fatalf("no answering peer must fail the guard: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
}

// Per-host opt-out: nothing is evaluated and nothing is recorded.
func TestEvaluateOutOfServiceHostPerHostOptOut(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	mm.Annotations[OutOfServiceHostVerdictAnnotation] = "disabled"
	probes := 0
	r.lxdProbe = func(context.Context, string, string) (bool, error) { probes++; return false, nil }
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { probes++; return bmcOff, nil }

	outOfService, pending, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || pending || opID != "" {
		t.Fatalf("opt-out must do nothing: outOfService=%v pending=%v opID=%q err=%v", outOfService, pending, opID, err)
	}
	if probes != 0 {
		t.Fatalf("opt-out must not probe, calls=%d", probes)
	}
	if len(tags.added) != 0 {
		t.Fatalf("opt-out must not publish: %v", tags.added)
	}
	if _, ok := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; ok {
		t.Fatal("opt-out must not record an evaluation")
	}
}

// The evaluation cadence is fixed, not customer policy.
func TestOutOfServiceHostCheckInterval(t *testing.T) {
	r := &HMCMaintenanceReconciler{Log: logr.Discard()}
	if got := r.checkInterval(); got != maintenance.OutOfServiceHostCheckInterval {
		t.Fatalf("checkInterval = %v, want %v", got, maintenance.OutOfServiceHostCheckInterval)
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
func TestEvaluateOutOfServiceHostThrottlesWithinInterval(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.outOfServiceHostEvalInterval = time.Hour
	r.OutOfServiceHostMinSamples = 3
	probes := 0
	r.lxdProbe = func(context.Context, string, string) (bool, error) { probes++; return false, nil }

	if _, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil || !pending {
		t.Fatalf("first evaluation must pend: err=%v", err)
	}
	first := mm.Annotations[OutOfServiceHostEvaluationAnnotation]
	for i := 0; i < 3; i++ {
		if _, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil || !pending {
			t.Fatalf("throttled evaluation must stay pending: err=%v", err)
		}
	}
	if probes != 1 {
		t.Fatalf("throttled evaluations must not probe again, probes=%d", probes)
	}
	if got := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; got != first {
		t.Fatalf("throttled evaluations must not rewrite the record:\n%s\n%s", first, got)
	}
}

// Sample counters stop growing once satisfied, so unchanged evidence keeps the
// record stable.
func TestEvaluateOutOfServiceHostSampleCountersAreCapped(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.OutOfServiceHostMinSamples = 2
	r.OutOfServiceHostGracePeriod = time.Hour
	for i := 0; i < 5; i++ {
		if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
			t.Fatal(err)
		}
	}
	if got := previousEvaluation(mm); got.GraceSamples != 2 {
		t.Fatalf("grace samples = %d, want capped at 2", got.GraceSamples)
	}
}

// With publication disabled, an existing verdict is neither published nor
// cleared: recovering evidence must not strip leave-allocated protection.
func TestEvaluateOutOfServiceHostDryRunKeepsExistingVerdict(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	mm.Annotations[HostOutOfServiceAnnotation] = "op-existing"
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) { p.DryRun = true })

	outOfService, pending, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, healthyMachine(), svc, "host", logr.Discard())
	if err != nil || outOfService || !pending {
		t.Fatalf("dry run must hold an existing verdict pending: outOfService=%v pending=%v err=%v", outOfService, pending, err)
	}
	if mm.Annotations[HostOutOfServiceAnnotation] != "op-existing" {
		t.Fatal("dry run must not clear the existing verdict")
	}
	if len(tags.removed) != 0 {
		t.Fatalf("dry run must not remove tags: %v", tags.removed)
	}
	if got := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; !strings.Contains(got, "held: node healthy") {
		t.Fatalf("record must show the hold: %s", got)
	}
}

// A published verdict is re-checked once per interval, not on every reconcile:
// in the lab the record write re-enqueued the host and the out-of-service host was probed
// every ~6s for 35 minutes.
func TestEvaluateOutOfServiceHostThrottlesAfterPublish(t *testing.T) {
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "mm", Namespace: "ns",
		Annotations: map[string]string{HostOutOfServiceSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys}}
	other := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}}
	otherSys := "otherhost"
	other.Spec.SystemID = &otherSys
	tags := &outOfServicePathTags{}
	inv := &fakeInventory{vms: map[string][]maintenance.Machine{
		"host":      {{SystemID: "vm1", PowerState: "on"}},
		"otherhost": {{SystemID: "vm2", PowerState: "on"}},
	}}
	r, svc := testHMC(fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(mm, other), tags, inv)
	r.OutOfServiceHostLXDProbe = true
	probes := 0
	r.lxdProbe = func(context.Context, string, string) (bool, error) { probes++; return false, nil }

	outOfService, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService || opID == "" {
		t.Fatalf("first evaluation must publish: outOfService=%v opID=%q err=%v", outOfService, opID, err)
	}
	record := mm.Annotations[OutOfServiceHostEvaluationAnnotation]
	r.outOfServiceHostEvalInterval = time.Hour
	for i := 0; i < 3; i++ {
		d, p, gotOp, since, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
		if err != nil || !d || p || gotOp != opID || since.IsZero() {
			t.Fatalf("throttled evaluation must keep the published verdict: outOfService=%v pending=%v op=%q since=%v err=%v", d, p, gotOp, since, err)
		}
	}
	if probes != 1 {
		t.Fatalf("a published host must not be probed again within the interval, probes=%d", probes)
	}
	if got := mm.Annotations[OutOfServiceHostEvaluationAnnotation]; got != record {
		t.Fatalf("throttled evaluations must not rewrite the record:\n%s\n%s", record, got)
	}

	// Once the interval has passed the verdict is re-checked.
	r.outOfServiceHostEvalInterval = -1
	if d, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil || !d {
		t.Fatalf("re-check must keep the verdict while the signals hold: outOfService=%v err=%v", d, err)
	}
	if probes != 2 {
		t.Fatalf("the re-check after the interval must probe, probes=%d", probes)
	}
}

// A clear is reused for one interval: a BMC answering "on" is not queried again
// on every re-enqueue. A clear whose tag cleanup failed is retried.
func TestEvaluateOutOfServiceHostThrottlesClear(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	calls := 0
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { calls++; return bmcOn, nil }
	r.outOfServiceHostEvalInterval = time.Hour
	for i := 0; i < 3; i++ {
		d, p, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
		if err != nil || d || p {
			t.Fatalf("BMC on must clear: outOfService=%v pending=%v err=%v", d, p, err)
		}
	}
	if calls != 1 {
		t.Fatalf("a clear must be reused within the interval, BMC queries=%d", calls)
	}

	r, svc, mm, tags := bmcVerdictFixture(t)
	mm.Annotations[HostOutOfServiceAnnotation] = "op-1"
	calls = 0
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { calls++; return bmcOn, nil }
	r.outOfServiceHostEvalInterval = time.Hour
	tags.err = errors.New("MAAS 503")
	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err == nil {
		t.Fatal("a failed tag cleanup must return an error")
	}
	tags.err = nil
	if d, p, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil || d || p {
		t.Fatalf("the retried clear must succeed: outOfService=%v pending=%v err=%v", d, p, err)
	}
	if calls != 2 || mm.Annotations[HostOutOfServiceAnnotation] != "" {
		t.Fatalf("a failed clear must be retried within the interval: BMC queries=%d opID=%q", calls, mm.Annotations[HostOutOfServiceAnnotation])
	}
}

// A published verdict cached within the interval is not reused once publishing
// is turned off, by dryRun or by the kill switch: the host is held pending so
// evacuation and Mark Broken do not run.
func TestEvaluateOutOfServiceHostCachedPublishHonorsPublishingSwitches(t *testing.T) {
	for _, tc := range []struct {
		name string
		off  func(r *HMCMaintenanceReconciler)
	}{
		{name: "dryRun", off: func(r *HMCMaintenanceReconciler) {
			r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
				p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
				p.DryRun = true
			})
		}},
		{name: "kill switch", off: func(r *HMCMaintenanceReconciler) { r.OutOfServiceHostVerdictDisabled = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
			d, _, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
			if err != nil || !d || opID == "" {
				t.Fatalf("first evaluation must publish: outOfService=%v opID=%q err=%v", d, opID, err)
			}
			r.outOfServiceHostEvalInterval = time.Hour
			tc.off(r)
			d, p, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
			if err != nil || d || !p {
				t.Fatalf("with publishing off the verdict must be held pending: outOfService=%v pending=%v err=%v", d, p, err)
			}
			if mm.Annotations[HostOutOfServiceAnnotation] != opID {
				t.Fatalf("holding must keep the existing verdict state, opID=%q", mm.Annotations[HostOutOfServiceAnnotation])
			}
		})
	}
}

// With bmc.enable: false in the policy and --hmc-out-of-service-host-bmc-probe
// forcing the check on, an unreachable BMC still needs another host's BMC to
// answer: the flag must not bypass the management-outage check.
func TestEvaluateOutOfServiceHostFlagForcedBMCRunsPeerGuard(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
		p.BMC.Enable = false
	})
	r.OutOfServiceHostBMCProbe = true
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcUnreachable, nil }

	d, p, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || d || p {
		t.Fatalf("no peer BMC answering must withhold the verdict: outOfService=%v pending=%v err=%v", d, p, err)
	}
	if addedTag(tags.added, "host/"+maintenance.TagHostOutOfService) {
		t.Fatalf("host-out-of-service must not be published: %v", tags.added)
	}
}

// A tag write that fails keeps the verdict pending, even for a reconcile inside
// the check interval, and the next pass retries it with the same opID. The
// out-of-service tag is written before the maintenance and op tags.
func TestEvaluateOutOfServiceHostPublishWaitsForAllTags(t *testing.T) {
	r, svc, mm, tags := verdictFixtureWith(t, trustedInventory())
	tags.failOn = "host/" + maintenance.TagHostMaintenance
	d, p, opID, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err == nil || d || !p || opID == "" {
		t.Fatalf("a failed tag write must stay pending: outOfService=%v pending=%v opID=%q err=%v", d, p, opID, err)
	}
	if len(tags.added) == 0 || tags.added[0] != "host/"+maintenance.TagHostOutOfService {
		t.Fatalf("the out-of-service tag must be written first: %v", tags.added)
	}
	r.outOfServiceHostEvalInterval = time.Hour
	if d, p, _, _, _ := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); d || !p {
		t.Fatalf("a cached evaluation must not treat a partial publish as published: outOfService=%v pending=%v", d, p)
	}
	tags.failOn = ""
	r.outOfServiceHostEvalInterval = -1
	d, _, again, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !d || again != opID {
		t.Fatalf("the retry must publish with the same opID: outOfService=%v opID=%q want %q err=%v", d, again, opID, err)
	}
	if !addedTag(tags.added, "host/"+maintenance.BuildOpTag(opID)) {
		t.Fatalf("the op tag must be on the host after the retry: %v", tags.added)
	}
}

// An untagged VM blocks retirement of an out-of-service host. It is reported
// with the unmanaged-VM warning and unblock command, while blocked and after
// the evacuation timeout, instead of only the generic blocked event.
func TestReconcileOutOfServiceHostReportsUnmanagedVMs(t *testing.T) {
	for _, tc := range []struct {
		name      string
		since     time.Time
		wantEvent string
		notEvent  string
	}{
		{name: "blocked", since: time.Now(), notEvent: HostEvacuationBlockedEvent},
		{name: "timed out", since: time.Now().Add(-2 * time.Hour), wantEvent: EvacuationTimedOutEvent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := &fakeInventory{
				vms:   map[string][]maintenance.Machine{"host": {{SystemID: "vm9", Hostname: "stray"}}},
				hosts: map[string]maintenance.Machine{"host": {SystemID: "host", PowerType: "ipmi", Tags: []string{maintenance.TagHostOutOfService}}},
			}
			r, svc, mm, _ := verdictFixtureWith(t, inv)
			if _, err := r.reconcileOutOfServiceHost(context.Background(), mm, svc, "host", "op-1", tc.since, logr.Discard()); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			ev := drainEvents(r)
			if !strings.Contains(ev, UnmanagedVMsBlockingEvacuationEvent) || !strings.Contains(ev, maintenance.SkipEvacuationAnnotation) {
				t.Fatalf("expected the unmanaged-VM warning with the unblock command: %s", ev)
			}
			if tc.wantEvent != "" && !strings.Contains(ev, tc.wantEvent) {
				t.Fatalf("expected %s: %s", tc.wantEvent, ev)
			}
			if tc.notEvent != "" && strings.Contains(ev, tc.notEvent) {
				t.Fatalf("the generic %s event must be replaced by the unmanaged-VM warning: %s", tc.notEvent, ev)
			}
		})
	}
}

// PCP-8362: at the evacuation timeout an out-of-service host halts until an
// operator acts (for example, a 1-CP WLC cannot replace its only CP). The
// condition and event name the blocking VM and the skip-evacuation command for
// this MaasMachine, like the planned path, and the event repeats every 30m.
func TestReconcileOutOfServiceHostTimeoutNamesBlockersAndCommand(t *testing.T) {
	inv := &fakeInventory{
		vms: map[string][]maintenance.Machine{"host": {{SystemID: "vm1", Hostname: "vm-wlc-cp-stlsl",
			Tags: []string{maintenance.TagVMControlPlane, "maas-lxd-wlc-abc"}}}},
		hosts: map[string]maintenance.Machine{"host": {SystemID: "host", PowerType: "ipmi", Tags: []string{maintenance.TagHostOutOfService}}},
	}
	r, svc, mm, _ := verdictFixtureWith(t, inv)
	since := time.Now().Add(-r.evacuationTimeout() - time.Minute)
	reconcile := func() {
		t.Helper()
		if _, err := r.reconcileOutOfServiceHost(context.Background(), mm, svc, "host", "op-1", since, logr.Discard()); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
	}
	reconcile()

	got := &infrav1beta1.MaasMachine{}
	if err := r.Get(context.Background(), client.ObjectKeyFromObject(mm), got); err != nil {
		t.Fatalf("get MaasMachine: %v", err)
	}
	cond := conditions.Get(got, infrav1beta1.HostEvacuationReadyCondition)
	if cond == nil || cond.Reason != infrav1beta1.HostEvacuationTimedOutReason {
		t.Fatalf("condition = %+v, want reason %s", cond, infrav1beta1.HostEvacuationTimedOutReason)
	}
	command := `kubectl annotate maasmachine mm -n ns ` + maintenance.SkipEvacuationAnnotation + `="timed-out"`
	for _, want := range []string{"opID=op-1", "out-of-service host host evacuation timed out after " + r.evacuationTimeout().String(),
		"1 VM(s) remaining (wlc-cp=1, unmanaged=0): vm-wlc-cp-stlsl (wlc-cp)", command} {
		if !strings.Contains(cond.Message, want) {
			t.Fatalf("condition message %q is missing %q", cond.Message, want)
		}
	}

	ev := drainEvents(r)
	if !strings.Contains(ev, EvacuationTimedOutEvent) || !strings.Contains(ev, "vm-wlc-cp-stlsl") || !strings.Contains(ev, command) {
		t.Fatalf("EvacuationTimedOut event must carry the blocker and the command: %s", ev)
	}

	reconcile()
	if ev := drainEvents(r); strings.Contains(ev, EvacuationTimedOutEvent) {
		t.Fatalf("the event must not repeat within 30m: %s", ev)
	}

	key := evacuationStateKey(mm) + "|out-of-service-timeout"
	r.evacuationState.states.Store(key, evacuationStateEntry{signature: "op-1", at: time.Now().Add(-evacuationHaltNoticeInterval - time.Minute)})
	reconcile()
	if ev := drainEvents(r); !strings.Contains(ev, EvacuationTimedOutEvent) || !strings.Contains(ev, command) {
		t.Fatalf("the event must repeat after 30m: %s", ev)
	}
}

// Both timeout paths build the same halt notice; only the subject differs.
func TestEvacuationTimedOutMessage(t *testing.T) {
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "host-mm", Namespace: "hcp"}}
	vms := []maintenance.Machine{{SystemID: "vm1", Hostname: "cp-1", Tags: []string{maintenance.TagVMControlPlane, "maas-lxd-wlc-abc"}}}
	planned := evacuationTimedOutMessage("op", "", 2*time.Hour, vms, mm)
	want := `opID=op; evacuation timed out after 2h0m0s; 1 VM(s) remaining (wlc-cp=1, unmanaged=0): cp-1 (wlc-cp); ` +
		`move or delete the VMs, or run: kubectl annotate maasmachine host-mm -n hcp ` + maintenance.SkipEvacuationAnnotation + `="timed-out"`
	if planned != want {
		t.Fatalf("planned message\n got %q\nwant %q", planned, want)
	}
	oos := evacuationTimedOutMessage("op", "out-of-service host h1 ", 2*time.Hour, vms, mm)
	if oos != strings.Replace(want, "opID=op; ", "opID=op; out-of-service host h1 ", 1) {
		t.Fatalf("out-of-service message differs from the planned one beyond its subject: %q", oos)
	}
}

// One pass shares a probe budget. A pass that runs out stays pending with its
// grace clock, and the evaluation record is still written.
func TestEvaluateOutOfServiceHostProbeBudget(t *testing.T) {
	r, svc, mm, tags := bmcVerdictFixture(t)
	r.outOfServiceHostProbeBudget = 50 * time.Millisecond
	r.bmcProbe = func(ctx context.Context, _, _ string) (bmcState, error) {
		<-ctx.Done()
		return bmcUnknown, ctx.Err()
	}
	start := time.Now()
	d, p, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("the pass must stop at its probe budget, took %s", took)
	}
	if err == nil || d || !p {
		t.Fatalf("a pass out of budget must stay pending: outOfService=%v pending=%v err=%v", d, p, err)
	}
	if !strings.Contains(mm.Annotations[OutOfServiceHostEvaluationAnnotation], "pending: BMC unknown") {
		t.Fatalf("the evaluation record must still be written: %s", mm.Annotations[OutOfServiceHostEvaluationAnnotation])
	}
	if mm.Annotations[HostOutOfServiceSinceAnnotation] == "" || len(tags.added) != 0 {
		t.Fatalf("the grace clock must be kept and nothing published: since=%q added=%v", mm.Annotations[HostOutOfServiceSinceAnnotation], tags.added)
	}
}
