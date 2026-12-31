package controllers

import (
	"context"
	"encoding/json"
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
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	conditions "sigs.k8s.io/cluster-api/util/conditions/deprecated/v1beta1"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maasmachine "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/machine"
	maint "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
)

type fakeReleaseService struct {
	parent     maasmachine.ParentHostInfo
	parentErr  error
	releaseErr error
	releaseSeq []error
	state      infrav1beta1.MachineState
	stateErr   error
	tagErr     error
	dynamicErr error
	ipReleased bool
	ipReason   string
	ipErr      error
	power      string
	powerErr   error

	releaseCalls int
	ipCalls      int
	powerCalls   int
	powerTimeout time.Duration
	lastIP       string
	lastIPParent string
	tagCalls     int
	dynamicCalls int
	lastOpts     maasmachine.ReleaseOptions
	lastTag      string
}

func (f *fakeReleaseService) ParentHostInfo(context.Context, string, time.Duration) (maasmachine.ParentHostInfo, error) {
	return f.parent, f.parentErr
}
func (f *fakeReleaseService) GetMachineState(context.Context, string, time.Duration) (infrav1beta1.MachineState, error) {
	return f.state, f.stateErr
}
func (f *fakeReleaseService) ReleaseMachine(_ context.Context, _ string, opts maasmachine.ReleaseOptions) error {
	idx := f.releaseCalls
	f.releaseCalls++
	f.lastOpts = opts
	if idx < len(f.releaseSeq) {
		return f.releaseSeq[idx]
	}
	return f.releaseErr
}
func (f *fakeReleaseService) TagMachine(_ context.Context, _, tag string, _ time.Duration) error {
	f.tagCalls++
	f.lastTag = tag
	return f.tagErr
}
func (f *fakeReleaseService) DeleteDynamicLXDVM(context.Context, string, time.Duration) error {
	f.dynamicCalls++
	return f.dynamicErr
}
func (f *fakeReleaseService) ReleaseOrphanStaticIP(_ context.Context, _, parent, ip string, _ time.Duration) (bool, string, error) {
	f.ipCalls++
	f.lastIP = ip
	f.lastIPParent = parent
	return f.ipReleased, f.ipReason, f.ipErr
}

func (f *fakeReleaseService) QueryHostPower(_ context.Context, _ string, timeout time.Duration) (string, error) {
	f.powerCalls++
	f.powerTimeout = timeout
	return f.power, f.powerErr
}

func newReleaseTestReconciler(t *testing.T, mm *infrav1beta1.MaasMachine, orphan bool) (*MaasMachineReconciler, *infrav1beta1.MaasMachine) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := infrav1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&infrav1beta1.MaasMachine{}).
		WithObjects(mm).
		Build()
	return &MaasMachineReconciler{
		Client: c, Log: logr.Discard(), Recorder: record.NewFakeRecorder(20),
		ReleaseAPITimeout: 2 * time.Minute, ReleaseRetryBudget: 30 * time.Minute,
		OrphanOnOutOfServiceHost: orphan, OutOfServiceParentReleaseGrace: 30 * time.Minute,
	}, mm
}

func newReleaseMachineScope(mm *infrav1beta1.MaasMachine) *scope.MachineScope {
	return &scope.MachineScope{Logger: logr.Discard(), MaasMachine: mm, Machine: &clusterv1.Machine{}}
}

func deletingVM(name string, age time.Duration) *infrav1beta1.MaasMachine {
	now := metav1.NewTime(time.Now().Add(-age))
	systemID := "vm-" + name
	return &infrav1beta1.MaasMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", DeletionTimestamp: &now,
			Finalizers: []string{infrav1beta1.MachineFinalizer},
		},
		Spec: infrav1beta1.MaasMachineSpec{
			SystemID: &systemID,
			LXD:      &infrav1beta1.MachineLXDConfig{Enabled: ptr.To(true)},
		},
	}
}

func markEligibleSince(mm *infrav1beta1.MaasMachine, age time.Duration) {
	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	mm.Annotations[ReleaseAttemptsAnnotation] = fmt.Sprintf(`{"eligibleSince":%q}`, time.Now().Add(-age).UTC().Format(time.RFC3339))
}

func runRelease(t *testing.T, r *MaasMachineReconciler, mm *infrav1beta1.MaasMachine, svc releaseService) (ctrlResult, bool, error) {
	t.Helper()
	res, orphaned, err := r.releaseMachineWithPolicy(context.Background(), newReleaseMachineScope(mm), nil, svc,
		&infrav1beta1.Machine{ID: "vm-" + mm.Name}, infrav1beta1.EraseModeFull)
	return ctrlResult{res.RequeueAfter}, orphaned, err
}

type ctrlResult struct{ after time.Duration }

func (c ctrlResult) IsZero() bool { return c.after == 0 }

// allowReleaseNow clears the persisted retry deadline so a test can simulate
// the reconcile that happens after RequeueAfter has elapsed.
func allowReleaseNow(t *testing.T, r *MaasMachineReconciler, name string) *infrav1beta1.MaasMachine {
	t.Helper()
	got := &infrav1beta1.MaasMachine{}
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, got); err != nil {
		t.Fatalf("get %s: %v", name, err)
	}
	var state releaseAttempts
	if raw := got.Annotations[ReleaseAttemptsAnnotation]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &state); err != nil {
			t.Fatalf("annotation: %v", err)
		}
	}
	state.NextAttempt = ""
	raw, _ := json.Marshal(state)
	if got.Annotations == nil {
		got.Annotations = map[string]string{}
	}
	got.Annotations[ReleaseAttemptsAnnotation] = string(raw)
	return got
}

func TestClassifyReleaseError(t *testing.T) {
	tests := []struct {
		err  error
		want string
	}{
		{errors.New("status: 404"), releaseClassNotFound},
		{errors.New("status: 400: VM hosts must be removed first"), releaseClassVMHostRemoval},
		{errors.New("status: 409 conflict"), releaseClassConflict},
		{errors.New("context deadline exceeded"), releaseClassTimeout},
		{errors.New("dial tcp: connect: connection refused"), releaseClassConnection},
		{errors.New("status: 500 UNHANDLED: connection reset"), releaseClassServerError},
	}
	for _, tt := range tests {
		if got := classifyReleaseError(tt.err); got != tt.want {
			t.Errorf("%v => %q, want %q", tt.err, got, tt.want)
		}
	}
}

func TestReleaseBackoff(t *testing.T) {
	cfg := maint.ReleaseConfig{InitialBackoff: time.Minute, MaxBackoff: 10 * time.Minute, RetryBudget: 30 * time.Minute}
	for count, want := range map[int]time.Duration{1: time.Minute, 2: 2 * time.Minute, 3: 4 * time.Minute, 4: 8 * time.Minute, 5: 10 * time.Minute, 20: 10 * time.Minute} {
		if got := releaseBackoff(releaseAttempts{Count: count}, cfg); got != want {
			t.Errorf("count %d => %s, want %s", count, got, want)
		}
	}
}

func TestReleaseNotFoundCompletes(t *testing.T) {
	mm := deletingVM("notfound", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{releaseErr: errors.New("status: 404")}
	res, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned || !res.IsZero() {
		t.Fatalf("res=%+v orphaned=%v err=%v", res, orphaned, err)
	}
	got := &infrav1beta1.MaasMachine{}
	_ = r.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "notfound"}, got)
	cond := conditions.Get(got, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Status != corev1.ConditionTrue {
		t.Fatalf("condition=%+v", cond)
	}
}

func TestReleaseServerErrorRetries(t *testing.T) {
	mm := deletingVM("retry", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, true)
	svc := &fakeReleaseService{releaseErr: errors.New("status: 500 UNHANDLED")}
	res, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned || res.after < 48*time.Second || res.after > 72*time.Second {
		t.Fatalf("res=%+v orphaned=%v err=%v", res, orphaned, err)
	}
	got := &infrav1beta1.MaasMachine{}
	_ = r.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "retry"}, got)
	cond := conditions.Get(got, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Reason != infrav1beta1.ReleaseFailedReason {
		t.Fatalf("condition=%+v", cond)
	}
}

func TestReleaseOrphanOnOutOfServiceParent(t *testing.T) {
	mm := deletingVM("orphan", 31*time.Minute)
	markEligibleSince(mm, 31*time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, true)
	svc := &fakeReleaseService{
		parent:     maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule, maint.TagHostOutOfService}, PowerState: "on"},
		releaseErr: errors.New("status: 500 UNHANDLED"),
	}
	if _, orphaned, err := runRelease(t, r, mm, svc); err != nil || orphaned {
		t.Fatalf("submit must poll before orphaning: orphaned=%v err=%v", orphaned, err)
	}
	svc.state = infrav1beta1.MachineStateDeployed
	svc.releaseErr = nil
	got := allowReleaseNow(t, r, "orphan")
	res, orphaned, err := runRelease(t, r, got, svc)
	if err != nil || !orphaned || !res.IsZero() {
		t.Fatalf("res=%+v orphaned=%v err=%v", res, orphaned, err)
	}
	if controllerutil.ContainsFinalizer(got, infrav1beta1.MachineFinalizer) {
		t.Fatal("finalizer was not removed")
	}
	cond := conditions.Get(got, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Reason != infrav1beta1.OrphanedOnOutOfServiceParentReason {
		t.Fatalf("condition=%+v", cond)
	}
	if svc.tagCalls != 1 || svc.lastTag != maint.TagVMOrphaned {
		t.Fatalf("tag calls=%d tag=%q", svc.tagCalls, svc.lastTag)
	}
	if svc.dynamicCalls != 0 {
		t.Fatal("dynamic delete must not run for an orphan")
	}
}

func TestReleaseNoOrphanWithoutSecondSignal(t *testing.T) {
	mm := deletingVM("live", 31*time.Minute)
	markEligibleSince(mm, 31*time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, true)
	svc := &fakeReleaseService{
		parent:     maasmachine.ParentHostInfo{SystemID: "host-1", PowerState: "on"},
		releaseErr: errors.New("status: 500 UNHANDLED"),
	}
	if _, orphaned, err := runRelease(t, r, mm, svc); err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	svc.state = infrav1beta1.MachineStateDeployed
	svc.releaseErr = nil
	_, orphaned, err := runRelease(t, r, allowReleaseNow(t, r, "live"), svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
}

func TestReleaseNoOrphanBeforeGrace(t *testing.T) {
	mm := deletingVM("early", 29*time.Minute)
	markEligibleSince(mm, 29*time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, true)
	svc := &fakeReleaseService{
		parent:     maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule, maint.TagHostOutOfService}, PowerState: "on"},
		releaseErr: errors.New("status: 500 UNHANDLED"),
	}
	if _, orphaned, err := runRelease(t, r, mm, svc); err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	svc.state = infrav1beta1.MachineStateDeployed
	svc.releaseErr = nil
	_, orphaned, err := runRelease(t, r, allowReleaseNow(t, r, "early"), svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
}

func TestReleaseOrphanOnPowerOff(t *testing.T) {
	mm := deletingVM("poweroff", 31*time.Minute)
	markEligibleSince(mm, 31*time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, true)
	svc := &fakeReleaseService{
		parent:     maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule}, PowerState: "on"},
		power:      "off",
		releaseErr: errors.New("status: 500 UNHANDLED"),
	}
	if _, orphaned, err := runRelease(t, r, mm, svc); err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	svc.state = infrav1beta1.MachineStateDeployed
	svc.releaseErr = nil
	_, orphaned, err := runRelease(t, r, allowReleaseNow(t, r, "poweroff"), svc)
	if err != nil || !orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
}

// PCP-8352: kubelet and LXD stopped on a host that stays powered on. The HMC
// adds noschedule because the node is unhealthy, and with dryRun it publishes
// no verdict. The VM must not be orphaned: its host's evacuation gate would
// still count the record, and nothing would be left to release it.
func TestReleaseNoOrphanOnUnhealthyHostWithoutVerdict(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cached   string
		power    string
		powerErr error
	}{
		{name: "noschedule and powered on", cached: "on", power: "on"},
		{name: "noschedule and power unreadable", cached: "error", powerErr: errors.New("status: 504")},
		{name: "cached power off is not trusted when the live query says on", cached: "off", power: "on"},
		{name: "power unknown", cached: "unknown", power: "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mm := deletingVM("unhealthy", 31*time.Minute)
			markEligibleSince(mm, 31*time.Minute)
			r, _ := newReleaseTestReconciler(t, mm, true)
			svc := &fakeReleaseService{
				parent:     maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule}, PowerState: tc.cached},
				power:      tc.power,
				powerErr:   tc.powerErr,
				releaseErr: errors.New("status: 500 UNHANDLED"),
			}
			if _, orphaned, err := runRelease(t, r, mm, svc); err != nil || orphaned {
				t.Fatalf("orphaned=%v err=%v", orphaned, err)
			}
			svc.state = infrav1beta1.MachineStateDeployed
			svc.releaseErr = nil
			got := allowReleaseNow(t, r, "unhealthy")
			_, orphaned, err := runRelease(t, r, got, svc)
			if err != nil || orphaned {
				t.Fatalf("a host without a verdict that is not confirmed off must not orphan: orphaned=%v err=%v", orphaned, err)
			}
			if !controllerutil.ContainsFinalizer(got, infrav1beta1.MachineFinalizer) {
				t.Fatal("finalizer was removed")
			}
			if svc.tagCalls != 0 || svc.ipCalls != 0 {
				t.Fatalf("tag calls=%d IP calls=%d, want none", svc.tagCalls, svc.ipCalls)
			}
			if svc.powerCalls == 0 {
				t.Fatal("the host power was not queried live")
			}
		})
	}
}

// The orphan event names the signal that allowed it, never a bare
// "out-of-service parent" (PCP-8352).
func TestOrphanEventNamesTheSignal(t *testing.T) {
	for _, tc := range []struct {
		name           string
		tags           []string
		power          string
		want           string
		wantPowerCalls int
	}{
		{name: "verdict", tags: []string{maint.TagHostNoSchedule, maint.TagHostOutOfService}, power: "on",
			want: "on parent host-1 (declared out of service: maas-lxd-host-out-of-service)"},
		{name: "powered off", tags: []string{maint.TagHostNoSchedule}, power: "off",
			want: "on parent host-1 (confirmed powered off)", wantPowerCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mm := deletingVM("signal", 31*time.Minute)
			markEligibleSince(mm, 31*time.Minute)
			r, _ := newReleaseTestReconciler(t, mm, true)
			rec := record.NewFakeRecorder(20)
			r.Recorder = rec
			svc := &fakeReleaseService{
				parent:     maasmachine.ParentHostInfo{SystemID: "host-1", Tags: tc.tags, PowerState: "on"},
				power:      tc.power,
				releaseErr: errors.New("status: 500 UNHANDLED"),
			}
			if _, orphaned, err := runRelease(t, r, mm, svc); err != nil || orphaned {
				t.Fatalf("orphaned=%v err=%v", orphaned, err)
			}
			svc.state = infrav1beta1.MachineStateDeployed
			svc.releaseErr = nil
			_, orphaned, err := runRelease(t, r, allowReleaseNow(t, r, "signal"), svc)
			if err != nil || !orphaned {
				t.Fatalf("orphaned=%v err=%v", orphaned, err)
			}
			event := orphanEvent(t, rec)
			if !strings.Contains(event, tc.want) || strings.Contains(event, "out-of-service parent") {
				t.Fatalf("event %q, want it to contain %q", event, tc.want)
			}
			if svc.powerCalls != tc.wantPowerCalls {
				t.Fatalf("power queries=%d want %d", svc.powerCalls, tc.wantPowerCalls)
			}
			if tc.wantPowerCalls > 0 && svc.powerTimeout != maint.HostPowerQueryTimeout {
				t.Fatalf("power query timeout=%s, want the shared %s", svc.powerTimeout, maint.HostPowerQueryTimeout)
			}
		})
	}
}

func TestReleasePollingDoesNotResubmit(t *testing.T) {
	mm := deletingVM("poll", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{}
	if _, orphaned, err := runRelease(t, r, mm, svc); err != nil || orphaned || svc.releaseCalls != 1 {
		t.Fatalf("submit calls=%d orphaned=%v err=%v", svc.releaseCalls, orphaned, err)
	}
	// Poll a fresh copy of the object so the submitted annotation is visible.
	svc.state = infrav1beta1.MachineStateReleasing
	res, orphaned, err := runRelease(t, r, allowReleaseNow(t, r, "poll"), svc)
	if err != nil || orphaned || res.IsZero() || svc.releaseCalls != 1 {
		t.Fatalf("poll calls=%d res=%+v orphaned=%v err=%v", svc.releaseCalls, res, orphaned, err)
	}
	svc.state = infrav1beta1.MachineStateReady
	_, orphaned, err = runRelease(t, r, allowReleaseNow(t, r, "poll"), svc)
	if err != nil || orphaned || svc.releaseCalls != 1 {
		t.Fatalf("ready calls=%d orphaned=%v err=%v", svc.releaseCalls, orphaned, err)
	}
}

func TestReleaseAdoptsInFlightReleaseWithoutMarker(t *testing.T) {
	mm := deletingVM("adopt", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{state: infrav1beta1.MachineStateReleasing}
	res, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned || res.IsZero() || svc.releaseCalls != 0 {
		t.Fatalf("res=%+v orphaned=%v err=%v release calls=%d", res, orphaned, err, svc.releaseCalls)
	}
	state := r.loadReleaseAttempts(mm)
	if !state.Submitted || state.Class != releaseClassSubmitted {
		t.Fatalf("state=%+v, want adopted submitted release", state)
	}
	cond := conditions.Get(mm, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Reason != infrav1beta1.ReleaseInProgressReason {
		t.Fatalf("condition=%+v", cond)
	}
}

func TestReleaseAnnotationWakeHonoursDeadline(t *testing.T) {
	mm := deletingVM("deadline", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{releaseErr: errors.New("status: 500 UNHANDLED")}
	if _, _, err := runRelease(t, r, mm, svc); err != nil {
		t.Fatal(err)
	}
	// The failed attempt patched the annotation, which wakes the watch. The
	// next reconcile must wait instead of releasing again immediately.
	immediate := &infrav1beta1.MaasMachine{}
	if err := r.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "deadline"}, immediate); err != nil {
		t.Fatal(err)
	}
	res, _, err := runRelease(t, r, immediate, svc)
	if err != nil || res.IsZero() || svc.releaseCalls != 1 {
		t.Fatalf("deferred release calls=%d res=%+v err=%v", svc.releaseCalls, res, err)
	}
	// A 500 is ambiguous: poll the state, then allow the next submit.
	svc.state = infrav1beta1.MachineStateDeployed
	svc.releaseErr = nil
	if _, _, err := runRelease(t, r, allowReleaseNow(t, r, "deadline"), svc); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runRelease(t, r, allowReleaseNow(t, r, "deadline"), svc); err != nil {
		t.Fatal(err)
	}
	if svc.releaseCalls != 2 {
		t.Fatalf("release calls=%d after deadline, want 2", svc.releaseCalls)
	}
}

func TestReleaseTimeoutOrphansOnOutOfServiceParent(t *testing.T) {
	mm := deletingVM("timeout-orphan", 31*time.Minute)
	markEligibleSince(mm, 31*time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, true)
	svc := &fakeReleaseService{
		parent:     maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule, maint.TagHostOutOfService}, PowerState: "on"},
		releaseErr: errors.New("context deadline exceeded"),
	}
	if _, orphaned, err := runRelease(t, r, mm, svc); err != nil || orphaned {
		t.Fatalf("submit must poll before orphaning: orphaned=%v err=%v", orphaned, err)
	}
	svc.state = infrav1beta1.MachineStateDeployed
	svc.releaseErr = nil
	got := allowReleaseNow(t, r, "timeout-orphan")
	_, orphaned, err := runRelease(t, r, got, svc)
	if err != nil || !orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	if controllerutil.ContainsFinalizer(got, infrav1beta1.MachineFinalizer) {
		t.Fatal("finalizer was not removed")
	}
	cond := conditions.Get(got, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Reason != infrav1beta1.OrphanedOnOutOfServiceParentReason ||
		!strings.Contains(cond.Message, "timeout") ||
		!strings.Contains(cond.Message, maint.TagVMOrphaned) {
		t.Fatalf("condition=%+v", cond)
	}
}

func TestReleaseBareMetalIsNeverOrphaned(t *testing.T) {
	mm := deletingVM("baremetal", 31*time.Minute)
	mm.Spec.LXD = nil
	r, _ := newReleaseTestReconciler(t, mm, true)
	svc := &fakeReleaseService{
		parent:     maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule, maint.TagHostOutOfService}, PowerState: "on"},
		releaseErr: errors.New("context deadline exceeded"),
	}
	_, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
}

func TestReleaseSubmitTimeoutPollsBeforeResubmit(t *testing.T) {
	mm := deletingVM("resubmit", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{
		parent:     maasmachine.ParentHostInfo{SystemID: "host-1", PowerState: "on"},
		releaseErr: errors.New("context deadline exceeded"),
	}
	if _, orphaned, err := runRelease(t, r, mm, svc); err != nil || orphaned || svc.releaseCalls != 1 {
		t.Fatalf("submit calls=%d orphaned=%v err=%v", svc.releaseCalls, orphaned, err)
	}

	// Releasing: poll, do not submit a second release.
	svc.state = infrav1beta1.MachineStateReleasing
	res, orphaned, err := runRelease(t, r, allowReleaseNow(t, r, "resubmit"), svc)
	if err != nil || orphaned || res.IsZero() || svc.releaseCalls != 1 {
		t.Fatalf("poll calls=%d res=%+v orphaned=%v err=%v", svc.releaseCalls, res, orphaned, err)
	}

	// Deployed means MAAS rolled the release back: mark the attempt failed and
	// back off. The next reconcile submits again.
	svc.state = infrav1beta1.MachineStateDeployed
	res, orphaned, err = runRelease(t, r, allowReleaseNow(t, r, "resubmit"), svc)
	if err != nil || orphaned || res.IsZero() || svc.releaseCalls != 1 {
		t.Fatalf("deployed calls=%d res=%+v orphaned=%v err=%v", svc.releaseCalls, res, orphaned, err)
	}

	svc.releaseErr = nil
	_, orphaned, err = runRelease(t, r, allowReleaseNow(t, r, "resubmit"), svc)
	if err != nil || orphaned || svc.releaseCalls != 2 {
		t.Fatalf("resubmit calls=%d orphaned=%v err=%v", svc.releaseCalls, orphaned, err)
	}
}

func TestReleaseGuestVMsBlockWithoutSkip(t *testing.T) {
	mm := deletingVM("guests", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{releaseErr: errors.New("status: 400: VM hosts must be removed first")}
	r.listGuestVMsFunc = func(context.Context, *scope.ClusterScope, string, time.Duration) ([]guestVM, error) {
		return []guestVM{{SystemID: "g1", Name: "cp-1"}}, nil
	}
	_, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	cond := conditions.Get(mm, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Reason != infrav1beta1.ReleaseBlockedReason || !strings.Contains(cond.Message, "cp-1") {
		t.Fatalf("condition=%+v", cond)
	}
	if svc.releaseCalls != 1 {
		t.Fatalf("release calls=%d", svc.releaseCalls)
	}
}

func TestReleaseSkipEvacuationDeletesGuestsThenReleases(t *testing.T) {
	mm := deletingVM("skip-guests", time.Minute)
	mm.Annotations = map[string]string{SkipEvacuationAnnotation: "true"}
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{
		parent: maasmachine.ParentHostInfo{SystemID: "host-1", PowerState: "on"},
		releaseSeq: []error{
			errors.New("status: 400: VM hosts must be removed first"),
			nil,
		},
	}
	deleted := 0
	r.listGuestVMsFunc = func(context.Context, *scope.ClusterScope, string, time.Duration) ([]guestVM, error) {
		return []guestVM{{SystemID: "g1", Name: "cp-1"}}, nil
	}
	r.deleteGuestVMsFunc = func(_ context.Context, _ *scope.ClusterScope, guests []guestVM, _ time.Duration) error {
		deleted += len(guests)
		return nil
	}
	_, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	if deleted != 1 || svc.releaseCalls != 2 {
		t.Fatalf("deleted=%d release calls=%d", deleted, svc.releaseCalls)
	}
	if svc.lastOpts.EraseMode != infrav1beta1.EraseModeNone {
		t.Fatalf("forced release erase mode=%q", svc.lastOpts.EraseMode)
	}
	cond := conditions.Get(mm, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Reason != infrav1beta1.ReleaseInProgressReason {
		t.Fatalf("condition=%+v", cond)
	}
}

func TestReleaseSkipsAfterVMDeleteFailure(t *testing.T) {
	mm := deletingVM("vm-delete", time.Minute)
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: `{"class":"vm-delete","count":1}`}
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{}
	res, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned || !res.IsZero() || svc.releaseCalls != 0 {
		t.Fatalf("res=%+v orphaned=%v err=%v release calls=%d", res, orphaned, err, svc.releaseCalls)
	}
}

func TestReleaseEmptyVMHostRetriesAfterUnregister(t *testing.T) {
	mm := deletingVM("empty-host", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{
		parent: maasmachine.ParentHostInfo{SystemID: "host-1", PowerState: "on"},
		releaseSeq: []error{
			errors.New("status: 400: VM hosts must be removed first"),
			nil,
		},
	}
	r.listGuestVMsFunc = func(context.Context, *scope.ClusterScope, string, time.Duration) ([]guestVM, error) {
		return nil, nil
	}
	_, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	if svc.releaseCalls != 2 {
		t.Fatalf("release calls=%d, want 2 after unregistering an empty VM host", svc.releaseCalls)
	}
	cond := conditions.Get(mm, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Reason != infrav1beta1.ReleaseInProgressReason {
		t.Fatalf("condition=%+v, want release in progress", cond)
	}
}

func TestReleasePollTimeoutCountsAndBacksOff(t *testing.T) {
	now := time.Now().UTC().Format(time.RFC3339)
	mm := deletingVM("poll-timeout", time.Minute)
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
		`{"class":"timeout","count":1,"firstFailure":%q,"submitted":true,"submitTime":%q}`, now, now)}
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{stateErr: errors.New("context deadline exceeded")}
	res, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned || res.IsZero() {
		t.Fatalf("res=%+v orphaned=%v err=%v", res, orphaned, err)
	}
	state := r.loadReleaseAttempts(mm)
	if !state.Submitted || state.Count != 2 || state.NextAttempt == "" {
		t.Fatalf("state=%+v, want submitted with count 2 and a retry deadline", state)
	}
	cond := conditions.Get(mm, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Reason != infrav1beta1.ReleaseFailedReason {
		t.Fatalf("condition=%+v", cond)
	}
}

func TestReleaseStuckKeepsErrorWhileStillReleasing(t *testing.T) {
	first := time.Now().Add(-31 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingVM("stuck-error", time.Minute)
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
		`{"class":"timeout","count":1,"firstFailure":%q,"submitted":true,"submitTime":%q}`, first, first)}
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{state: infrav1beta1.MachineStateReleasing}
	if _, _, err := runRelease(t, r, mm, svc); err != nil {
		t.Fatal(err)
	}
	cond := conditions.Get(mm, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Status != corev1.ConditionFalse || cond.Severity != clusterv1.ConditionSeverityError {
		t.Fatalf("condition=%+v, want the stuck Error condition", cond)
	}
}

func TestReleaseSubmittedPollOrphansOnOutOfServiceParent(t *testing.T) {
	first := time.Now().Add(-31 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingVM("poll-orphan", 31*time.Minute)
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
		`{"class":"timeout","count":1,"firstFailure":%q,"eligibleSince":%q,"submitted":true,"submitTime":%q}`, first, first, first)}
	r, _ := newReleaseTestReconciler(t, mm, true)
	svc := &fakeReleaseService{
		parent: maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule, maint.TagHostOutOfService}, PowerState: "on"},
		state:  infrav1beta1.MachineStateDeployed,
	}
	_, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || !orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
}

// An ambiguous submit (MAAS 500 or timeout) is followed by a state read, not
// another submit, so it waits the poll interval, not the submit backoff. In the
// T3 lab run the fourth attempt backed off ~9m while MAAS had already rolled the
// release back, and an orphan that was due came 12m53s late.
func TestReleaseAmbiguousSubmitPollsSoon(t *testing.T) {
	// Lab timings: 10m orphan grace, failures began 12m ago (inside the 30m
	// retry budget, so ReleaseStuck does not apply).
	first := time.Now().Add(-12 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingVM("ambiguous", 12*time.Minute)
	// Three failed attempts already: the submit backoff for the fourth is 8m.
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
		`{"class":"failed-releasing","count":3,"firstFailure":%q,"eligibleSince":%q}`, first, first)}
	r, _ := newReleaseTestReconciler(t, mm, true)
	r.OutOfServiceParentReleaseGrace = 10 * time.Minute
	// The parent has no verdict yet, so the window is open but nothing orphans
	// before the submit; the verdict lands before the poll.
	svc := &fakeReleaseService{
		parent:     maasmachine.ParentHostInfo{SystemID: "host-1", PowerState: "on"},
		state:      infrav1beta1.MachineStateDeployed,
		releaseErr: errors.New("status: 500, message: ExitError: exit status 1"),
	}
	res, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned {
		t.Fatalf("an ambiguous submit must poll before orphaning: orphaned=%v err=%v", orphaned, err)
	}
	svc.parent = maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule, maint.TagHostOutOfService}, PowerState: "on"}
	if res.after > 72*time.Second {
		t.Fatalf("requeue after an ambiguous submit = %s, want the poll interval, not the submit backoff", res.after)
	}
	state := r.loadReleaseAttempts(mm)
	if next, perr := time.Parse(time.RFC3339, state.NextAttempt); perr != nil || time.Until(next) > 73*time.Second {
		t.Fatalf("nextAttempt=%q, want about one poll interval away", state.NextAttempt)
	}

	// The poll finds MAAS rolled the release back (Deployed): the window is long
	// open, so the VM is orphaned on this poll, not one backoff later.
	_, orphaned, err = runRelease(t, r, allowReleaseNow(t, r, "ambiguous"), svc)
	if err != nil || !orphaned {
		t.Fatalf("the poll after an ambiguous submit must orphan when eligible: orphaned=%v err=%v", orphaned, err)
	}
	if svc.releaseCalls != 1 {
		t.Fatalf("release calls=%d, want no second submit before the poll", svc.releaseCalls)
	}
}

// A rolled-back release waits the submit backoff before the next attempt, and
// the orphan check runs only on that attempt. In the TC9 upgrade run the orphan
// window opened during an 8m backoff and the orphan came 8m32s late. The retry
// now wakes when the window opens, unless the backoff ends first.
func TestReleaseRetryWakesWhenOrphanWindowOpens(t *testing.T) {
	outOfService := maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule, maint.TagHostOutOfService}, PowerState: "on"}
	live := maasmachine.ParentHostInfo{SystemID: "host-1", PowerState: "on"}
	for _, tc := range []struct {
		name     string
		count    int           // failed attempts so far; the backoff is 1, 2, 4, 8, then 10m (±20%)
		eligible time.Duration // age of the orphan sequence; the window opens at 10m
		parent   maasmachine.ParentHostInfo
		min, max time.Duration
	}{
		// 8m backoff, window opens in 3m: wake at the window.
		{"window opens before the backoff ends", 4, 7 * time.Minute, outOfService, 2*time.Minute + 50*time.Second, 3*time.Minute + 2*time.Second},
		// 1m backoff, window opens in 7m: the backoff is unchanged.
		{"backoff ends first", 1, 3 * time.Minute, outOfService, 48 * time.Second, 72 * time.Second},
		// Window already open but the parent is live: no orphan, normal backoff.
		{"window open, parent live", 4, 12 * time.Minute, live, 384 * time.Second, 576 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := time.Now().Add(-tc.eligible).UTC().Format(time.RFC3339)
			mm := deletingVM("rollback", tc.eligible)
			mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
				`{"class":"submitted","count":%d,"firstFailure":%q,"eligibleSince":%q,"submitted":true,"submitTime":%q}`,
				tc.count, first, first, first)}
			r, _ := newReleaseTestReconciler(t, mm, true)
			r.OutOfServiceParentReleaseGrace = 10 * time.Minute
			// MAAS rolled the release back to Deployed.
			svc := &fakeReleaseService{parent: tc.parent, state: infrav1beta1.MachineStateDeployed}
			res, orphaned, err := runRelease(t, r, mm, svc)
			if err != nil || orphaned {
				t.Fatalf("orphaned=%v err=%v", orphaned, err)
			}
			if res.after < tc.min || res.after > tc.max {
				t.Fatalf("requeue=%s, want %s to %s", res.after, tc.min, tc.max)
			}
			state := r.loadReleaseAttempts(mm)
			next, perr := time.Parse(time.RFC3339, state.NextAttempt)
			if perr != nil || time.Until(next) > tc.max+time.Second {
				t.Fatalf("nextAttempt=%q, want within %s", state.NextAttempt, tc.max)
			}
		})
	}
}

// The reconcile that wakes when the orphan window opens orphans before it
// submits again (review on #491). A new submit would wait a poll interval for
// the check, and an ineligible answer such as a 409 would reset the window.
func TestReleaseWakeOrphansBeforeResubmit(t *testing.T) {
	first := time.Now().Add(-11 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingVM("woken", 11*time.Minute)
	// State a failed poll leaves behind: release not in flight, eligible class.
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
		`{"class":"failed-releasing","count":4,"firstFailure":%q,"eligibleSince":%q}`, first, first)}
	r, _ := newReleaseTestReconciler(t, mm, true)
	r.OutOfServiceParentReleaseGrace = 10 * time.Minute
	svc := &fakeReleaseService{
		parent:     maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule, maint.TagHostOutOfService}, PowerState: "on"},
		state:      infrav1beta1.MachineStateDeployed,
		releaseErr: errors.New("status: 409 conflict"),
	}
	_, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || !orphaned {
		t.Fatalf("orphaned=%v err=%v, want the orphan on the woken reconcile", orphaned, err)
	}
	if svc.releaseCalls != 0 {
		t.Fatalf("release calls=%d, want no new submit before the orphan", svc.releaseCalls)
	}
}

// With the parent still live, the woken reconcile submits again as before.
func TestReleaseWakeResubmitsWhenParentLive(t *testing.T) {
	first := time.Now().Add(-11 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingVM("woken-live", 11*time.Minute)
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
		`{"class":"failed-releasing","count":4,"firstFailure":%q,"eligibleSince":%q}`, first, first)}
	r, _ := newReleaseTestReconciler(t, mm, true)
	r.OutOfServiceParentReleaseGrace = 10 * time.Minute
	svc := &fakeReleaseService{
		parent: maasmachine.ParentHostInfo{SystemID: "host-1", PowerState: "on"},
		state:  infrav1beta1.MachineStateDeployed,
	}
	_, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	if svc.releaseCalls != 1 {
		t.Fatalf("release calls=%d, want the normal resubmit", svc.releaseCalls)
	}
}

// An orphan declined in the first second after the window opens (the parent is
// live) keeps the normal backoff instead of retrying within a second (review on
// #491).
func TestReleaseDeclinedOrphanKeepsBackoff(t *testing.T) {
	// The window opened up to a second ago (EligibleSince has second precision).
	first := time.Now().Truncate(time.Second).Add(-10 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingVM("declined", 10*time.Minute)
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
		`{"class":"submitted","count":4,"firstFailure":%q,"eligibleSince":%q,"submitted":true,"submitTime":%q}`,
		first, first, first)}
	r, _ := newReleaseTestReconciler(t, mm, true)
	r.OutOfServiceParentReleaseGrace = 10 * time.Minute
	svc := &fakeReleaseService{
		parent: maasmachine.ParentHostInfo{SystemID: "host-1", PowerState: "on"},
		state:  infrav1beta1.MachineStateDeployed,
	}
	res, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	if res.after < 384*time.Second {
		t.Fatalf("requeue=%s, want the 8m backoff (±20%%)", res.after)
	}
}

// The retry budget counts from the first failure and the orphan window from the
// first eligible one. When the budget runs out first, ReleaseStuck stretches the
// wait to MaxBackoff, but the wake for the orphan window still applies (review
// on #491).
func TestReleaseStuckKeepsOrphanWake(t *testing.T) {
	firstFailure := time.Now().Add(-31 * time.Minute).UTC().Format(time.RFC3339)
	eligible := time.Now().Add(-7 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingVM("stuck-wake", 31*time.Minute)
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
		`{"class":"submitted","count":4,"firstFailure":%q,"eligibleSince":%q,"submitted":true,"submitTime":%q}`,
		firstFailure, eligible, eligible)}
	r, _ := newReleaseTestReconciler(t, mm, true)
	r.OutOfServiceParentReleaseGrace = 10 * time.Minute
	svc := &fakeReleaseService{
		parent: maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule, maint.TagHostOutOfService}, PowerState: "on"},
		state:  infrav1beta1.MachineStateDeployed,
	}
	res, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	if !r.loadReleaseAttempts(mm).StuckNotified {
		t.Fatal("want ReleaseStuck reported: the budget is spent")
	}
	if res.after < 2*time.Minute+50*time.Second || res.after > 3*time.Minute+2*time.Second {
		t.Fatalf("requeue=%s, want the orphan window (~3m), not MaxBackoff", res.after)
	}
}

// Review on #474: a MAAS 5xx while releasing a VM counts toward the parent
// host's placement cooldown for the cluster; a timeout does not.
func TestReleaseServerErrorCountsTowardParentCooldown(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		counts bool
	}{
		{"server error", errors.New("status: 500, message: ExitError: exit status 1"), true},
		{"timeout", errors.New("context deadline exceeded"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mm := deletingVM("rel-5xx", time.Minute)
			r, _ := newReleaseTestReconciler(t, mm, true)
			ms := newReleaseMachineScope(mm)
			ms.ClusterScope = &scope.ClusterScope{Logger: logr.Discard(),
				Cluster: &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "wlc", Namespace: "default", UID: "uid-1"}}}
			svc := &fakeReleaseService{parent: maasmachine.ParentHostInfo{SystemID: "host-1", Hostname: "bm-host-1", PowerState: "on"}, releaseErr: tc.err}
			if _, _, err := r.releaseMachineWithPolicy(context.Background(), ms, nil, svc, &infrav1beta1.Machine{ID: "vm-rel-5xx"}, infrav1beta1.EraseModeFull); err != nil {
				t.Fatal(err)
			}
			cm := &corev1.ConfigMap{}
			gerr := r.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: placementConfigMapPrefix + "wlc"}, cm)
			if tc.counts {
				if gerr != nil || !strings.Contains(cm.Data[placementConfigMapKey], `"host-1":{"name":"bm-host-1","failures":1}`) {
					t.Fatalf("a release 5xx must count once against host-1: err=%v data=%v", gerr, cm.Data)
				}
			} else if gerr == nil {
				t.Fatalf("a release timeout must not be counted: %v", cm.Data)
			}
		})
	}
}

func TestReleaseStateReadTimeoutIsRetriedAndRecorded(t *testing.T) {
	mm := deletingVM("state-timeout", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{stateErr: errors.New("context deadline exceeded")}
	res, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned || res.IsZero() {
		t.Fatalf("res=%+v orphaned=%v err=%v", res, orphaned, err)
	}
	if svc.releaseCalls != 0 {
		t.Fatalf("release calls=%d, want none when the state read fails", svc.releaseCalls)
	}
	state := r.loadReleaseAttempts(mm)
	if state.Count != 1 || state.NextAttempt == "" {
		t.Fatalf("state=%+v, want the state read recorded with a retry deadline", state)
	}
}

func TestReleaseGuestRetryTimeoutMarksSubmitted(t *testing.T) {
	mm := deletingVM("guest-timeout", time.Minute)
	mm.Annotations = map[string]string{SkipEvacuationAnnotation: "true"}
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{
		parent: maasmachine.ParentHostInfo{SystemID: "host-1", PowerState: "on"},
		releaseSeq: []error{
			errors.New("status: 400: VM hosts must be removed first"),
			errors.New("context deadline exceeded"),
		},
	}
	r.listGuestVMsFunc = func(context.Context, *scope.ClusterScope, string, time.Duration) ([]guestVM, error) {
		return []guestVM{{SystemID: "g1"}}, nil
	}
	r.deleteGuestVMsFunc = func(context.Context, *scope.ClusterScope, []guestVM, time.Duration) error { return nil }
	_, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	state := r.loadReleaseAttempts(mm)
	if !state.Submitted || state.Class != releaseClassTimeout || state.NextAttempt == "" {
		t.Fatalf("state=%+v, want submitted timeout with a retry deadline", state)
	}
}

func TestReleaseGuestRetry404Completes(t *testing.T) {
	mm := deletingVM("guest-404", time.Minute)
	mm.Annotations = map[string]string{SkipEvacuationAnnotation: "true"}
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{
		parent: maasmachine.ParentHostInfo{SystemID: "host-1", PowerState: "on"},
		releaseSeq: []error{
			errors.New("status: 400: VM hosts must be removed first"),
			errors.New("status: 404"),
		},
	}
	r.listGuestVMsFunc = func(context.Context, *scope.ClusterScope, string, time.Duration) ([]guestVM, error) {
		return []guestVM{{SystemID: "g1"}}, nil
	}
	r.deleteGuestVMsFunc = func(context.Context, *scope.ClusterScope, []guestVM, time.Duration) error { return nil }
	_, orphaned, err := runRelease(t, r, mm, svc)
	if err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	cond := conditions.Get(mm, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Status != corev1.ConditionTrue || cond.Reason != infrav1beta1.ReleaseCompleteReason {
		t.Fatalf("condition=%+v, want release complete", cond)
	}
}

func TestEraseSelection(t *testing.T) {
	mm := deletingVM("erase", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{}
	_, _, _ = runRelease(t, r, mm, svc)
	if svc.lastOpts.EraseMode != infrav1beta1.EraseModeFull {
		t.Fatalf("erase mode=%q", svc.lastOpts.EraseMode)
	}
}

func TestAttemptsAnnotationRoundTrip(t *testing.T) {
	mm := deletingVM("annotation", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	state := releaseAttempts{Class: releaseClassServerError, Count: 2, FirstFailure: time.Now().UTC().Format(time.RFC3339)}
	r.saveReleaseAttempts(context.Background(), mm, state)
	raw := mm.Annotations[ReleaseAttemptsAnnotation]
	var got releaseAttempts
	if err := json.Unmarshal([]byte(raw), &got); err != nil || got.Count != 2 {
		t.Fatalf("annotation=%q err=%v", raw, err)
	}
}

func TestGuestNames(t *testing.T) {
	if got := guestNames(nil); got != "none" {
		t.Fatal(got)
	}
	if got := guestNames([]guestVM{{SystemID: "a"}, {SystemID: "b", Name: "vm-b"}}); !strings.Contains(got, "vm-b") {
		t.Fatal(got)
	}
}

// A pre-submit state read that fails never reached the release API, so it must
// not start the orphan-eligible window.
func TestReleasePreSubmitReadFailureDoesNotStartWindow(t *testing.T) {
	mm := deletingVM("presubmit-read", time.Minute)
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{stateErr: errors.New("unexpected status: 500")}

	if _, orphaned, err := runRelease(t, r, mm, svc); err != nil || orphaned {
		t.Fatalf("orphaned=%v err=%v", orphaned, err)
	}
	state := r.loadReleaseAttempts(mm)
	if state.EligibleSince != "" {
		t.Fatalf("a read failure must not open the window: %+v", state)
	}
	if state.Class != releaseClassStateRead || state.Count != 1 {
		t.Fatalf("state=%+v, want one state-read observation", state)
	}
}

// A polling read that fails with a 5xx or a refused connection is an observation
// too: it must preserve a window that confirmed release failures already opened.
func TestReleasePollReadErrorKeepsFailureWindow(t *testing.T) {
	first := time.Now().Add(-10 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingVM("poll-read-err", 10*time.Minute)
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
		`{"class":"timeout","count":1,"firstFailure":%q,"eligibleSince":%q,"submitted":true,"submitTime":%q}`,
		first, first, first)}
	r, _ := newReleaseTestReconciler(t, mm, false)
	svc := &fakeReleaseService{stateErr: errors.New("unexpected status: 500")}

	if _, _, err := runRelease(t, r, mm, svc); err != nil {
		t.Fatal(err)
	}
	state := r.loadReleaseAttempts(mm)
	if state.EligibleSince != first {
		t.Fatalf("window was reset by a read failure: %+v", state)
	}
}

// An accepted submit is not a completed release, so it must keep a window that
// is already running rather than restarting the grace period on every retry.
func TestReleaseAcceptedSubmitKeepsFailureWindow(t *testing.T) {
	first := time.Now().Add(-10 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingVM("submit-keeps-window", 10*time.Minute)
	mm.Annotations = map[string]string{ReleaseAttemptsAnnotation: fmt.Sprintf(
		`{"class":"server_error","count":2,"firstFailure":%q,"eligibleSince":%q}`,
		first, first)}
	r, _ := newReleaseTestReconciler(t, mm, false)

	state := r.markReleaseSubmitted(context.Background(), mm, releaseClassSubmitted, "host-1")
	if state.EligibleSince != first {
		t.Fatalf("an accepted submit cleared the window: %+v", state)
	}
	if !state.SubmitOK || !state.Submitted {
		t.Fatalf("submit markers not set: %+v", state)
	}
}

// PCP-8345: the orphan keeps its static IP in MAAS, and the replacement Machine
// gets the same address from the pool, so the orphan step frees it. Whatever the
// IP step reports, the VM is still orphaned and the event says what happened.
func TestOrphanReleasesStaticIP(t *testing.T) {
	const ip = "10.11.150.232"
	for _, tc := range []struct {
		name      string
		staticIP  string
		svc       fakeReleaseService
		wantCalls int
		wantEvent string
	}{
		{name: "released when the parent is off", staticIP: ip, svc: fakeReleaseService{ipReleased: true},
			wantCalls: 1, wantEvent: "static IP 10.11.150.232 released in MAAS, delete the VM before powering host-1 back on"},
		{name: "kept with the reason the service gives", staticIP: ip,
			svc:       fakeReleaseService{ipReason: `parent host-1 power is "on", not off; the VM may still be running`},
			wantCalls: 1, wantEvent: `static IP 10.11.150.232 kept: parent host-1 power is "on", not off`},
		{name: "a failed release is reported as unconfirmed and does not block the orphan", staticIP: ip,
			svc:       fakeReleaseService{ipErr: errors.New("status: 403")},
			wantCalls: 1, wantEvent: "static IP 10.11.150.232 release unconfirmed: status: 403; keep host-1 off and delete the VM before powering it back on"},
		{name: "no static IP, no call", wantCalls: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mm := deletingVM("cp", 31*time.Minute)
			if tc.staticIP != "" {
				mm.Spec.StaticIP = &infrav1beta1.StaticIPConfig{IP: tc.staticIP}
			}
			markEligibleSince(mm, 31*time.Minute)
			r, _ := newReleaseTestReconciler(t, mm, true)
			rec := record.NewFakeRecorder(20)
			r.Recorder = rec
			svc := tc.svc
			svc.parent = maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule}}
			svc.power = "off"
			svc.releaseErr = errors.New("status: 500 UNHANDLED")
			if _, orphaned, err := runRelease(t, r, mm, &svc); err != nil || orphaned {
				t.Fatalf("submit must poll before orphaning: orphaned=%v err=%v", orphaned, err)
			}
			svc.state = infrav1beta1.MachineStateDeployed
			svc.releaseErr = nil
			got := allowReleaseNow(t, r, "cp")
			_, orphaned, err := runRelease(t, r, got, &svc)
			if err != nil || !orphaned {
				t.Fatalf("the VM must be orphaned whatever the IP step reports: orphaned=%v err=%v", orphaned, err)
			}
			if controllerutil.ContainsFinalizer(got, infrav1beta1.MachineFinalizer) {
				t.Fatal("finalizer was not removed")
			}
			if svc.ipCalls != tc.wantCalls {
				t.Fatalf("IP release calls=%d want %d", svc.ipCalls, tc.wantCalls)
			}
			if tc.wantCalls > 0 && (svc.lastIP != ip || svc.lastIPParent != "host-1") {
				t.Fatalf("released %q on parent %q", svc.lastIP, svc.lastIPParent)
			}
			event := orphanEvent(t, rec)
			if tc.wantEvent != "" && !strings.Contains(event, tc.wantEvent) {
				t.Fatalf("event %q does not contain %q", event, tc.wantEvent)
			}
			if tc.wantCalls == 0 && strings.Contains(event, "static IP") {
				t.Fatalf("event mentions a static IP the machine does not have: %q", event)
			}
		})
	}
}

func orphanEvent(t *testing.T, rec *record.FakeRecorder) string {
	t.Helper()
	for {
		select {
		case e := <-rec.Events:
			if strings.Contains(e, VMRecordOrphanedEvent) {
				return e
			}
		default:
			t.Fatal("no VMRecordOrphaned event")
			return ""
		}
	}
}
