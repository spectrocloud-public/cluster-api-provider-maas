package controllers

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions/deprecated/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

type fakeBrokenMarker struct {
	markDelay time.Duration
	markErr   error
	power     string
	state     infrav1beta1.MachineState
	readErr   error
	marks     int
	comments  []string
}

func (f *fakeBrokenMarker) MarkBroken(_ context.Context, _ string, comment string, _ time.Duration) error {
	f.marks++
	f.comments = append(f.comments, comment)
	time.Sleep(f.markDelay)
	return f.markErr
}

func (f *fakeBrokenMarker) PowerAndState(context.Context, string, time.Duration) (string, infrav1beta1.MachineState, error) {
	return f.power, f.state, f.readErr
}

// outOfServiceDeleteFixture is a deleting MaasMachine whose evacuation finished
// on an out-of-service host: only the MaasMachine finalizer is left.
func outOfServiceDeleteFixture(t *testing.T, markBroken bool, marker *fakeBrokenMarker) (*MaasMachineReconciler, *scope.MachineScope, *record.FakeRecorder, func() *infrav1beta1.MaasMachine) {
	t.Helper()
	now := metav1.Now()
	mm := &infrav1beta1.MaasMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "host",
			Namespace:         "default",
			Finalizers:        []string{infrav1beta1.MachineFinalizer},
			DeletionTimestamp: &now,
			Annotations:       map[string]string{HostOutOfServiceAnnotation: "op-1"},
		},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")},
	}
	c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).
		WithStatusSubresource(&infrav1beta1.MaasMachine{}).WithObjects(mm).Build()
	stored := &infrav1beta1.MaasMachine{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "host"}, stored); err != nil {
		t.Fatal(err)
	}
	recorder := record.NewFakeRecorder(10)
	r := &MaasMachineReconciler{Client: c, Log: logr.Discard(), Recorder: recorder, MarkOutOfServiceHostBroken: markBroken}
	r.brokenMarker = func(*scope.MachineScope) hostBrokenMarker { return marker }
	ms := &scope.MachineScope{Logger: logr.Discard(), MaasMachine: stored, Machine: &clusterv1.Machine{}}
	return r, ms, recorder, func() *infrav1beta1.MaasMachine { return stored }
}

func backdateMarkBroken(t *testing.T, mm *infrav1beta1.MaasMachine, field string, by time.Duration) {
	t.Helper()
	var st markBrokenState
	_ = json.Unmarshal([]byte(mm.Annotations[OutOfServiceHostMarkBrokenAnnotation]), &st)
	old := time.Now().UTC().Add(-by).Format(time.RFC3339)
	switch field {
	case "first":
		st.FirstAttempt = old
	case "marked":
		st.MarkedAt = old
	}
	raw, _ := json.Marshal(st)
	mm.Annotations[OutOfServiceHostMarkBrokenAnnotation] = string(raw)
}

func releaseReady(mm *infrav1beta1.MaasMachine) (string, string) {
	c := v1beta1.Get(mm, infrav1beta1.ReleaseReadyCondition)
	if c == nil {
		return "", ""
	}
	return c.Reason, c.Message
}

func drainRecorder(rec *record.FakeRecorder) string {
	var b strings.Builder
	for {
		select {
		case e := <-rec.Events:
			b.WriteString(e + "\n")
		default:
			return b.String()
		}
	}
}

func TestMarkBrokenPoweredOff(t *testing.T) {
	marker := &fakeBrokenMarker{power: "off", state: "Broken"}
	r, ms, rec, mm := outOfServiceDeleteFixture(t, true, marker)

	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatal(err)
	}
	if marker.marks != 1 || !strings.Contains(marker.comments[0], "opID op-1") {
		t.Fatalf("MarkBroken must be called once with the opID: marks=%d comments=%v", marker.marks, marker.comments)
	}
	if controllerutil.ContainsFinalizer(mm(), infrav1beta1.MachineFinalizer) {
		t.Fatal("finalizer must be removed once the host is Broken and off")
	}
	reason, msg := releaseReady(mm())
	if reason != infrav1beta1.HostMarkedBrokenReason || !strings.Contains(msg, "marked Broken in MAAS and powered off") {
		t.Fatalf("condition = %s %q", reason, msg)
	}
	if ev := drainRecorder(rec); !strings.Contains(ev, "Normal "+infrav1beta1.HostMarkedBrokenReason) || !strings.Contains(ev, "powered off") {
		t.Fatalf("event: %s", ev)
	}
}

func TestMarkBrokenWaitsForPowerOffThenWarns(t *testing.T) {
	marker := &fakeBrokenMarker{power: "on", state: "Broken"}
	r, ms, rec, mm := outOfServiceDeleteFixture(t, true, marker)

	res, err := r.reconcileDelete(context.Background(), ms, nil)
	if err != nil || res.RequeueAfter == 0 {
		t.Fatalf("must wait for power-off: res=%v err=%v", res, err)
	}
	if !controllerutil.ContainsFinalizer(mm(), infrav1beta1.MachineFinalizer) {
		t.Fatal("finalizer must stay while power-off is awaited")
	}
	// A second pass within the window resumes: MarkBroken is not repeated.
	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatal(err)
	}
	if marker.marks != 1 {
		t.Fatalf("MarkBroken must not be repeated once accepted, marks=%d", marker.marks)
	}

	backdateMarkBroken(t, mm(), "marked", 3*time.Minute)
	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatal(err)
	}
	if controllerutil.ContainsFinalizer(mm(), infrav1beta1.MachineFinalizer) {
		t.Fatal("finalizer must be removed after the power window")
	}
	reason, msg := releaseReady(mm())
	if reason != infrav1beta1.HostMarkBrokenUnconfirmedReason || !strings.Contains(msg, "(power=on, status=Broken)") ||
		!strings.Contains(msg, "not confirmed fenced") {
		t.Fatalf("condition = %s %q", reason, msg)
	}
	if ev := drainRecorder(rec); !strings.Contains(ev, "not confirmed fenced") {
		t.Fatalf("event: %s", ev)
	}
}

func TestMarkBrokenFailureLeavesHostAllocated(t *testing.T) {
	marker := &fakeBrokenMarker{markErr: errors.New("status: 400, VM hosts must be removed first"),
		power: "unknown", state: infrav1beta1.MachineStateDeployed}
	r, ms, _, mm := outOfServiceDeleteFixture(t, true, marker)

	res, err := r.reconcileDelete(context.Background(), ms, nil)
	if err != nil || res.RequeueAfter == 0 {
		t.Fatalf("a failed MarkBroken must be retried: res=%v err=%v", res, err)
	}
	if !controllerutil.ContainsFinalizer(mm(), infrav1beta1.MachineFinalizer) {
		t.Fatal("finalizer must stay while MarkBroken is retried")
	}

	backdateMarkBroken(t, mm(), "first", 3*time.Minute)
	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatal(err)
	}
	if controllerutil.ContainsFinalizer(mm(), infrav1beta1.MachineFinalizer) {
		t.Fatal("a MAAS failure must not block the cluster past the retry window")
	}
	reason, msg := releaseReady(mm())
	if reason != infrav1beta1.HostLeftAllocatedReason || !strings.Contains(msg, "marking it Broken in MAAS failed") ||
		!strings.Contains(msg, "VM hosts must be removed first") {
		t.Fatalf("condition = %s %q", reason, msg)
	}
	// The host was never powered off: the operator must be told to fence it,
	// with the state MAAS reports.
	for _, want := range []string{"status=Deployed, power=unknown", "not confirmed powered off", "power it off out of band"} {
		if !strings.Contains(strings.ToLower(msg), strings.ToLower(want)) {
			t.Fatalf("message must contain %q: %q", want, msg)
		}
	}
}

// MarkBroken kept failing, but MAAS does show the host Broken and off: that is a
// fenced host and is reported as such.
func TestMarkBrokenFailureButBrokenAndOffIsMarkedBroken(t *testing.T) {
	marker := &fakeBrokenMarker{markErr: errors.New("status: 500, transient"), power: "off", state: infrav1beta1.MachineStateBroken}
	r, ms, _, mm := outOfServiceDeleteFixture(t, true, marker)

	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatal(err)
	}
	backdateMarkBroken(t, mm(), "first", 3*time.Minute)
	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatal(err)
	}
	if reason, msg := releaseReady(mm()); reason != infrav1beta1.HostMarkedBrokenReason || !strings.Contains(msg, "powered off") {
		t.Fatalf("condition = %s %q", reason, msg)
	}
}

func TestMarkBrokenDisabledLeavesHostAllocated(t *testing.T) {
	marker := &fakeBrokenMarker{power: "off"}
	r, ms, _, mm := outOfServiceDeleteFixture(t, false, marker)

	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatal(err)
	}
	if marker.marks != 0 {
		t.Fatalf("MarkBroken must not be called with the flag off, marks=%d", marker.marks)
	}
	if reason, msg := releaseReady(mm()); reason != infrav1beta1.HostLeftAllocatedReason || !strings.Contains(msg, "left allocated") ||
		!strings.Contains(msg, "power it off out of band") {
		t.Fatalf("condition = %s %q", reason, msg)
	}
}

// MAAS 3.6 mark_broken releases the machine; if the power-off fails (the BMC
// is unreachable) MAAS puts it back to Deployed. That is not a fenced host and
// must not be reported as Broken.
func TestMarkBrokenRevertedToDeployedIsUnconfirmed(t *testing.T) {
	marker := &fakeBrokenMarker{power: "error", state: infrav1beta1.MachineStateDeployed}
	r, ms, rec, mm := outOfServiceDeleteFixture(t, true, marker)

	if res, err := r.reconcileDelete(context.Background(), ms, nil); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("must wait inside the power window: res=%v err=%v", res, err)
	}
	backdateMarkBroken(t, mm(), "marked", 3*time.Minute)
	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatal(err)
	}
	reason, msg := releaseReady(mm())
	if reason != infrav1beta1.HostMarkBrokenUnconfirmedReason || !strings.Contains(msg, "power=error, status=Deployed") ||
		!strings.Contains(msg, "Power it off out of band") {
		t.Fatalf("condition = %s %q", reason, msg)
	}
	if ev := drainRecorder(rec); strings.Contains(ev, "marked Broken in MAAS and powered off") {
		t.Fatalf("a host back in Deployed must not be reported as Broken: %s", ev)
	}
}

// The power-off window starts after MAAS accepted MarkBroken, not before the call.
func TestMarkBrokenWindowStartsAfterTheCall(t *testing.T) {
	marker := &fakeBrokenMarker{power: "on", state: infrav1beta1.MachineStateBroken, markDelay: 1100 * time.Millisecond}
	r, ms, _, mm := outOfServiceDeleteFixture(t, true, marker)
	start := time.Now().UTC().Truncate(time.Second)
	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatal(err)
	}
	var st markBrokenState
	if err := json.Unmarshal([]byte(mm().Annotations[OutOfServiceHostMarkBrokenAnnotation]), &st); err != nil {
		t.Fatal(err)
	}
	marked, _ := time.Parse(time.RFC3339, st.MarkedAt)
	if marked.Before(start.Add(time.Second)) {
		t.Fatalf("markedAt %s must be taken after the call returned (start %s)", st.MarkedAt, start.Format(time.RFC3339))
	}
}
