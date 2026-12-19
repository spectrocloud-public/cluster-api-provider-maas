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
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	conditions "sigs.k8s.io/cluster-api/util/conditions/deprecated/v1beta1"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
)

func newDeleteGuardReconciler(t *testing.T, mm *infrav1beta1.MaasMachine) (*MaasMachineReconciler, *scope.MachineScope) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := infrav1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&infrav1beta1.MaasMachine{}).
		WithObjects(mm).
		Build()
	r := &MaasMachineReconciler{
		Client: c, Log: logr.Discard(), Recorder: record.NewFakeRecorder(32),
		ReleaseAPITimeout: time.Second, ReleaseRetryBudget: 30 * time.Minute,
		OutOfServiceParentReleaseGrace: 30 * time.Minute,
	}
	ms := &scope.MachineScope{Logger: logr.Discard(), MaasMachine: mm, Machine: &clusterv1.Machine{}}
	return r, ms
}

func deletingMaasMachine(finalizers ...string) *infrav1beta1.MaasMachine {
	now := metav1.NewTime(time.Now().Add(-time.Minute))
	return &infrav1beta1.MaasMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "delete-guard",
			Namespace:         "default",
			DeletionTimestamp: &now,
			Finalizers:        finalizers,
		},
	}
}

// Once this controller has released its own finalizer (as orphaning does), it must
// not touch MAAS again even if another finalizer keeps the object around.
func TestReconcileDeleteStopsAfterControllerFinalizerReleased(t *testing.T) {
	mm := deletingMaasMachine("example.com/other")
	mm.Annotations = map[string]string{
		ReleaseAttemptsAnnotation: `{"class":"failed-releasing","count":2,"firstFailure":"2026-12-08T00:00:00Z"}`,
	}
	r, ms := newDeleteGuardReconciler(t, mm)
	lookups := 0
	r.machineLookup = func(context.Context, *scope.MachineScope) (*infrav1beta1.Machine, error) {
		lookups++
		return nil, errors.New("lookup must not run after the controller finalizer is released")
	}

	res, err := r.reconcileDelete(context.Background(), ms, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.IsZero() {
		t.Fatalf("expected no requeue, got %+v", res)
	}
	if lookups != 0 {
		t.Fatalf("MAAS lookup ran %d times after the controller finalizer was released", lookups)
	}
	if len(mm.Finalizers) != 1 || mm.Finalizers[0] != "example.com/other" {
		t.Fatalf("finalizers changed: %v", mm.Finalizers)
	}
}

// A MAAS lookup failure on the delete path is an observation: it backs off, counts
// against the budget and never orphans.
func TestReconcileDeleteLookupFailureIsAnObservation(t *testing.T) {
	mm := deletingMaasMachine(infrav1beta1.MachineFinalizer)
	r, ms := newDeleteGuardReconciler(t, mm)
	r.machineLookup = func(context.Context, *scope.MachineScope) (*infrav1beta1.Machine, error) {
		return nil, errors.New("status: 503, message: service unavailable")
	}

	res, err := r.reconcileDelete(context.Background(), ms, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("expected a backoff requeue, got %+v", res)
	}

	var state releaseAttempts
	if err := json.Unmarshal([]byte(mm.Annotations[ReleaseAttemptsAnnotation]), &state); err != nil {
		t.Fatalf("release attempts not recorded: %v", err)
	}
	if state.Class != releaseClassStateRead {
		t.Fatalf("class = %q, want %q", state.Class, releaseClassStateRead)
	}
	if state.Count != 1 {
		t.Fatalf("count = %d, want 1", state.Count)
	}
	if state.FirstFailure == "" {
		t.Fatal("first failure not recorded, retry budget cannot start")
	}
	if state.Submitted {
		t.Fatal("a failed lookup must not mark the release as submitted")
	}

	cond := conditions.Get(mm, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Status != corev1.ConditionFalse {
		t.Fatalf("expected ReleaseReady=False, got %+v", cond)
	}
	if cond.Reason == infrav1beta1.OrphanedOnOutOfServiceParentReason {
		t.Fatalf("a read failure must not orphan: %+v", cond)
	}
}

// The policy's persisted deadline must be honoured before the lookup, so a
// persistent read failure cannot reconcile in a tight loop.
func TestReconcileDeleteHonorsPersistedDeadlineBeforeLookup(t *testing.T) {
	next := time.Now().Add(2 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingMaasMachine(infrav1beta1.MachineFinalizer)
	mm.Annotations = map[string]string{
		ReleaseAttemptsAnnotation: fmt.Sprintf(`{"class":"state-read","count":1,"firstFailure":%q,"nextAttempt":%q}`, next, next),
	}
	r, ms := newDeleteGuardReconciler(t, mm)
	lookups := 0
	r.machineLookup = func(context.Context, *scope.MachineScope) (*infrav1beta1.Machine, error) {
		lookups++
		return nil, errors.New("lookup must be deferred")
	}

	res, err := r.reconcileDelete(context.Background(), ms, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if lookups != 0 {
		t.Fatalf("MAAS lookup ran %d times before the persisted deadline", lookups)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("expected a requeue at the persisted deadline, got %+v", res)
	}
}

// Past the retry budget a persistent lookup failure must surface as an Error
// condition and a single ReleaseStuck event.
func TestReconcileDeleteLookupFailureReportsStuck(t *testing.T) {
	first := time.Now().Add(-10 * time.Minute).UTC().Format(time.RFC3339)
	mm := deletingMaasMachine(infrav1beta1.MachineFinalizer)
	mm.Annotations = map[string]string{
		ReleaseAttemptsAnnotation: fmt.Sprintf(`{"class":"submitted","count":1,"submitted":true,"submitOK":true,"firstFailure":%q,"submitTime":%q}`, first, first),
	}
	r, ms := newDeleteGuardReconciler(t, mm)
	r.ReleaseRetryBudget = time.Minute
	r.machineLookup = func(context.Context, *scope.MachineScope) (*infrav1beta1.Machine, error) {
		return nil, errors.New("status: 503, message: service unavailable")
	}

	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}

	cond := conditions.Get(mm, infrav1beta1.ReleaseReadyCondition)
	if cond == nil || cond.Severity != clusterv1.ConditionSeverityError {
		t.Fatalf("expected Error severity past the budget, got %+v", cond)
	}
	if cond.Reason != infrav1beta1.ReleaseFailedReason {
		t.Fatalf("reason = %q, want %q", cond.Reason, infrav1beta1.ReleaseFailedReason)
	}

	// Clear the persisted deadline and reconcile again: the event must not repeat.
	var state releaseAttempts
	if err := json.Unmarshal([]byte(mm.Annotations[ReleaseAttemptsAnnotation]), &state); err != nil {
		t.Fatalf("release attempts not recorded: %v", err)
	}
	state.NextAttempt = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	mm.Annotations[ReleaseAttemptsAnnotation] = string(raw)
	if _, err := r.reconcileDelete(context.Background(), ms, nil); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}

	stuck := 0
	events := r.Recorder.(*record.FakeRecorder).Events
	for {
		select {
		case e := <-events:
			if strings.Contains(e, ReleaseStuckEvent) {
				stuck++
			}
		default:
			if stuck != 1 {
				t.Fatalf("ReleaseStuck events = %d, want exactly 1", stuck)
			}
			return
		}
	}
}
