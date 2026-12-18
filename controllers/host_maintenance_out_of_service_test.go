package controllers

import (
	"context"
	"testing"
	"time"

	"github.com/go-logr/logr"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	conditions "sigs.k8s.io/cluster-api/util/conditions/deprecated/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maint "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
)

func TestNodeUnreachableSignal(t *testing.T) {
	tests := []struct {
		name string
		cond *metav1.Condition
		want bool
	}{
		{name: "missing condition proves nothing", want: false},
		{name: "healthy", cond: &metav1.Condition{Status: metav1.ConditionTrue}, want: false},
		{name: "connection down is not an out-of-service signal", cond: &metav1.Condition{
			Status: metav1.ConditionFalse, Reason: clusterv1.MachineNodeConnectionDownReason,
		}, want: false},
		{name: "false is an out-of-service signal", cond: &metav1.Condition{Status: metav1.ConditionFalse}, want: true},
		{name: "unknown is an out-of-service signal", cond: &metav1.Condition{Status: metav1.ConditionUnknown}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			machine := &clusterv1.Machine{}
			if tt.cond != nil {
				tc := *tt.cond
				tc.Type = clusterv1.MachineNodeHealthyCondition
				machine.Status.Conditions = []metav1.Condition{tc}
			}
			if got, _ := nodeUnreachableSignal(machine); got != tt.want {
				t.Fatalf("nodeUnreachableSignal = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestLXDUnreachableSignal(t *testing.T) {
	tests := []struct {
		name  string
		state []string
		want  bool
	}{
		{name: "error alone", state: []string{"error"}, want: true},
		{name: "error plus unknown", state: []string{"error", "unknown"}, want: true},
		{name: "error plus on", state: []string{"error", "on"}, want: false},
		{name: "error plus off", state: []string{"error", "off"}, want: false},
		{name: "on only", state: []string{"on"}, want: false},
		{name: "unknown only", state: []string{"unknown"}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vms := make([]maint.Machine, 0, len(tt.state))
			for i, state := range tt.state {
				vms = append(vms, maint.Machine{SystemID: string(rune('a' + i)), PowerState: state})
			}
			if got := lxdUnreachableSignal(vms); got != tt.want {
				t.Fatalf("lxdUnreachableSignal = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestReconcileDeleteLeavesOutOfServiceHostAllocated(t *testing.T) {
	g := NewGomegaWithT(t)
	scheme := hmcTestScheme(t)
	mm := &infrav1beta1.MaasMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "host",
			Namespace:   "default",
			Finalizers:  []string{infrav1beta1.MachineFinalizer},
			Annotations: map[string]string{HostOutOfServiceAnnotation: "out-of-service-op"},
		},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&infrav1beta1.MaasMachine{}).
		WithObjects(mm).
		Build()
	var stored infrav1beta1.MaasMachine
	g.Expect(c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "host"}, &stored)).To(Succeed())
	recorder := record.NewFakeRecorder(10)
	r := &MaasMachineReconciler{Client: c, Log: logr.Discard(), Recorder: recorder}
	ms := &scope.MachineScope{
		Logger:      logr.Discard(),
		MaasMachine: &stored,
		Machine:     &clusterv1.Machine{},
	}

	_, err := r.reconcileDelete(context.Background(), ms, nil)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(controllerutil.ContainsFinalizer(&stored, infrav1beta1.MachineFinalizer)).To(BeFalse())
	cond := conditions.Get(&stored, infrav1beta1.ReleaseReadyCondition)
	g.Expect(cond).ToNot(BeNil())
	g.Expect(cond.Reason).To(Equal(infrav1beta1.HostLeftAllocatedReason))
	g.Expect(cond.Message).To(ContainSubstring("host-1"))
	select {
	case event := <-recorder.Events:
		g.Expect(event).To(ContainSubstring("Warning " + infrav1beta1.HostLeftAllocatedReason))
	default:
		t.Fatal("expected a HostLeftAllocated event")
	}
}

func TestNodeHealthySignalForNoSchedule(t *testing.T) {
	tests := []struct {
		name    string
		cond    *metav1.Condition
		healthy bool
	}{
		{name: "missing leaves placement alone", healthy: true},
		{name: "true", cond: &metav1.Condition{Status: metav1.ConditionTrue}, healthy: true},
		{name: "connection down", cond: &metav1.Condition{
			Status: metav1.ConditionFalse, Reason: clusterv1.MachineNodeConnectionDownReason,
		}, healthy: true},
		{name: "false", cond: &metav1.Condition{Status: metav1.ConditionFalse}, healthy: false},
		{name: "unknown", cond: &metav1.Condition{Status: metav1.ConditionUnknown}, healthy: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			machine := &clusterv1.Machine{}
			if tt.cond != nil {
				tc := *tt.cond
				tc.Type = clusterv1.MachineNodeHealthyCondition
				machine.Status.Conditions = []metav1.Condition{tc}
			}
			if got, _ := nodeHealthySignal(machine); got != tt.healthy {
				t.Fatalf("nodeHealthySignal = %v, want %v", got, tt.healthy)
			}
		})
	}
}

func TestUnhealthyNoScheduleStartsClock(t *testing.T) {
	g := NewGomegaWithT(t)
	scheme := hmcTestScheme(t)
	mm := &infrav1beta1.MaasMachine{
		ObjectMeta: metav1.ObjectMeta{Name: "host", Namespace: "default"},
		Spec:       infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")},
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&infrav1beta1.MaasMachine{}).
		WithObjects(mm).
		Build()
	var stored infrav1beta1.MaasMachine
	g.Expect(c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "host"}, &stored)).To(Succeed())

	unsafe := &clusterv1.Machine{Status: clusterv1.MachineStatus{
		NodeRef: clusterv1.MachineNodeReference{Name: "node-1"},
		Conditions: []metav1.Condition{{
			Type:   clusterv1.MachineNodeHealthyCondition,
			Status: metav1.ConditionFalse,
			Reason: "NodeNotReady",
		}}}}
	r := &HMCMaintenanceReconciler{Client: c, Log: logr.Discard()}
	res, err := r.reconcileUnhealthyNoSchedule(context.Background(), &stored, unsafe, logr.Discard())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(res.RequeueAfter).To(BeNumerically(">", 0))
	g.Expect(stored.Annotations).To(HaveKey(NoScheduleUnhealthyAnnotation))
}

// A Machine whose Node never joined is still deploying: NodeHealthy is
// Unknown/InspectionFailed until the MaasMachine reports a providerID. That must
// not start the noschedule clock, and a clock already started is dropped.
// (Lab, 2026-12-18: every new HCP host was tagged noschedule while it deployed.)
func TestUnhealthyNoScheduleIgnoresMachineWithoutNode(t *testing.T) {
	deploying := &clusterv1.Machine{Status: clusterv1.MachineStatus{Conditions: []metav1.Condition{{
		Type: clusterv1.MachineNodeHealthyCondition, Status: metav1.ConditionUnknown, Reason: "InspectionFailed",
	}}}}
	for _, tc := range []struct {
		name     string
		observed string
	}{
		{name: "clock not started"},
		{name: "clock already started is dropped", observed: "2020-01-01T00:00:00Z"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewGomegaWithT(t)
			mm := &infrav1beta1.MaasMachine{
				ObjectMeta: metav1.ObjectMeta{Name: "host", Namespace: "default"},
				Spec:       infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")},
			}
			if tc.observed != "" {
				mm.Annotations = map[string]string{NoScheduleUnhealthyAnnotation: tc.observed}
			}
			c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).WithStatusSubresource(&infrav1beta1.MaasMachine{}).WithObjects(mm).Build()
			var stored infrav1beta1.MaasMachine
			g.Expect(c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "host"}, &stored)).To(Succeed())
			// No hostReader or tag service is set: touching MAAS would panic.
			r := &HMCMaintenanceReconciler{Client: c, Log: logr.Discard()}
			res, err := r.reconcileUnhealthyNoSchedule(context.Background(), &stored, deploying, logr.Discard())
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(res.RequeueAfter).To(BeZero())
			g.Expect(stored.Annotations[NoScheduleUnhealthyAnnotation]).To(BeEmpty())
			g.Expect(stored.Annotations[NoScheduleUnhealthyOwnedAnnotation]).To(BeEmpty())
		})
	}
}

// skip-evacuation is honored while a verdict is pending: through the
// out-of-service path when a verdict was published before, otherwise through
// the normal skip path. Without skip the pending verdict waits.
func TestPendingVerdictRoute(t *testing.T) {
	for _, tc := range []struct {
		name string
		ann  map[string]string
		want pendingRoute
	}{
		{name: "no skip waits", ann: map[string]string{HostOutOfServiceSinceAnnotation: "2026-12-18T00:00:00Z"}, want: pendingWait},
		{name: "skip without a published verdict", ann: map[string]string{maint.SkipEvacuationAnnotation: "node never reported"}, want: pendingSkipNormal},
		{name: "skip with a grace clock only", ann: map[string]string{maint.SkipEvacuationAnnotation: "x", HostOutOfServiceSinceAnnotation: "2026-12-18T00:00:00Z"}, want: pendingSkipNormal},
		{name: "skip after a published verdict", ann: map[string]string{maint.SkipEvacuationAnnotation: "x", HostOutOfServiceAnnotation: "op-1"}, want: pendingSkipOutOfService},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Annotations: tc.ann}}
			if got := pendingVerdictRoute(mm); got != tc.want {
				t.Fatalf("pendingVerdictRoute = %v, want %v", got, tc.want)
			}
		})
	}
}

type noScheduleHost struct{ tags []string }

func (h *noScheduleHost) GetHost(id string) (maint.Machine, error) {
	return maint.Machine{SystemID: id, Tags: h.tags}, nil
}

// HMC records its intent before adding noschedule, so ownership survives a
// failed annotation patch or a restart between the MAAS write and the patch,
// while a tag an operator set earlier is never claimed.
func TestUnhealthyNoScheduleOwnership(t *testing.T) {
	unhealthy := &clusterv1.Machine{Status: clusterv1.MachineStatus{NodeRef: clusterv1.MachineNodeReference{Name: "node-1"}, Conditions: []metav1.Condition{{
		Type: clusterv1.MachineNodeHealthyCondition, Status: metav1.ConditionFalse, Reason: "NodeNotReady",
	}}}}
	healthy := &clusterv1.Machine{Status: clusterv1.MachineStatus{NodeRef: clusterv1.MachineNodeReference{Name: "node-1"}, Conditions: []metav1.Condition{{
		Type: clusterv1.MachineNodeHealthyCondition, Status: metav1.ConditionTrue, Reason: "Ready",
	}}}}
	old := "2020-01-01T00:00:00Z"
	for _, tc := range []struct {
		name        string
		machine     *clusterv1.Machine
		owned       string
		hostTags    []string
		wantOwned   string
		wantAdded   bool
		wantRemoved bool
	}{
		{name: "absent tag is added and claimed", machine: unhealthy, wantOwned: noScheduleOwnedTrue, wantAdded: true},
		{name: "tag added before a failed patch is claimed on retry", machine: unhealthy, owned: noScheduleOwnedPending,
			hostTags: []string{maint.TagHostNoSchedule}, wantOwned: noScheduleOwnedTrue},
		{name: "operator tag is not claimed", machine: unhealthy, hostTags: []string{maint.TagHostNoSchedule}},
		{name: "recovery removes a tag added under a pending intent", machine: healthy, owned: noScheduleOwnedPending,
			hostTags: []string{maint.TagHostNoSchedule}, wantRemoved: true},
		{name: "recovery with an intent but no tag removes nothing", machine: healthy, owned: noScheduleOwnedPending},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ann := map[string]string{NoScheduleUnhealthyAnnotation: old}
			if tc.owned != "" {
				ann[NoScheduleUnhealthyOwnedAnnotation] = tc.owned
			}
			mm := &infrav1beta1.MaasMachine{
				ObjectMeta: metav1.ObjectMeta{Name: "host", Namespace: "default", Annotations: ann},
				Spec:       infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")},
			}
			c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).WithStatusSubresource(&infrav1beta1.MaasMachine{}).WithObjects(mm).Build()
			var stored infrav1beta1.MaasMachine
			if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "host"}, &stored); err != nil {
				t.Fatal(err)
			}
			tags := &outOfServicePathTags{}
			r := &HMCMaintenanceReconciler{Client: c, Log: logr.Discard(), UnhealthyNoScheduleAfter: time.Second,
				newTagService: func(string) (maint.TagService, error) { return tags, nil },
				newHostReader: func(string) (hostReader, error) { return &noScheduleHost{tags: tc.hostTags}, nil },
			}
			if _, err := r.reconcileUnhealthyNoSchedule(context.Background(), &stored, tc.machine, logr.Discard()); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if got := stored.Annotations[NoScheduleUnhealthyOwnedAnnotation]; got != tc.wantOwned {
				t.Fatalf("owned = %q, want %q", got, tc.wantOwned)
			}
			if got := addedTag(tags.added, "host-1/"+maint.TagHostNoSchedule); got != tc.wantAdded {
				t.Fatalf("added = %v, want %v (%v)", got, tc.wantAdded, tags.added)
			}
			if got := addedTag(tags.removed, "host-1/"+maint.TagHostNoSchedule); got != tc.wantRemoved {
				t.Fatalf("removed = %v, want %v (%v)", got, tc.wantRemoved, tags.removed)
			}
		})
	}
}
