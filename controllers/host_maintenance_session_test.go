/*
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controllers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maint "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
	"github.com/spectrocloud/maas-client-go/maasclient"
)

func hmcTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("core AddToScheme: %v", err)
	}
	if err := clusterv1.AddToScheme(scheme); err != nil {
		t.Fatalf("cluster AddToScheme: %v", err)
	}
	if err := infrav1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("infra AddToScheme: %v", err)
	}
	return scheme
}

func hostMaasMachine(ownerDeleting bool, completed bool) (*infrav1beta1.MaasMachine, *clusterv1.Machine) {
	machine := &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{Name: "machine", Namespace: "default"},
	}
	if ownerDeleting {
		now := metav1.Now()
		machine.DeletionTimestamp = &now
		machine.Finalizers = []string{"test"}
	}
	mm := &infrav1beta1.MaasMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "host",
			Namespace: "default",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: clusterv1.GroupVersion.String(),
				Kind:       "Machine",
				Name:       machine.Name,
			}},
		},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")},
	}
	if completed {
		mm.Annotations = map[string]string{EvacuationCompletedAnnotation: "op-1"}
	}
	return mm, machine
}

func TestSessionOwnerLive(t *testing.T) {
	ctx := context.Background()

	t.Run("deleting owner is live", func(t *testing.T) {
		mm, machine := hostMaasMachine(true, false)
		c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).WithObjects(mm, machine).Build()
		r := &HMCMaintenanceReconciler{Client: c}
		live, owner, mmFound, err := r.sessionOwner(ctx, "default", "host-1")
		if err != nil {
			t.Fatalf("sessionOwner: %v", err)
		}
		if !live || owner != "host" || mmFound == nil {
			t.Fatalf("live=%v owner=%q mm=%v", live, owner, mmFound)
		}
	})

	t.Run("completed host is not live", func(t *testing.T) {
		mm, machine := hostMaasMachine(true, true)
		c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).WithObjects(mm, machine).Build()
		r := &HMCMaintenanceReconciler{Client: c}
		live, _, _, err := r.sessionOwner(ctx, "default", "host-1")
		if err != nil {
			t.Fatalf("sessionOwner: %v", err)
		}
		if live {
			t.Fatal("completed host must not own a session")
		}
	})

	t.Run("non-deleting owner is not live", func(t *testing.T) {
		mm, machine := hostMaasMachine(false, false)
		c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).WithObjects(mm, machine).Build()
		r := &HMCMaintenanceReconciler{Client: c}
		live, _, _, err := r.sessionOwner(ctx, "default", "host-1")
		if err != nil {
			t.Fatalf("sessionOwner: %v", err)
		}
		if live {
			t.Fatal("non-deleting owner must not own a session")
		}
	})

	t.Run("missing host is not live", func(t *testing.T) {
		c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).Build()
		r := &HMCMaintenanceReconciler{Client: c}
		live, _, _, err := r.sessionOwner(ctx, "default", "host-1")
		if err != nil {
			t.Fatalf("sessionOwner: %v", err)
		}
		if live {
			t.Fatal("missing host must not own a session")
		}
	})
}

func TestHMCTimeoutDefaults(t *testing.T) {
	r := &HMCMaintenanceReconciler{}
	if got := r.checkInterval(); got != 30*time.Second {
		t.Errorf("checkInterval = %s, want 30s", got)
	}
	if got := r.evacuationTimeout(); got != 120*time.Minute {
		t.Errorf("evacuationTimeout = %s, want 120m", got)
	}
	if got := r.unhealthyNoScheduleAfter(); got != 5*time.Minute {
		t.Errorf("unhealthyNoScheduleAfter = %s, want 5m", got)
	}

	started := maint.State{StartedAt: time.Now().Add(-121 * time.Minute)}
	if !r.evacuationTimedOut(started) {
		t.Error("61m-old session should be timed out")
	}
	if r.evacuationTimedOut(maint.State{StartedAt: time.Now().Add(-10 * time.Minute)}) {
		t.Error("10m-old session should not be timed out")
	}

	// An explicit flag overrides the default.
	r.EvacuationTimeout = 30 * time.Minute
	if got := r.evacuationTimeout(); got != 30*time.Minute {
		t.Errorf("flag override = %s, want 30m", got)
	}
}

func TestReconcileConfigMapClosesStaleSession(t *testing.T) {
	ctx := context.Background()
	maas := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer maas.Close()
	t.Setenv("MAAS_ENDPOINT", maas.URL)
	t.Setenv("MAAS_API_KEY", "consumer:token:secret")
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: maint.SessionCMName, Namespace: "default"},
		Data: map[string]string{
			maint.CmKeyOpID:        "old-op",
			maint.CmKeyStatus:      string(maint.StatusActive),
			maint.CmKeyCurrentHost: "old-host",
			maint.CmKeyStartedAt:   time.Now().Add(-time.Hour).UTC().Format(time.RFC3339),
		},
	}
	c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).WithObjects(cm).Build()
	r := &HMCMaintenanceReconciler{Client: c, Log: logr.Discard(), Namespace: "default"}

	if _, err := r.reconcileConfigMap(ctx, ctrl.Request{NamespacedName: types.NamespacedName{
		Namespace: "default", Name: maint.SessionCMName,
	}}); err != nil {
		t.Fatalf("reconcileConfigMap: %v", err)
	}

	st, _, err := maint.LoadSession(ctx, c, "default")
	if err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	if st.Status != maint.StatusCompleted || st.ActiveSessions != 0 {
		t.Fatalf("stale session was not closed: %+v", st)
	}
}

func TestHasMaasMachineAnnotation(t *testing.T) {
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
		maint.SkipEvacuationAnnotation: "operator",
	}}}
	if !hasMaasMachineAnnotation(mm, maint.SkipEvacuationAnnotation) {
		t.Fatal("expected annotation present")
	}
	if hasMaasMachineAnnotation(mm, "missing") {
		t.Fatal("unexpected annotation")
	}
}

type fakeTagService struct {
	removed []string
	deleted []string
}

func (f *fakeTagService) EnsureTagInInventory(string) error    { return nil }
func (f *fakeTagService) AddTagToMachine(string, string) error { return nil }
func (f *fakeTagService) RemoveTagFromMachine(_, tag string) error {
	f.removed = append(f.removed, tag)
	return nil
}
func (f *fakeTagService) AddTagToHost(string, string) error { return nil }
func (f *fakeTagService) RemoveTagFromHost(_, tag string) error {
	f.removed = append(f.removed, tag)
	return nil
}
func (f *fakeTagService) DeleteTagDefinition(name string) error {
	f.deleted = append(f.deleted, name)
	return nil
}

type fakeInventoryService struct {
	host maint.Machine
}

func (f *fakeInventoryService) ListHostVMs(string) ([]maint.Machine, error) { return nil, nil }
func (f *fakeInventoryService) ListAllVMs() ([]maint.Machine, error)        { return nil, nil }
func (f *fakeInventoryService) ResolveSystemIDByHostname(string) (string, error) {
	return "", nil
}
func (f *fakeInventoryService) GetMachine(string) (maint.Machine, error) { return maint.Machine{}, nil }
func (f *fakeInventoryService) GetHost(string) (maint.Machine, error)    { return f.host, nil }
func (f *fakeInventoryService) GetVM(string) (maint.Machine, error)      { return maint.Machine{}, nil }
func (f *fakeInventoryService) GetVMHostForVM(string) (string, error)    { return "", nil }

func TestClearMaintenanceTagsKeepsNoSchedule(t *testing.T) {
	tags := &fakeTagService{}
	inv := &fakeInventoryService{host: maint.Machine{Tags: []string{
		maint.TagHostMaintenance,
		maint.BuildOpTag("op-1"),
	}}}
	s := &HostMaintenanceService{tagService: tags, inventoryService: inv}
	if err := s.clearMaintenanceTags(context.Background(), "host-1", "op-1", logr.Discard()); err != nil {
		t.Fatalf("clearMaintenanceTags: %v", err)
	}
	got := map[string]bool{}
	for _, tag := range tags.removed {
		got[tag] = true
	}
	if !got[maint.TagHostMaintenance] || !got[maint.BuildOpTag("op-1")] {
		t.Fatalf("removed = %v, want maintenance and op tags", tags.removed)
	}
	if got[maint.TagHostNoSchedule] {
		t.Fatalf("noschedule must be kept for the release path; removed = %v", tags.removed)
	}
}

func TestCompleteSessionDeletesTagDefinitions(t *testing.T) {
	tags := &fakeTagService{}
	s := &HostMaintenanceService{tagService: tags}
	s.DeleteSessionTagDefinitions("op-1", logr.Discard())
	want := []string{maint.BuildOpTag("op-1"), maint.BuildVMReadyOpTag("op-1")}
	if len(tags.deleted) != len(want) {
		t.Fatalf("deleted = %v, want %v", tags.deleted, want)
	}
	for i := range want {
		if tags.deleted[i] != want[i] {
			t.Fatalf("deleted = %v, want %v", tags.deleted, want)
		}
	}
}

type gateInventory struct {
	maint.InventoryService
	host maint.Machine
	vms  []maint.Machine
	all  []maint.Machine
}

func (g *gateInventory) ListHostVMs(string) ([]maint.Machine, error) { return g.vms, nil }
func (g *gateInventory) ListAllVMs() ([]maint.Machine, error)        { return g.all, nil }
func (g *gateInventory) GetHost(string) (maint.Machine, error)       { return g.host, nil }

func activeGateSession(t *testing.T, c client.Client, affected, pending []string) maint.State {
	t.Helper()
	st, err := maint.StartSession(context.Background(), c, "default", "host-1")
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	st.AffectedWLCClusters = affected
	st.PendingReadyVMReplacements = pending
	st.SnapshotInitialized = true
	if err := maint.SaveSession(context.Background(), c, "default", st); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	return st
}

func TestReplacementGateRequiresExactOpID(t *testing.T) {
	ctx := context.Background()
	clusterTag := "maas-lxd-wlc-abc"
	replacement := func(readyTag string) maint.Machine {
		return maint.Machine{
			SystemID:     "replacement",
			ResourcePool: "pool",
			Zone:         "zone",
			Tags:         []string{maint.TagVMControlPlane, clusterTag, readyTag},
		}
	}

	tests := []struct {
		name    string
		current bool
		want    bool
	}{
		{name: "previous opID fails", current: false, want: false},
		{name: "current opID passes", current: true, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).Build()
			st := activeGateSession(t, c, []string{clusterTag}, []string{"old-vm"})
			readyTag := maint.BuildVMReadyOpTag("previous")
			if tt.current {
				readyTag = maint.BuildVMReadyOpTag(st.OpID)
			}
			inventory := &gateInventory{
				host: maint.Machine{SystemID: "host-1", ResourcePool: "pool", Zone: "zone"},
				all:  []maint.Machine{replacement(readyTag)},
			}
			svc := &HostMaintenanceService{client: c, namespace: "default", inventoryService: inventory}
			mm := &infrav1beta1.MaasMachine{Spec: infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")}}
			ready, _, _, err := svc.CheckEvacuationGates(ctx, mm, logr.Discard())
			if err != nil {
				t.Fatalf("CheckEvacuationGates: %v", err)
			}
			if ready != tt.want {
				t.Fatalf("ready=%v want %v (opID %s)", ready, tt.want, st.OpID)
			}
		})
	}
}

// PCP-8332: KCP placed the replacement CP in another failure domain (zone)
// than the evacuated host. A replacement in the same pool with the current
// ready-op tag passes whatever its zone; one in another pool does not.
func TestReplacementGateAcceptsReplacementInAnotherZone(t *testing.T) {
	ctx := context.Background()
	clusterTag := "maas-lxd-wlc-abc"
	tests := []struct {
		name string
		pool string
		zone string
		want bool
	}{
		{name: "same pool, same zone", pool: "pool", zone: "az1", want: true},
		{name: "same pool, another zone", pool: "pool", zone: "az2", want: true},
		{name: "another pool", pool: "other-pool", zone: "az1", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).Build()
			st := activeGateSession(t, c, []string{clusterTag}, []string{"old-vm"})
			inventory := &gateInventory{
				host: maint.Machine{SystemID: "host-1", ResourcePool: "pool", Zone: "az1"},
				all: []maint.Machine{{
					SystemID: "replacement", HostSystemID: "host-2", ResourcePool: tt.pool, Zone: tt.zone,
					Tags: []string{maint.TagVMControlPlane, clusterTag, maint.BuildVMReadyOpTag(st.OpID)},
				}},
			}
			svc := &HostMaintenanceService{client: c, namespace: "default", inventoryService: inventory}
			mm := &infrav1beta1.MaasMachine{Spec: infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")}}
			ready, _, _, err := svc.CheckEvacuationGates(ctx, mm, logr.Discard())
			if err != nil {
				t.Fatalf("CheckEvacuationGates: %v", err)
			}
			if ready != tt.want {
				t.Fatalf("ready=%v want %v", ready, tt.want)
			}
		})
	}
}

func TestReplacementGateSnapshotPersists(t *testing.T) {
	ctx := context.Background()
	clusterTag := "maas-lxd-wlc-abc"
	c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).Build()
	if _, err := maint.StartSession(ctx, c, "default", "host-1"); err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	inventory := &gateInventory{
		host: maint.Machine{SystemID: "host-1", ResourcePool: "pool", Zone: "zone"},
		vms: []maint.Machine{{
			SystemID: "cp-vm",
			Tags:     []string{maint.TagVMControlPlane, clusterTag},
		}},
	}
	svc := &HostMaintenanceService{client: c, namespace: "default", inventoryService: inventory}
	mm := &infrav1beta1.MaasMachine{Spec: infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")}}
	if err := svc.CaptureSnapshot(ctx, mm, logr.Discard()); err != nil {
		t.Fatalf("CaptureSnapshot: %v", err)
	}
	ready, _, _, err := svc.CheckEvacuationGates(ctx, mm, logr.Discard())
	if err != nil {
		t.Fatalf("CheckEvacuationGates: %v", err)
	}
	if ready {
		t.Fatal("replacement gate must block without a replacement")
	}
	st, _, err := maint.LoadSession(ctx, c, "default")
	if err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	if len(st.AffectedWLCClusters) != 1 || st.AffectedWLCClusters[0] != clusterTag {
		t.Fatalf("affected clusters = %v", st.AffectedWLCClusters)
	}
	if len(st.PendingReadyVMReplacements) != 1 || st.PendingReadyVMReplacements[0] != "cp-vm" {
		t.Fatalf("pending VMs = %v", st.PendingReadyVMReplacements)
	}
}

func TestEmptyGateOrphanExemption(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name           string
		outOfService   bool
		orphan         bool
		power          string // "" means no power reader
		powerErr       error
		want           bool
		wantPowerCalls int
	}{
		{name: "orphan on out-of-service host passes without a power query", outOfService: true, orphan: true, power: "on", want: true},
		{name: "untagged VM on out-of-service host blocks", outOfService: true, orphan: false, want: false},
		{name: "orphan on live host blocks", orphan: true, power: "on", want: false, wantPowerCalls: 1},
		// PCP-8352: the release path orphans a VM on a host that is confirmed off
		// even without a verdict (dryRun), so the gate must not count it.
		{name: "orphan on powered-off host without a verdict passes", orphan: true, power: "off", want: true, wantPowerCalls: 1},
		{name: "orphan blocks when the host power cannot be read", orphan: true, power: "off", powerErr: errors.New("status: 504"), want: false, wantPowerCalls: 1},
		{name: "orphan blocks without a power reader", orphan: true, want: false},
		{name: "untagged VM on powered-off host blocks without a power query", orphan: false, power: "off", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).Build()
			_ = activeGateSession(t, c, nil, nil)
			tags := []string{}
			if tt.orphan {
				tags = append(tags, maint.TagVMOrphaned)
			}
			hostTags := []string{}
			if tt.outOfService {
				hostTags = append(hostTags, maint.TagHostOutOfService)
			}
			inventory := &gateInventory{
				host: maint.Machine{SystemID: "host-1", Tags: hostTags},
				vms:  []maint.Machine{{SystemID: "vm-1", Tags: tags}},
			}
			svc := &HostMaintenanceService{client: c, namespace: "default", inventoryService: inventory}
			powerCalls := 0
			if tt.power != "" {
				svc.hostPower = func(_ context.Context, systemID string) (string, error) {
					powerCalls++
					if systemID != "host-1" {
						t.Errorf("power queried for %q, want host-1", systemID)
					}
					return tt.power, tt.powerErr
				}
			}
			mm := &infrav1beta1.MaasMachine{Spec: infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")}}
			ready, _, _, err := svc.CheckEvacuationGates(ctx, mm, logr.Discard())
			if err != nil {
				t.Fatalf("CheckEvacuationGates: %v", err)
			}
			if ready != tt.want {
				t.Fatalf("ready=%v want %v", ready, tt.want)
			}
			if powerCalls != tt.wantPowerCalls {
				t.Fatalf("power queries=%d want %d", powerCalls, tt.wantPowerCalls)
			}
		})
	}
}

// Review on #483: the gate must give the power query the same time the release
// path does. A BMC answering "off" after 40s (between the old 30s gate bound and
// the 2m release bound) let the release path orphan a VM while every gate query
// timed out, so the record blocked evacuation again.
func TestGatePowerQueryUsesTheSharedTimeout(t *testing.T) {
	var got time.Duration
	power, err := queryHostPowerWithin(context.Background(), func(ctx context.Context) (string, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("power query has no deadline")
		}
		got = time.Until(deadline)
		return "off", nil
	})
	if err != nil || power != "off" {
		t.Fatalf("power=%q err=%v", power, err)
	}
	if got <= 40*time.Second || got > maint.HostPowerQueryTimeout {
		t.Fatalf("gate power query deadline %s, want the shared %s", got, maint.HostPowerQueryTimeout)
	}
}

// PCP-8361: the WLC's MachineHealthCheck deleted a CP and KCP replaced it before
// the host took its session. The old CP VM is still on the host while its
// release fails, so the snapshot used to record it, and the replacement gate
// waited for a ready-op tag the WLC never writes for a CP it is already
// deleting. A CP VM whose release is under way is now left out of the snapshot.
func TestSnapshotSkipsCPVMsAlreadyBeingReleased(t *testing.T) {
	ctx := context.Background()
	clusterTag := "maas-lxd-wlc-abc"
	cp := func(id, status string) maint.Machine {
		return maint.Machine{SystemID: id, Status: status, ResourcePool: "pool",
			Tags: []string{maint.TagVMControlPlane, clusterTag}}
	}
	refused := []maasclient.Event{
		{ID: 3, Type: "Failed to query node's BMC"},
		{ID: 2, Type: "Releasing", Created: "Tue, 29 Dec. 2026 06:26:37"},
		{ID: 1, Type: "Deployed"},
	}
	healthy := []maasclient.Event{{ID: 1, Type: "Deployed"}}

	tests := []struct {
		name         string
		vms          []maint.Machine
		events       map[string][]maasclient.Event
		eventsErr    error
		noReader     bool
		wantAffected []string
		wantPending  []string
		wantReady    bool
	}{
		{name: "Deployed CP with refused releases (the QA run) is left out; the gate passes",
			vms: []maint.Machine{cp("old-cp", "Deployed")}, events: map[string][]maasclient.Event{"old-cp": refused},
			wantAffected: nil, wantPending: nil, wantReady: true},
		{name: "Failed releasing CP is left out without reading events",
			vms: []maint.Machine{cp("old-cp", "Failed releasing")}, noReader: true,
			wantAffected: nil, wantPending: nil, wantReady: true},
		{name: "Releasing CP is left out", vms: []maint.Machine{cp("old-cp", "Releasing")},
			wantAffected: nil, wantPending: nil, wantReady: true},
		{name: "healthy Deployed CP is recorded and blocks until the WLC tags a replacement",
			vms: []maint.Machine{cp("cp-1", "Deployed")}, events: map[string][]maasclient.Event{"cp-1": healthy},
			wantAffected: []string{clusterTag}, wantPending: []string{"cp-1"}, wantReady: false},
		{name: "a CP whose events cannot be read is recorded (today's behaviour)",
			vms: []maint.Machine{cp("cp-1", "Deployed")}, eventsErr: errors.New("status: 500"),
			wantAffected: []string{clusterTag}, wantPending: []string{"cp-1"}, wantReady: false},
		{name: "without an event reader a Deployed CP is recorded",
			vms: []maint.Machine{cp("cp-1", "Deployed")}, noReader: true,
			wantAffected: []string{clusterTag}, wantPending: []string{"cp-1"}, wantReady: false},
		{name: "only the releasing CP is left out when the cluster has another CP on the host",
			vms:          []maint.Machine{cp("old-cp", "Deployed"), cp("cp-2", "Deployed")},
			events:       map[string][]maasclient.Event{"old-cp": refused, "cp-2": healthy},
			wantAffected: []string{clusterTag}, wantPending: []string{"cp-2"}, wantReady: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).Build()
			if _, err := maint.StartSession(ctx, c, "default", "host-1"); err != nil {
				t.Fatalf("StartSession: %v", err)
			}
			// The old CP VM keeps blocking the empty gate in every case, so check
			// the replacement gate on its own through the session it leaves.
			inventory := &gateInventory{host: maint.Machine{SystemID: "host-1", ResourcePool: "pool"}, vms: tt.vms}
			svc := &HostMaintenanceService{client: c, namespace: "default", inventoryService: inventory}
			if !tt.noReader {
				svc.vmEvents = func(_ context.Context, id string) ([]maasclient.Event, error) {
					return tt.events[id], tt.eventsErr
				}
			}
			if err := svc.CaptureSnapshotForHost(ctx, "host-1", logr.Discard()); err != nil {
				t.Fatalf("CaptureSnapshotForHost: %v", err)
			}
			st, _, err := maint.LoadSession(ctx, c, "default")
			if err != nil {
				t.Fatalf("LoadSession: %v", err)
			}
			if !st.SnapshotInitialized {
				t.Fatal("snapshot not initialized")
			}
			if !equalStrings(st.AffectedWLCClusters, tt.wantAffected) || !equalStrings(st.PendingReadyVMReplacements, tt.wantPending) {
				t.Fatalf("affected=%v pending=%v, want %v %v", st.AffectedWLCClusters, st.PendingReadyVMReplacements, tt.wantAffected, tt.wantPending)
			}
			ready, err := svc.checkWLCReadyTags(ctx, "host-1", tt.vms, inventory.host, logr.Discard())
			if err != nil {
				t.Fatalf("checkWLCReadyTags: %v", err)
			}
			if ready != tt.wantReady {
				t.Fatalf("replacement gate ready=%v, want %v", ready, tt.wantReady)
			}
			// The empty gate is unchanged: the old record still blocks until it goes.
			if remaining := emptyGateRemaining(tt.vms, false); len(remaining) != len(tt.vms) {
				t.Fatalf("empty gate remaining=%d, want %d", len(remaining), len(tt.vms))
			}
		})
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestReplacementGateRequiresEveryAffectedWLC(t *testing.T) {
	ctx := context.Background()
	abc, def := "maas-lxd-wlc-abc", "maas-lxd-wlc-def"
	c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).Build()
	st := activeGateSession(t, c, []string{abc, def}, []string{"cp-a", "cp-b"})
	one := maint.Machine{
		SystemID:     "replacement-abc",
		ResourcePool: "pool",
		Zone:         "zone",
		Tags:         []string{maint.TagVMControlPlane, abc, maint.BuildVMReadyOpTag(st.OpID)},
	}
	inventory := &gateInventory{
		host: maint.Machine{SystemID: "host-1", ResourcePool: "pool", Zone: "zone"},
		all:  []maint.Machine{one},
	}
	svc := &HostMaintenanceService{client: c, namespace: "default", inventoryService: inventory}
	mm := &infrav1beta1.MaasMachine{Spec: infrav1beta1.MaasMachineSpec{SystemID: ptr.To("host-1")}}

	ready, _, gate, err := svc.CheckEvacuationGates(ctx, mm, logr.Discard())
	if err != nil {
		t.Fatalf("CheckEvacuationGates: %v", err)
	}
	if ready || gate != "replacement" {
		t.Fatalf("ready=%v gate=%q, want replacement block while one WLC is missing", ready, gate)
	}

	inventory.all = append(inventory.all, maint.Machine{
		SystemID:     "replacement-def",
		ResourcePool: "pool",
		Zone:         "zone",
		Tags:         []string{maint.TagVMControlPlane, def, maint.BuildVMReadyOpTag(st.OpID)},
	})
	ready, _, gate, err = svc.CheckEvacuationGates(ctx, mm, logr.Discard())
	if err != nil {
		t.Fatalf("CheckEvacuationGates: %v", err)
	}
	if !ready || gate != "" {
		t.Fatalf("ready=%v gate=%q, want both WLCs accepted", ready, gate)
	}
}
