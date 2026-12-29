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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
	"github.com/spectrocloud/maas-client-go/maasclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const (
	ackOpID       = "op-123"
	ackClusterTag = "maas-lxd-wlc-abc"
)

// ackMAAS is a fake MAAS for the acknowledgement: machine reads and tag writes.
type ackMAAS struct {
	mu           sync.Mutex
	machines     map[string]*ackMachine
	refuseTags   bool // accept the tag POST but do not apply it, as a refused write looks to the client
	tagRequests  int
	listRequests int
}

type ackMachine struct {
	parent string
	pool   string
	tags   []string
	lxd    bool
}

func (m *ackMachine) body(id string) map[string]interface{} {
	powerType := "ipmi"
	if m.lxd {
		powerType = "lxd"
	}
	body := map[string]interface{}{
		"system_id": id, "power_type": powerType, "status_name": "Deployed",
		"pool": map[string]string{"name": m.pool}, "tag_names": m.tags,
	}
	if m.parent != "" {
		body["parent"] = map[string]string{"system_id": m.parent}
	}
	return body
}

func (f *ackMAAS) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		path := strings.TrimPrefix(r.URL.Path, "/MAAS/api/2.0")
		switch {
		case r.Method == http.MethodGet && path == "/machines/":
			f.listRequests++
			list := make([]map[string]interface{}, 0, len(f.machines))
			for id, m := range f.machines {
				list = append(list, m.body(id))
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(list)
		case r.Method == http.MethodGet && strings.HasPrefix(path, "/machines/"):
			id := strings.Trim(strings.TrimPrefix(path, "/machines/"), "/")
			m, ok := f.machines[id]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte("Not Found"))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(m.body(id))
		case r.Method == http.MethodPost && path == "/tags/":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPost && strings.HasSuffix(path, "/op-update_nodes"):
			f.tagRequests++
			tag := strings.TrimSuffix(strings.TrimPrefix(path, "/tags/"), "/op-update_nodes")
			_ = r.ParseForm()
			if m, ok := f.machines[r.Form.Get("add")]; ok && !f.refuseTags && !hasTag(m.tags, tag) {
				m.tags = append(m.tags, tag)
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Errorf("unexpected MAAS request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
}

func ackHost(tags ...string) *ackMachine {
	return &ackMachine{pool: "pool", tags: tags}
}

func liveSessionTags() []string {
	return []string{maintenance.TagHostMaintenance, maintenance.TagHostNoSchedule, maintenance.TagHostOpPrefix + ackOpID}
}

func ackCPMachine(name, vm string, deleting, healthy bool) (*clusterv1.Machine, *infrav1beta1.MaasMachine) {
	m := &clusterv1.Machine{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default",
			Labels: map[string]string{clusterv1.ClusterNameLabel: "wlc", clusterv1.MachineControlPlaneLabel: ""},
		},
		Spec: clusterv1.MachineSpec{
			ClusterName:       "wlc",
			InfrastructureRef: clusterv1.ContractVersionedObjectReference{Name: name, Kind: "MaasMachine", APIGroup: infrav1beta1.GroupVersion.Group},
		},
	}
	if deleting {
		now := metav1.NewTime(time.Now().Add(-5 * time.Minute))
		m.DeletionTimestamp = &now
		m.Finalizers = []string{"test.finalizer"}
	}
	status := metav1.ConditionTrue
	if !healthy {
		status = metav1.ConditionFalse
	}
	m.Status.NodeRef = clusterv1.MachineNodeReference{Name: "node-" + name}
	for _, c := range []string{clusterv1.MachineReadyCondition, clusterv1.MachineNodeHealthyCondition, clusterv1.MachineUpToDateCondition, etcdMemberHealthyCondition} {
		m.Status.Conditions = append(m.Status.Conditions, metav1.Condition{Type: c, Status: status, Reason: "Test", LastTransitionTime: metav1.Now()})
	}
	mm := &infrav1beta1.MaasMachine{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec:       infrav1beta1.MaasMachineSpec{ProviderID: ptr.To("maas:///az1/" + vm)},
	}
	return m, mm
}

func ackKCP(replicas int64, available, paused bool) *unstructured.Unstructured {
	status := "True"
	if !available {
		status = "False"
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"spec": map[string]interface{}{"replicas": replicas, "paused": paused},
		"status": map[string]interface{}{"conditions": []interface{}{
			map[string]interface{}{"type": "Available", "status": status},
		}},
	}}
}

// The QA run (PCP-8352 comments): the WLC MHC deleted cp-old on host-1 and KCP
// replaced it with cp-new on host-2 before host-1 took its maintenance session.
func TestAcknowledgeHostSessionWithoutOurCP(t *testing.T) {
	type tc struct {
		name         string
		hostTags     []string
		oldGone      bool // the old CP Machine and its VM are already gone (review on #485)
		liveOnHost1  bool // a non-deleting CP of this cluster is still on host-1
		unresolvedB  bool // cp-b's VM is not in MAAS yet
		noClusterTag bool
		unhealthy    bool
		kcp          *unstructured.Unstructured
		hostPool     string
		refuseTags   bool
		wantTagged   bool
		wantErr      bool
		wantWaiting  bool
	}
	tests := []tc{
		{name: "acknowledges: old CP Machine still deleting",
			hostTags: liveSessionTags(), kcp: ackKCP(3, true, false), wantTagged: true},
		{name: "acknowledges: old CP Machine and VM already gone",
			hostTags: liveSessionTags(), oldGone: true, kcp: ackKCP(3, true, false), wantTagged: true},
		{name: "no live op tag on the host (dry-run hold or no session yet)",
			hostTags: []string{maintenance.TagHostNoSchedule}, kcp: ackKCP(3, true, false)},
		{name: "out-of-service host: never acknowledged",
			hostTags: append(liveSessionTags(), maintenance.TagHostOutOfService), kcp: ackKCP(3, true, false)},
		{name: "a CP of this cluster is still on the host: normal path",
			hostTags: liveSessionTags(), liveOnHost1: true, kcp: ackKCP(3, true, false)},
		{name: "host in a pool with no CP of this cluster",
			hostTags: liveSessionTags(), hostPool: "other-pool", kcp: ackKCP(3, true, false)},
		{name: "live CP VMs carry no cluster tag",
			hostTags: liveSessionTags(), noClusterTag: true, kcp: ackKCP(3, true, false)},
		{name: "a live CP has no MAAS VM yet: waits",
			hostTags: liveSessionTags(), unresolvedB: true, kcp: ackKCP(3, true, false), wantWaiting: true},
		{name: "a live CP is unhealthy: waits",
			hostTags: liveSessionTags(), unhealthy: true, kcp: ackKCP(3, true, false), wantWaiting: true},
		{name: "too few live CPs for the replicas: waits",
			hostTags: liveSessionTags(), kcp: ackKCP(4, true, false), wantWaiting: true},
		{name: "KCP not Available: waits",
			hostTags: liveSessionTags(), kcp: ackKCP(3, false, false), wantWaiting: true},
		{name: "KCP paused: waits",
			hostTags: liveSessionTags(), kcp: ackKCP(3, true, true), wantWaiting: true},
		{name: "MAAS refuses the tag: reported, not assumed",
			hostTags: liveSessionTags(), kcp: ackKCP(3, true, false), refuseTags: true, wantErr: true, wantWaiting: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cpTags := func() []string {
				if tt.noClusterTag {
					return []string{maintenance.TagVMControlPlane}
				}
				return []string{maintenance.TagVMControlPlane, ackClusterTag}
			}
			maas := &ackMAAS{refuseTags: tt.refuseTags, machines: map[string]*ackMachine{
				"host-1": ackHost(tt.hostTags...),
				"host-2": ackHost(),
				"host-3": ackHost(),
				"vm-old": {lxd: true, parent: "host-1", pool: "pool", tags: cpTags()},
				"vm-a":   {lxd: true, parent: "host-3", pool: "pool", tags: cpTags()},
				"vm-b":   {lxd: true, parent: "host-3", pool: "pool", tags: cpTags()},
				"vm-new": {lxd: true, parent: "host-2", pool: "pool", tags: cpTags()},
			}}
			if tt.oldGone {
				delete(maas.machines, "vm-old")
			}
			if tt.unresolvedB {
				delete(maas.machines, "vm-b")
			}
			if tt.liveOnHost1 {
				maas.machines["vm-a"].parent = "host-1"
			}
			if tt.hostPool != "" {
				maas.machines["host-1"].pool = tt.hostPool
			}
			srv := httptest.NewServer(maas.handler(t))
			defer srv.Close()
			maasClient := maasclient.NewAuthenticatedClientSet(srv.URL+"/MAAS", "consumer:token:secret")

			objs := []client.Object{}
			specs := []struct {
				name, vm          string
				deleting, healthy bool
			}{
				{"cp-a", "vm-a", false, !tt.unhealthy},
				{"cp-b", "vm-b", false, true},
				{"cp-new", "vm-new", false, true},
			}
			if !tt.oldGone {
				specs = append(specs, struct {
					name, vm          string
					deleting, healthy bool
				}{"cp-old", "vm-old", true, false})
			}
			for _, spec := range specs {
				m, mm := ackCPMachine(spec.name, spec.vm, spec.deleting, spec.healthy)
				objs = append(objs, m, mm)
			}
			c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).WithObjects(objs...).Build()
			r := &VMEvacuationReconciler{Client: c, Log: logr.Discard()}
			cluster := &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "wlc", Namespace: "default"}}

			waiting, err := r.acknowledgeHostSessionsWithoutOurCP(context.Background(), maasClient, cluster, tt.kcp, logr.Discard())
			if (err != nil) != tt.wantErr {
				t.Fatalf("err=%v, wantErr %v", err, tt.wantErr)
			}
			if waiting != tt.wantWaiting {
				t.Fatalf("waiting=%v, want %v", waiting, tt.wantWaiting)
			}
			readyTag := maintenance.BuildVMReadyOpTag(ackOpID)
			tagged := []string{}
			for id, m := range maas.machines {
				if hasTag(m.tags, readyTag) {
					tagged = append(tagged, id)
				}
			}
			if tt.wantTagged {
				// cp-a sorts first among the CPs in the host's pool.
				if len(tagged) != 1 || tagged[0] != "vm-a" {
					t.Fatalf("ready-op tag on %v, want exactly vm-a", tagged)
				}
			} else if len(tagged) != 0 {
				t.Fatalf("ready-op tag on %v, want none", tagged)
			}
			if hasTag(maas.machines["host-1"].tags, readyTag) {
				t.Fatal("the host must never get the ready-op tag")
			}
		})
	}
}

// A second pass after a successful acknowledgement writes nothing.
func TestAcknowledgeHostSessionWithoutOurCPIsIdempotent(t *testing.T) {
	readyTag := maintenance.BuildVMReadyOpTag(ackOpID)
	maas := &ackMAAS{machines: map[string]*ackMachine{
		"host-1": ackHost(liveSessionTags()...),
		"host-3": ackHost(),
		"vm-a":   {lxd: true, parent: "host-3", pool: "pool", tags: []string{maintenance.TagVMControlPlane, ackClusterTag, readyTag}},
	}}
	srv := httptest.NewServer(maas.handler(t))
	defer srv.Close()
	maasClient := maasclient.NewAuthenticatedClientSet(srv.URL+"/MAAS", "consumer:token:secret")
	a, amm := ackCPMachine("cp-a", "vm-a", false, true)
	c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).WithObjects(a, amm).Build()
	r := &VMEvacuationReconciler{Client: c, Log: logr.Discard()}
	cluster := &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "wlc", Namespace: "default"}}
	waiting, err := r.acknowledgeHostSessionsWithoutOurCP(context.Background(), maasClient, cluster, ackKCP(1, true, false), logr.Discard())
	if err != nil || waiting {
		t.Fatalf("waiting=%v err=%v, want false nil", waiting, err)
	}
	if maas.tagRequests != 0 {
		t.Fatalf("tag requests=%d, want none for an already acknowledged session", maas.tagRequests)
	}
}

// No host has a live op: one MAAS list, no KCP read, no tag writes.
func TestAcknowledgeHostSessionWithoutOurCPNoSession(t *testing.T) {
	maas := &ackMAAS{machines: map[string]*ackMachine{
		"host-3": ackHost(),
		"vm-a":   {lxd: true, parent: "host-3", pool: "pool", tags: []string{maintenance.TagVMControlPlane, ackClusterTag}},
	}}
	srv := httptest.NewServer(maas.handler(t))
	defer srv.Close()
	maasClient := maasclient.NewAuthenticatedClientSet(srv.URL+"/MAAS", "consumer:token:secret")
	a, amm := ackCPMachine("cp-a", "vm-a", false, true)
	c := fake.NewClientBuilder().WithScheme(hmcTestScheme(t)).WithObjects(a, amm).Build()
	r := &VMEvacuationReconciler{Client: c, Log: logr.Discard()}
	cluster := &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "wlc", Namespace: "default"}}
	waiting, err := r.acknowledgeHostSessionsWithoutOurCP(context.Background(), maasClient, cluster, nil, logr.Discard())
	if err != nil || waiting {
		t.Fatalf("waiting=%v err=%v, want false nil", waiting, err)
	}
	if maas.listRequests != 1 || maas.tagRequests != 0 {
		t.Fatalf("list=%d tag=%d requests, want 1 and 0", maas.listRequests, maas.tagRequests)
	}
}
