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
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
)

var errCompose500 = errors.New("status: 500, message: Failed talking to pod: read-only file system")

// placementFixture returns a tracker factory for VMs of one cluster sharing a
// fake API server, a recorder and a controllable clock.
func placementFixture(t *testing.T) (newVM func(name string) *placementMemory, clock *time.Time, rec *record.FakeRecorder, c client.Client) {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := infrav1beta1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	c = fake.NewClientBuilder().WithScheme(s).Build()
	rec = record.NewFakeRecorder(50)
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	clock = &now
	cluster := &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "wlc", Namespace: "ns", UID: "uid-1"}}
	maasCluster := &infrav1beta1.MaasCluster{ObjectMeta: metav1.ObjectMeta{Name: "wlc", Namespace: "ns"}}
	newVM = func(name string) *placementMemory {
		ms := &scope.MachineScope{Logger: logr.Discard(), MaasMachine: &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}}}
		return &placementMemory{client: c, recorder: rec, machine: ms,
			cluster: &scope.ClusterScope{Logger: logr.Discard(), Cluster: cluster, MaasCluster: maasCluster},
			now:     func() time.Time { return *clock }}
	}
	return newVM, clock, rec, c
}

func drainPlacementEvents(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

// One counted failure makes that VM avoid the host at once; the cluster only
// excludes it after three failures from any of its VMs, with one event.
func TestPlacementPerVMAvoidanceAndClusterCooldown(t *testing.T) {
	newVM, clock, rec, _ := placementFixture(t)
	ctx := context.Background()

	vm1 := newVM("vm-1")
	if !vm1.ComposeFailed(ctx, "h1", "host-1", errCompose500) {
		t.Fatal("a MAAS 500 must count")
	}
	if _, ok := vm1.Avoid(ctx)["h1"]; !ok {
		t.Fatal("the failing VM must avoid the host on its next attempt")
	}
	if _, ok := newVM("vm-2").Avoid(ctx)["h1"]; ok {
		t.Fatal("other VMs must not avoid the host after one failure")
	}

	newVM("vm-2").ComposeFailed(ctx, "h1", "host-1", errCompose500)
	if ev := drainPlacementEvents(rec); len(ev) != 0 {
		t.Fatalf("no cooldown before %d failures: %v", 3, ev)
	}
	newVM("vm-3").ComposeFailed(ctx, "h1", "host-1", errCompose500)
	ev := drainPlacementEvents(rec)
	if len(ev) != 1 || !strings.Contains(ev[0], HostCooldownStartedEvent) || !strings.Contains(ev[0], "for 5m0s after 3 failures (last: compose)") {
		t.Fatalf("want one HostCooldownStarted after 3 failures, got %v", ev)
	}
	until, ok := newVM("vm-9").Avoid(ctx)["h1"]
	if !ok || !until.Equal(clock.Add(5*time.Minute)) {
		t.Fatalf("every VM of the cluster must avoid the host for 5m: %v %v", until, ok)
	}

	// A failure during the cooldown (an all-hosts fallback) keeps it: no new event.
	newVM("vm-4").ComposeFailed(ctx, "h1", "host-1", errCompose500)
	if ev := drainPlacementEvents(rec); len(ev) != 0 {
		t.Fatalf("no repeat event during a cooldown: %v", ev)
	}

	// After the cooldown, one more failure starts a longer one at once.
	*clock = clock.Add(6 * time.Minute)
	if _, ok := newVM("vm-9").Avoid(ctx)["h1"]; ok {
		t.Fatal("the cooldown must expire")
	}
	newVM("vm-5").ComposeFailed(ctx, "h1", "host-1", errCompose500)
	ev = drainPlacementEvents(rec)
	if len(ev) != 1 || !strings.Contains(ev[0], "for 10m0s after a failure after its previous cooldown") {
		t.Fatalf("want a 10m cooldown after the next failure, got %v", ev)
	}

	// A successful compose clears the memory and says so.
	*clock = clock.Add(11 * time.Minute)
	vm6 := newVM("vm-6")
	vm6.ComposeSucceeded(ctx, "h1", "host-1")
	ev = drainPlacementEvents(rec)
	if len(ev) != 1 || !strings.Contains(ev[0], HostCooldownClearedEvent) {
		t.Fatalf("want HostCooldownCleared, got %v", ev)
	}
	newVM("vm-7").ComposeFailed(ctx, "h1", "host-1", errCompose500)
	if ev := drainPlacementEvents(rec); len(ev) != 0 {
		t.Fatalf("after a success the count starts again from zero: %v", ev)
	}
}

// Client timeouts, 409 and IP-pool errors say nothing about the host.
func TestPlacementUncountedErrorsLeaveNoMemory(t *testing.T) {
	newVM, _, rec, c := placementFixture(t)
	ctx := context.Background()
	for _, err := range []error{
		errors.New("context deadline exceeded"),
		errors.New("status: 409, message: conflict"),
		errors.New("status: 503, message: No more IPs available in subnet"),
	} {
		vm := newVM("vm-1")
		if vm.ComposeFailed(ctx, "h1", "host-1", err) {
			t.Fatalf("%v must not count", err)
		}
		if len(vm.Avoid(ctx)) != 0 {
			t.Fatalf("%v must not cause avoidance", err)
		}
	}
	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "ns", Name: placementConfigMapPrefix + "wlc"}, cm); err == nil {
		t.Fatalf("no cluster state may be written: %v", cm.Data)
	}
	if ev := drainPlacementEvents(rec); len(ev) != 0 {
		t.Fatalf("no events: %v", ev)
	}
}

// AllHostsCoolingDown fires once when placement falls back, not on every attempt.
func TestPlacementAllHostsCoolingDownOnStateChange(t *testing.T) {
	newVM, _, rec, _ := placementFixture(t)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		newVM("vm").ComposeFailed(ctx, "h1", "host-1", errCompose500)
	}
	drainPlacementEvents(rec)

	newVM("vm-a").AllHostsCoolingDown(ctx, true, "h1")
	newVM("vm-b").AllHostsCoolingDown(ctx, true, "h1")
	ev := drainPlacementEvents(rec)
	if len(ev) != 1 || !strings.Contains(ev[0], AllHostsCoolingDownEvent) {
		t.Fatalf("want one AllHostsCoolingDown, got %v", ev)
	}
	newVM("vm-c").AllHostsCoolingDown(ctx, false, "h2")
	newVM("vm-d").AllHostsCoolingDown(ctx, true, "h1")
	if ev := drainPlacementEvents(rec); len(ev) != 1 {
		t.Fatalf("a new fallback after recovery is reported again, got %v", ev)
	}
}

// Review on #474: a MAAS 5xx while releasing a VM counts toward the host's
// cluster cooldown, alongside compose failures; a timeout does not.
func TestPlacementReleaseFailuresCountTowardCooldown(t *testing.T) {
	newVM, _, rec, _ := placementFixture(t)
	ctx := context.Background()
	if newVM("vm-1").ReleaseFailed(ctx, "h1", "host-1", errors.New("context deadline exceeded")) {
		t.Fatal("a release timeout must not count")
	}
	newVM("vm-1").ComposeFailed(ctx, "h1", "host-1", errCompose500)
	newVM("vm-2").ReleaseFailed(ctx, "h1", "host-1", errors.New("status: 500, message: ExitError: exit status 1"))
	if ev := drainPlacementEvents(rec); len(ev) != 0 {
		t.Fatalf("no cooldown before 3 failures: %v", ev)
	}
	if _, ok := newVM("vm-3").Avoid(ctx)["h1"]; ok {
		t.Fatal("a release failure must not add per-VM avoidance for other VMs")
	}
	newVM("vm-3").ReleaseFailed(ctx, "h1", "host-1", errors.New("status: 500, message: ExitError: exit status 1"))
	ev := drainPlacementEvents(rec)
	if len(ev) != 1 || !strings.Contains(ev[0], "after 3 failures (last: VM release)") {
		t.Fatalf("want one HostCooldownStarted after compose + release failures, got %v", ev)
	}
}
