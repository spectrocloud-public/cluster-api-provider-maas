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
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	pkgerrors "github.com/pkg/errors"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maasmachine "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/machine"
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

// staleCache simulates the informer cache right after a write: it never sees
// the placement ConfigMap. Writes go through to the API server.
type staleCache struct{ client.Client }

func (s staleCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.ConfigMap); ok {
		return apierrors.NewNotFound(corev1.Resource("configmaps"), key.Name)
	}
	return s.Client.Get(ctx, key, obj, opts...)
}

// The retry right after a compose failure gets the MaasMachine from the cache,
// before the avoidance written by the failed attempt arrives. Placement must
// still avoid the host (PCP-8306 T2 lab run: the same host was tried twice).
func TestPlacementAvoidanceSurvivesStaleCachedMaasMachine(t *testing.T) {
	newVM, _, _, c := placementFixture(t)
	ctx := context.Background()
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "vm-1", Namespace: "ns"}}
	if err := c.Create(ctx, mm); err != nil {
		t.Fatal(err)
	}
	stale := mm.DeepCopy() // what the cache still returns to the next reconcile

	first := newVM("vm-1")
	first.machine.MaasMachine = mm.DeepCopy()
	first.reader = c
	if !first.ComposeFailed(ctx, "h1", "host-1", errCompose500) {
		t.Fatal("a MAAS 500 must count")
	}
	// The scope patch persists the annotation to the API server.
	if err := c.Patch(ctx, first.machine.MaasMachine, client.MergeFrom(mm)); err != nil {
		t.Fatal(err)
	}

	retry := newVM("vm-1")
	retry.machine.MaasMachine = stale
	retry.reader = c
	if _, ok := retry.Avoid(ctx)["h1"]; !ok {
		t.Fatal("a retry holding the stale cached MaasMachine must still avoid the failed host")
	}

	// A later write from the stale copy keeps the entry it never saw.
	retry.ComposeFailed(ctx, "h2", "host-2", errCompose500)
	got := parseAvoid(retry.machine.MaasMachine.Annotations[ComposeAvoidAnnotation])
	if _, ok := got["h1"]; !ok {
		t.Fatalf("writing avoidance from a stale copy dropped h1: %v", got)
	}
	if _, ok := got["h2"]; !ok {
		t.Fatalf("new avoidance h2 missing: %v", got)
	}

	// After a success the removed entry must not return from the earlier live read.
	retry.ComposeSucceeded(ctx, "h1", "host-1")
	if _, ok := retry.vmAvoid()["h1"]; ok {
		t.Fatal("h1 cleared by a successful compose came back from the live read")
	}
}

// Cluster counts are read from the API server, not the cache: with a cache that
// lags behind the ConfigMap, three failures still start the cooldown.
func TestPlacementClusterCountsReadPastStaleCache(t *testing.T) {
	newVM, _, rec, c := placementFixture(t)
	ctx := context.Background()
	for i, name := range []string{"vm-1", "vm-2", "vm-3"} {
		p := newVM(name)
		p.client = staleCache{c}
		p.reader = c
		p.ComposeFailed(ctx, "h1", "host-1", errCompose500)
		if i < 2 && len(drainPlacementEvents(rec)) != 0 {
			t.Fatalf("no cooldown before the third failure")
		}
	}
	evs := drainPlacementEvents(rec)
	if len(evs) != 1 || !strings.Contains(evs[0], HostCooldownStartedEvent) || !strings.Contains(evs[0], "after 3 failures") {
		t.Fatalf("want one HostCooldownStarted after 3 failures, got %v", evs)
	}
}

// A counted compose failure, wrapped the way DeployMachine returns it, is
// retried after a delay rather than returned to the rate limiter.
func TestCountedComposeFailureIsRequeuedNotReturned(t *testing.T) {
	counted := pkgerrors.Wrap(pkgerrors.Wrap(&maasmachine.ComposeError{HostID: "h1", HostName: "host-1", Counted: true, Err: errCompose500},
		"compose failed prior to deploy"), "failed to deploy MaasMachine instance")
	if !countedComposeFailure(counted) {
		t.Fatal("a wrapped counted compose failure must be requeued after composeRetryDelay")
	}
	uncounted := pkgerrors.Wrap(&maasmachine.ComposeError{HostID: "h1", Counted: false, Err: errors.New("no free IP in pool")}, "compose failed")
	if countedComposeFailure(uncounted) || countedComposeFailure(errors.New("status: 503")) {
		t.Fatal("only counted compose failures skip the error return")
	}
}

// Review on #474 (follow-up): RequeueAfter does not space compose attempts,
// because the avoidance patch wakes the MaasMachine watch at once. A counted
// failure records the earliest next compose, and the reconcile waits for it.
func TestComposeRetryGate(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	mm := &infrav1beta1.MaasMachine{}
	if _, ok := composeRetryWait(mm, now); ok {
		t.Fatal("no gate before any failure")
	}
	setComposeRetryAfter(mm, now)
	wait, ok := composeRetryWait(mm, now.Add(500*time.Millisecond))
	if !ok || wait <= 0 || wait > composeRetryDelay {
		t.Fatalf("an immediate reconcile must wait, at most %v: %v %v", composeRetryDelay, wait, ok)
	}
	if _, ok := composeRetryWait(mm, now.Add(composeRetryDelay+2*time.Second)); ok {
		t.Fatal("the gate must open after the delay")
	}
	mm.Annotations[ComposeRetryAfterAnnotation] = now.Add(time.Hour).Format(time.RFC3339)
	if wait, _ := composeRetryWait(mm, now); wait != composeRetryDelay {
		t.Fatalf("a far-future value (clock skew) is capped at %v: %v", composeRetryDelay, wait)
	}
	mm.Annotations[ComposeRetryAfterAnnotation] = "garbage"
	if _, ok := composeRetryWait(mm, now); ok {
		t.Fatal("an unparsable value must not block composing")
	}
	clearComposeRetryAfter(mm)
	if _, ok := mm.Annotations[ComposeRetryAfterAnnotation]; ok {
		t.Fatal("a successful compose must clear the gate")
	}
}

// conflictOnce makes vm's first ConfigMap Update run race against the store
// and then fail with a conflict, as when another VM's reconcile wrote the
// ConfigMap in between; the retry reloads what race wrote.
func conflictOnce(t *testing.T, vm *placementMemory, race func(*clusterPlacementState)) {
	t.Helper()
	fired := false
	vm.client = interceptor.NewClient(vm.client.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*corev1.ConfigMap); ok && !fired {
				fired = true
				editPlacementState(t, cl, race)
				return apierrors.NewConflict(corev1.Resource("configmaps"), obj.GetName(), errors.New("modified"))
			}
			return cl.Update(ctx, obj, opts...)
		},
	})
}

func editPlacementState(t *testing.T, c client.Client, fn func(*clusterPlacementState)) {
	t.Helper()
	ctx := context.Background()
	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: "ns", Name: placementConfigMapPrefix + "wlc"}, cm); err != nil {
		t.Fatal(err)
	}
	state := clusterPlacementState{}
	if err := json.Unmarshal([]byte(cm.Data[placementConfigMapKey]), &state); err != nil {
		t.Fatal(err)
	}
	fn(&state)
	raw, _ := json.Marshal(state)
	cm.Data[placementConfigMapKey] = string(raw)
	if err := c.Update(ctx, cm); err != nil {
		t.Fatal(err)
	}
}

// Review on #474 (follow-up): when a conflicting reconcile already cleared the
// host, the retry changes nothing and must not report it a second time.
func TestPlacementClearedNotReportedTwiceAfterConflict(t *testing.T) {
	newVM, _, rec, _ := placementFixture(t)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		newVM("vm").ComposeFailed(ctx, "h1", "host-1", errCompose500)
	}
	drainPlacementEvents(rec)

	vm := newVM("vm-ok")
	conflictOnce(t, vm, func(s *clusterPlacementState) { delete(s.Hosts, "h1") })
	vm.ComposeSucceeded(ctx, "h1", "host-1")
	if ev := drainPlacementEvents(rec); len(ev) != 0 {
		t.Fatalf("the other reconcile reports the clear; this one must not: %v", ev)
	}
}

// Review on #474 (follow-up): a fallback a conflicting reconcile already
// recorded is not reported again.
func TestPlacementAllCoolingNotReportedTwiceAfterConflict(t *testing.T) {
	newVM, _, rec, _ := placementFixture(t)
	ctx := context.Background()
	newVM("vm").ComposeFailed(ctx, "h1", "host-1", errCompose500)
	drainPlacementEvents(rec)

	vm := newVM("vm-a")
	conflictOnce(t, vm, func(s *clusterPlacementState) { s.AllCooling = true })
	vm.AllHostsCoolingDown(ctx, true, "h1")
	if ev := drainPlacementEvents(rec); len(ev) != 0 {
		t.Fatalf("the other reconcile reports the fallback; this one must not: %v", ev)
	}
}

// Review on #474 (follow-up): a successful fallback compose can remove the last
// host entry while AllCooling is still true. Recovery must still reset it, so
// the next fallback is reported.
func TestPlacementAllCoolingResetWhenNoHostsLeft(t *testing.T) {
	newVM, _, rec, _ := placementFixture(t)
	ctx := context.Background()
	fail3 := func() {
		for i := 0; i < 3; i++ {
			newVM("vm").ComposeFailed(ctx, "h1", "host-1", errCompose500)
		}
	}
	fail3()
	newVM("vm-a").AllHostsCoolingDown(ctx, true, "h1")
	newVM("vm-a").ComposeSucceeded(ctx, "h1", "host-1") // last entry removed
	newVM("vm-b").AllHostsCoolingDown(ctx, false, "h2")
	drainPlacementEvents(rec)

	fail3()
	newVM("vm-c").AllHostsCoolingDown(ctx, true, "h1")
	ev := drainPlacementEvents(rec)
	n := 0
	for _, e := range ev {
		if strings.Contains(e, AllHostsCoolingDownEvent) {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("the second fallback must be reported: %v", ev)
	}
}
