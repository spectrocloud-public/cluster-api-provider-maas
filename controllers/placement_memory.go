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
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maasmachine "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/machine"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
)

const (
	// composeRetryDelay spaces the next attempt after a counted compose failure.
	composeRetryDelay = 10 * time.Second

	// ComposeRetryAfterAnnotation holds the earliest time (RFC3339) this VM may
	// compose again after a counted compose failure. RequeueAfter alone does not
	// space attempts: the avoidance patch wakes the MaasMachine watch at once.
	ComposeRetryAfterAnnotation = "maas.lxd.io/compose-retry-after"

	// ComposeAvoidAnnotation holds this VM's vm-hosts to avoid after a counted
	// compose failure: a JSON map of vm-host system ID to RFC3339 expiry.
	ComposeAvoidAnnotation = "maas.lxd.io/compose-avoid"

	// placementConfigMapPrefix names the per-cluster ConfigMap that holds vm-host
	// failure counts and cooldowns shared by every VM of the cluster.
	placementConfigMapPrefix = "capmaas-placement-"
	placementConfigMapKey    = "hosts"

	HostCooldownStartedEvent = "HostCooldownStarted"
	HostCooldownClearedEvent = "HostCooldownCleared"
	AllHostsCoolingDownEvent = "AllHostsCoolingDown"
)

// clusterHostMemory is one vm-host's failure memory for a cluster. Failures
// counts toward the first cooldown; Level is the number of cooldowns so far,
// so a failure after a cooldown ended starts a longer one at once.
type clusterHostMemory struct {
	Name     string `json:"name,omitempty"`
	Failures int    `json:"failures,omitempty"`
	Level    int    `json:"level,omitempty"`
	Until    string `json:"until,omitempty"`
}

type clusterPlacementState struct {
	Hosts      map[string]*clusterHostMemory `json:"hosts,omitempty"`
	AllCooling bool                          `json:"allCooling,omitempty"`
}

// placementMemory implements maasmachine.PlacementTracker for one MaasMachine
// reconcile: per-VM avoidance on the MaasMachine (persisted by the scope patch)
// and per-cluster cooldowns in a ConfigMap in the cluster namespace.
//
// Both are read through reader, which is the manager's uncached API reader in
// production. A compose failure is retried within milliseconds, before the
// informer cache has the avoidance just written; reading the cache there picked
// the failed host again (PCP-8306 T2 lab run: two 503s on the same host, counted
// twice). Writes go through client.
type placementMemory struct {
	client   client.Client
	reader   client.Reader
	recorder record.EventRecorder
	machine  *scope.MachineScope
	cluster  *scope.ClusterScope
	now      func() time.Time

	// liveAvoid caches the MaasMachine's avoidance as read from the API server,
	// so one reconcile reads it once.
	liveAvoid map[string]time.Time
}

func (r *MaasMachineReconciler) placementTracker(ms *scope.MachineScope, cs *scope.ClusterScope) maasmachine.PlacementTracker {
	if cs == nil || cs.Cluster == nil {
		return nil
	}
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	return &placementMemory{client: r.Client, reader: reader, recorder: r.Recorder, machine: ms, cluster: cs, now: time.Now}
}

// countedComposeFailure reports a compose failure that counted against its
// vm-host. The reconcile requeues after composeRetryDelay instead of returning
// the error.
func countedComposeFailure(err error) bool {
	var ce *maasmachine.ComposeError
	return errors.As(err, &ce) && ce.Counted
}

// composeRetryWait reports how long this VM must wait before composing again,
// capped at composeRetryDelay so a skewed clock cannot hold it longer.
func composeRetryWait(mm *infrav1beta1.MaasMachine, now time.Time) (time.Duration, bool) {
	raw := mm.Annotations[ComposeRetryAfterAnnotation]
	if raw == "" {
		return 0, false
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return 0, false
	}
	wait := t.Sub(now)
	if wait <= 0 {
		return 0, false
	}
	if wait > composeRetryDelay {
		wait = composeRetryDelay
	}
	return wait, true
}

// setComposeRetryAfter records the earliest next compose; the scope patch
// persists it.
func setComposeRetryAfter(mm *infrav1beta1.MaasMachine, now time.Time) {
	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	// Round up: RFC3339 drops sub-second precision.
	mm.Annotations[ComposeRetryAfterAnnotation] = now.Add(composeRetryDelay + time.Second).UTC().Format(time.RFC3339)
}

func clearComposeRetryAfter(mm *infrav1beta1.MaasMachine) {
	delete(mm.Annotations, ComposeRetryAfterAnnotation)
}

func (p *placementMemory) read() client.Reader {
	if p.reader != nil {
		return p.reader
	}
	return p.client
}

func (p *placementMemory) configMapKey() client.ObjectKey {
	return client.ObjectKey{Namespace: p.cluster.Cluster.Namespace, Name: placementConfigMapPrefix + p.cluster.Cluster.Name}
}

// vmAvoid returns this VM's avoidance: the in-memory MaasMachine's merged with
// the live object's, keeping the later deadline per host. The in-memory object
// can be a stale cache copy; merging also keeps setVMAvoid from patching away an
// entry it never saw.
func (p *placementMemory) vmAvoid() map[string]time.Time {
	out := parseAvoid(p.machine.MaasMachine.Annotations[ComposeAvoidAnnotation])
	for id, until := range p.readLiveAvoid() {
		if cur, ok := out[id]; !ok || until.After(cur) {
			out[id] = until
		}
	}
	return out
}

func (p *placementMemory) readLiveAvoid() map[string]time.Time {
	if p.liveAvoid != nil {
		return p.liveAvoid
	}
	p.liveAvoid = map[string]time.Time{}
	mm := p.machine.MaasMachine
	if mm == nil || mm.Name == "" {
		return p.liveAvoid
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	live := &infrav1beta1.MaasMachine{}
	if err := p.read().Get(ctx, client.ObjectKeyFromObject(mm), live); err != nil {
		if !apierrors.IsNotFound(err) {
			p.machine.Error(err, "cannot read live compose avoidance; using the cached copy")
		}
		return p.liveAvoid
	}
	p.liveAvoid = parseAvoid(live.Annotations[ComposeAvoidAnnotation])
	return p.liveAvoid
}

func parseAvoid(raw string) map[string]time.Time {
	out := map[string]time.Time{}
	if raw == "" {
		return out
	}
	var m map[string]string
	if json.Unmarshal([]byte(raw), &m) != nil {
		return out
	}
	for id, until := range m {
		if t, err := time.Parse(time.RFC3339, until); err == nil {
			out[id] = t
		}
	}
	return out
}

func (p *placementMemory) setVMAvoid(avoid map[string]time.Time) {
	now := p.now()
	m := map[string]string{}
	for id, until := range avoid {
		if until.After(now) {
			m[id] = until.UTC().Format(time.RFC3339)
		}
	}
	mm := p.machine.MaasMachine
	// What is written here is the truth from now on in this reconcile; an entry
	// removed here must not come back from the earlier live read.
	p.liveAvoid = map[string]time.Time{}
	for id, until := range m {
		if t, err := time.Parse(time.RFC3339, until); err == nil {
			p.liveAvoid[id] = t
		}
	}
	if len(m) == 0 {
		delete(mm.Annotations, ComposeAvoidAnnotation)
		return
	}
	raw, _ := json.Marshal(m)
	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	mm.Annotations[ComposeAvoidAnnotation] = string(raw)
}

func (p *placementMemory) load(ctx context.Context) (*corev1.ConfigMap, clusterPlacementState, error) {
	state := clusterPlacementState{Hosts: map[string]*clusterHostMemory{}}
	cm := &corev1.ConfigMap{}
	err := p.read().Get(ctx, p.configMapKey(), cm)
	if apierrors.IsNotFound(err) {
		return nil, state, nil
	}
	if err != nil {
		return nil, state, err
	}
	if raw := cm.Data[placementConfigMapKey]; raw != "" {
		_ = json.Unmarshal([]byte(raw), &state)
	}
	if state.Hosts == nil {
		state.Hosts = map[string]*clusterHostMemory{}
	}
	return cm, state, nil
}

func (p *placementMemory) save(ctx context.Context, cm *corev1.ConfigMap, state clusterPlacementState) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if cm == nil {
		key := p.configMapKey()
		cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace,
			Labels: map[string]string{"app.kubernetes.io/managed-by": "capmaas"}}}
		cm.OwnerReferences = []metav1.OwnerReference{{APIVersion: clusterv1.GroupVersion.String(), Kind: "Cluster",
			Name: p.cluster.Cluster.Name, UID: p.cluster.Cluster.UID}}
		cm.Data = map[string]string{placementConfigMapKey: string(raw)}
		return p.client.Create(ctx, cm)
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[placementConfigMapKey] = string(raw)
	return p.client.Update(ctx, cm)
}

// update applies fn to the cluster state with conflict retry. fn reports whether
// anything changed; nothing is written otherwise.
func (p *placementMemory) update(ctx context.Context, fn func(state *clusterPlacementState) bool) error {
	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
	}, func() error {
		cm, state, err := p.load(ctx)
		if err != nil {
			return err
		}
		if !fn(&state) {
			return nil
		}
		return p.save(ctx, cm, state)
	})
}

func (p *placementMemory) event(eventType, reason, format string, args ...interface{}) {
	if p.recorder == nil {
		return
	}
	var obj client.Object = p.machine.MaasMachine
	if p.cluster.MaasCluster != nil {
		obj = p.cluster.MaasCluster
	}
	p.recorder.Eventf(obj, eventType, reason, format, args...)
}

// Avoid merges this VM's avoidance with the cluster's active cooldowns.
func (p *placementMemory) Avoid(ctx context.Context) map[string]time.Time {
	now := p.now()
	avoid := map[string]time.Time{}
	for id, until := range p.vmAvoid() {
		if until.After(now) {
			avoid[id] = until
		}
	}
	_, state, err := p.load(ctx)
	if err != nil {
		p.machine.Error(err, "cannot read placement cooldowns; placing without them")
		return avoid
	}
	for id, h := range state.Hosts {
		until, perr := time.Parse(time.RFC3339, h.Until)
		if perr != nil || !until.After(now) {
			continue
		}
		if cur, ok := avoid[id]; !ok || until.After(cur) {
			avoid[id] = until
		}
	}
	return avoid
}

func (p *placementMemory) ComposeFailed(ctx context.Context, hostID, hostName string, cause error) bool {
	if !maasmachine.CountsAsHostFailure(cause) {
		return false
	}
	vm := p.vmAvoid()
	vm[hostID] = p.now().Add(maasmachine.ComposeCooldownBase)
	p.setVMAvoid(vm)
	p.hostFailed(ctx, hostID, hostName, "compose")
	return true
}

// ReleaseFailed counts a MAAS 5xx while releasing one of the host's VMs toward
// the cluster cooldown. There is no per-VM avoidance: the VM is going away.
func (p *placementMemory) ReleaseFailed(ctx context.Context, hostID, hostName string, cause error) bool {
	if !maasmachine.CountsAsHostFailure(cause) {
		return false
	}
	p.hostFailed(ctx, hostID, hostName, "VM release")
	return true
}

// hostFailed counts one failure of the host for the cluster and starts or
// extends its cooldown when due.
func (p *placementMemory) hostFailed(ctx context.Context, hostID, hostName, what string) {
	now := p.now()
	var started *clusterHostMemory
	var startedAfter string
	err := p.update(ctx, func(state *clusterPlacementState) bool {
		started, startedAfter = nil, ""
		h := state.Hosts[hostID]
		if h == nil {
			h = &clusterHostMemory{}
			state.Hosts[hostID] = h
		}
		h.Name = hostName
		if until, perr := time.Parse(time.RFC3339, h.Until); perr == nil && until.After(now) {
			// Already cooling down (a fallback attempt failed): keep the cooldown.
			return true
		}
		if h.Level > 0 {
			h.Level++
			startedAfter = "a failure after its previous cooldown"
		} else {
			h.Failures++
			if h.Failures < maasmachine.ComposeFailureThreshold {
				return true
			}
			h.Level = 1
			startedAfter = fmt.Sprintf("%d failures (last: %s)", h.Failures, what)
		}
		h.Failures = 0
		h.Until = now.Add(maasmachine.CooldownFor(h.Level)).UTC().Format(time.RFC3339)
		cp := *h
		started = &cp
		return true
	})
	if err != nil {
		p.machine.Error(err, "cannot record host failure for placement", "host", hostID, "failure", what)
		return
	}
	if started != nil {
		p.event(corev1.EventTypeWarning, HostCooldownStartedEvent,
			"vm-host %s (%s) excluded from placement for cluster %s for %s after %s (until %s)",
			hostName, hostID, p.cluster.Cluster.Name, maasmachine.CooldownFor(started.Level), startedAfter, started.Until)
	}
}

func (p *placementMemory) ComposeSucceeded(ctx context.Context, hostID, hostName string) {
	vm := p.vmAvoid()
	if _, ok := vm[hostID]; ok {
		delete(vm, hostID)
		p.setVMAvoid(vm)
	}
	cleared := false
	err := p.update(ctx, func(state *clusterPlacementState) bool {
		// Reset on every attempt: after a conflict the reloaded state may show
		// another reconcile already cleared it, and that one reports it.
		cleared = false
		h, ok := state.Hosts[hostID]
		if !ok {
			return false
		}
		cleared = h.Level > 0
		delete(state.Hosts, hostID)
		return true
	})
	if err != nil {
		p.machine.Error(err, "cannot clear placement memory", "vmHost", hostID)
		return
	}
	if cleared {
		p.event(corev1.EventTypeNormal, HostCooldownClearedEvent,
			"vm-host %s (%s) composed successfully for cluster %s; its cooldown is cleared", hostName, hostID, p.cluster.Cluster.Name)
	}
}

func (p *placementMemory) AllHostsCoolingDown(ctx context.Context, cooling bool, chosen string) {
	changed := false
	err := p.update(ctx, func(state *clusterPlacementState) bool {
		changed = false
		// No ConfigMap reads as AllCooling false, so recovery never creates one;
		// a true flag is reset even when no host entry is left.
		if state.AllCooling == cooling {
			return false
		}
		state.AllCooling = cooling
		changed = true
		return true
	})
	if err != nil || !changed || !cooling {
		return
	}
	p.event(corev1.EventTypeWarning, AllHostsCoolingDownEvent,
		"every eligible vm-host for cluster %s is excluded after compose failures; trying %s, whose cooldown ends first", p.cluster.Cluster.Name, chosen)
}
