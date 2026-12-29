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
	"fmt"
	"sort"
	"time"

	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
	"github.com/spectrocloud/maas-client-go/maasclient"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// cpAckRequeue is how often VEC looks again while a host session it should
// acknowledge is waiting for this cluster's control plane to become whole.
const cpAckRequeue = 30 * time.Second

// etcdMemberHealthyCondition is the KCP Machine condition for the Machine's etcd
// member. It is absent with external etcd.
const etcdMemberHealthyCondition = "EtcdMemberHealthy"

// cpVM is a non-deleting CP Machine of this cluster with its MAAS VM.
type cpVM struct {
	machine  *clusterv1.Machine
	systemID string
	host     string
	pool     string
	tags     []string
}

// acknowledgeHostSessionsWithoutOurCP answers an HCP host session that may be
// waiting on a CP this cluster no longer has on that host (PCP-8361).
//
// The HCP host records the WLC CP VMs on it when it takes a normal maintenance
// session and waits for each WLC to tag a replacement with its ready-op tag. If
// the WLC's MachineHealthCheck deleted that CP before (or just after) the host
// took the session, the normal path below never runs for it, because it only
// evicts CP Machines that are not deleting, so nothing ever tags a replacement
// and the host waits until its evacuation timeout.
//
// This is keyed on the host, not on a deleting Machine, so it does not depend on
// seeing the old CP Machine before it is gone. For each host with a live
// evacuation op (maintenance, noschedule and op tags, no out-of-service tag;
// never during a dry-run hold, which has no op tag) in the resource pool of one
// of this cluster's CP VMs, it tags one CP VM of this cluster in that pool with
// the host's ready-op tag when all of these hold:
//   - no non-deleting CP Machine of this cluster is on that host, and every one
//     of them resolves to a MAAS VM (otherwise the normal path owns the host);
//   - this cluster has no session of its own (the caller runs it only then);
//   - the control plane is whole: as many non-deleting CP Machines as KCP
//     replicas, each Ready, NodeHealthy, UpToDate and, with stacked etcd,
//     EtcdMemberHealthy, and KCP Available and not paused.
//
// The host's gate only checks the clusters in its snapshot, and the tag names
// the host's op, so tagging for a session that never recorded this cluster
// changes nothing; the HCP deletes the ready-op tag definition when the session
// ends.
//
// The bool result reports that such a host session is still waiting on this
// cluster (its control plane is not whole yet, or tagging failed), so the
// caller looks again soon.
func (r *VMEvacuationReconciler) acknowledgeHostSessionsWithoutOurCP(
	ctx context.Context,
	maasClient maasclient.ClientSetInterface,
	cluster *clusterv1.Cluster,
	kcp *unstructured.Unstructured,
	log logr.Logger,
) (bool, error) {
	machines := &clusterv1.MachineList{}
	if err := r.List(ctx, machines, client.InNamespace(cluster.Namespace), client.MatchingLabels{
		clusterv1.ClusterNameLabel:         cluster.Name,
		clusterv1.MachineControlPlaneLabel: "",
	}); err != nil {
		return false, errors.Wrap(err, "failed to list CP machines")
	}
	var live []*clusterv1.Machine
	for i := range machines.Items {
		if machines.Items[i].DeletionTimestamp.IsZero() {
			live = append(live, &machines.Items[i])
		}
	}
	if len(live) == 0 {
		return false, nil
	}

	// One MAAS list gives every host's tags and pool and every VM's parent.
	all, err := maasClient.Machines().List(ctx, nil)
	if err != nil {
		return false, errors.Wrap(err, "failed to list MAAS machines")
	}
	byID := make(map[string]maasclient.Machine, len(all))
	var opHosts []maasclient.Machine
	for _, m := range all {
		byID[m.SystemID()] = m
		if _, ok := liveEvacuationOpID(m.Tags()); ok {
			opHosts = append(opHosts, m)
		}
	}
	if len(opHosts) == 0 {
		return false, nil
	}

	liveVMs := make([]cpVM, 0, len(live))
	resolved := true
	for _, m := range live {
		vm, err := r.resolveCPVM(ctx, m, byID)
		if err != nil {
			return false, err
		}
		if vm.host == "" {
			resolved = false
		}
		liveVMs = append(liveVMs, vm)
	}
	sort.Slice(liveVMs, func(i, j int) bool { return liveVMs[i].machine.Name < liveVMs[j].machine.Name })

	clusterTag := ""
	pools := map[string]bool{}
	onHost := map[string]bool{}
	for _, vm := range liveVMs {
		if vm.host == "" {
			continue
		}
		pools[vm.pool] = true
		onHost[vm.host] = true
		for _, t := range vm.tags {
			if clusterTag == "" && maintenance.IsVMClusterTag(t) {
				clusterTag = t
			}
		}
	}
	if clusterTag == "" {
		return false, nil
	}

	sort.Slice(opHosts, func(i, j int) bool { return opHosts[i].SystemID() < opHosts[j].SystemID() })
	waiting := false
	checkedWhole, whole, why := false, false, ""
	for _, host := range opHosts {
		hostID, pool := host.SystemID(), host.ResourcePoolName()
		if !pools[pool] || onHost[hostID] {
			// Not this cluster's pool, or a CP of this cluster is still on the
			// host: the normal path evicts it and tags its replacement.
			continue
		}
		opID, _ := liveEvacuationOpID(host.Tags())
		readyTag := maintenance.BuildVMReadyOpTag(opID)
		var chosen *cpVM
		for i := range liveVMs {
			if liveVMs[i].host != "" && liveVMs[i].pool == pool {
				chosen = &liveVMs[i]
				break
			}
		}
		if chosen == nil {
			continue
		}
		if hasTag(chosen.tags, readyTag) && hasTag(chosen.tags, maintenance.TagVMControlPlane) && hasTag(chosen.tags, clusterTag) {
			continue
		}
		if !resolved {
			// A CP whose VM is not known yet could be on this host.
			log.V(1).Info("A host maintenance session may need an acknowledgement, but a CP Machine of this cluster has no MAAS VM yet; waiting",
				"opID", opID, "host", hostID)
			waiting = true
			continue
		}
		if !checkedWhole {
			whole, why = controlPlaneWhole(kcp, live)
			checkedWhole = true
		}
		if !whole {
			log.V(1).Info("A host maintenance session may need an acknowledgement, but the control plane is not whole yet",
				"opID", opID, "host", hostID, "reason", why)
			waiting = true
			continue
		}
		if err := tagCPVMForAck(ctx, maasClient, chosen.systemID, clusterTag, opID); err != nil {
			return true, err
		}
		log.Info("Acknowledged a host maintenance session: this cluster has no CP on the host and its control plane is whole",
			"opID", opID, "host", hostID, "resourcePool", pool, "taggedVM", chosen.systemID,
			"taggedMachine", chosen.machine.Name, "readyTag", readyTag)
	}
	return waiting, nil
}

// resolveCPVM finds a CP Machine's MAAS VM (system ID, parent host, pool and
// tags) in a MAAS machine list keyed by system ID. host stays empty when the
// Machine has no VM in MAAS yet.
func (r *VMEvacuationReconciler) resolveCPVM(ctx context.Context, m *clusterv1.Machine, byID map[string]maasclient.Machine) (cpVM, error) {
	vm := cpVM{machine: m}
	if m.Spec.InfrastructureRef.Name == "" {
		return vm, nil
	}
	mm := &infrav1beta1.MaasMachine{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: m.Namespace, Name: m.Spec.InfrastructureRef.Name}, mm); err != nil {
		if apierrors.IsNotFound(err) {
			return vm, nil
		}
		return vm, errors.Wrapf(err, "failed to get MaasMachine %s", m.Spec.InfrastructureRef.Name)
	}
	if mm.Spec.ProviderID == nil || *mm.Spec.ProviderID == "" {
		return vm, nil
	}
	vm.systemID = extractSystemIDFromProviderID(*mm.Spec.ProviderID)
	det, ok := byID[vm.systemID]
	if vm.systemID == "" || !ok {
		return vm, nil
	}
	vm.host = det.Parent()
	vm.pool = det.ResourcePoolName()
	vm.tags = det.Tags()
	return vm, nil
}

// tagCPVMForAck puts the CP, cluster and ready-op tags on a VM and reads it back:
// the MAAS client does not check the HTTP status of a tag assignment, so a
// refused assignment would otherwise look like success.
func tagCPVMForAck(ctx context.Context, maasClient maasclient.ClientSetInterface, systemID, clusterTag, opID string) error {
	ts := maasClient.Tags()
	for _, tag := range []string{maintenance.TagVMControlPlane, clusterTag} {
		_ = ts.Create(ctx, tag) // an existing tag is fine
		if err := ts.Assign(ctx, tag, systemID); err != nil {
			return errors.Wrapf(err, "failed to tag VM %s with %s", systemID, tag)
		}
	}
	if err := maintenance.TagVMReadyOp(ctx, maasClient, systemID, opID); err != nil {
		return errors.Wrapf(err, "failed to tag VM %s with the ready-op tag", systemID)
	}
	det, err := maasClient.Machines().Machine(systemID).Get(ctx)
	if err != nil {
		return errors.Wrapf(err, "failed to read back VM %s", systemID)
	}
	for _, tag := range []string{maintenance.TagVMControlPlane, clusterTag, maintenance.BuildVMReadyOpTag(opID)} {
		if !hasTag(det.Tags(), tag) {
			return fmt.Errorf("MAAS did not tag VM %s with %s", systemID, tag)
		}
	}
	return nil
}

// controlPlaneWhole reports whether the control plane is whole with its
// non-deleting CP Machines alone, and why not.
func controlPlaneWhole(kcp *unstructured.Unstructured, live []*clusterv1.Machine) (bool, string) {
	if kcp == nil {
		return false, "KubeadmControlPlane not found"
	}
	if paused, found, _ := unstructured.NestedBool(kcp.Object, "spec", "paused"); found && paused {
		return false, "KubeadmControlPlane is paused"
	}
	replicas, found, _ := unstructured.NestedInt64(kcp.Object, "spec", "replicas")
	if !found || replicas < 1 {
		return false, "KubeadmControlPlane has no spec.replicas"
	}
	if !kcpConditionTrue(kcp, "Available") {
		return false, "KubeadmControlPlane is not Available"
	}
	if int64(len(live)) != replicas {
		return false, fmt.Sprintf("%d non-deleting CP Machines, want %d", len(live), replicas)
	}
	for _, m := range live {
		if m.Status.NodeRef.Name == "" {
			return false, fmt.Sprintf("Machine %s has no Node", m.Name)
		}
		for _, cond := range []string{clusterv1.MachineReadyCondition, clusterv1.MachineNodeHealthyCondition, clusterv1.MachineUpToDateCondition} {
			if !meta.IsStatusConditionTrue(m.Status.Conditions, cond) {
				return false, fmt.Sprintf("Machine %s is not %s", m.Name, cond)
			}
		}
		if c := meta.FindStatusCondition(m.Status.Conditions, etcdMemberHealthyCondition); c != nil && c.Status != metav1.ConditionTrue {
			return false, fmt.Sprintf("Machine %s etcd member is not healthy", m.Name)
		}
	}
	return true, ""
}

func kcpConditionTrue(kcp *unstructured.Unstructured, condType string) bool {
	conds, _, _ := unstructured.NestedSlice(kcp.Object, "status", "conditions")
	for _, c := range conds {
		cm, ok := c.(map[string]interface{})
		if !ok {
			continue
		}
		if cm["type"] == condType {
			return cm["status"] == string(metav1.ConditionTrue)
		}
	}
	return false
}
