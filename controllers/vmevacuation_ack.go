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

// cpAckRequeue is how often VEC looks again while one of its CP Machines is
// deleting, so it acknowledges a host session soon after the host takes it.
const cpAckRequeue = 30 * time.Second

// etcdMemberHealthyCondition is the KCP Machine condition for the Machine's etcd
// member. It is absent with external etcd.
const etcdMemberHealthyCondition = "EtcdMemberHealthy"

// cpVM is a CP Machine of this cluster with its MAAS VM.
type cpVM struct {
	machine  *clusterv1.Machine
	systemID string
	host     string
	pool     string
	tags     []string
}

// acknowledgeCPsReplacedOutsideSession answers an HCP host session for a CP this
// cluster already replaced on its own (PCP-8361).
//
// The HCP host records the WLC CP VMs on it when it takes a normal maintenance
// session and waits for each WLC to tag a replacement with its ready-op tag. If
// the WLC's MachineHealthCheck deleted that CP before (or just after) the host
// took the session, the normal path below never runs for it, because it only
// evicts CP Machines that are not deleting, so nothing ever tags a replacement
// and the host waits until its evacuation timeout.
//
// This tags one healthy CP VM of this cluster, in the host's resource pool, with
// the host's ready-op tag when all of these hold:
//   - one of this cluster's CP Machines is deleting and its VM is on a host with
//     a live evacuation op (maintenance, noschedule and op tags, no
//     out-of-service tag; never during a dry-run hold, which has no op tag);
//   - this cluster has no other CP on that host and no session of its own (the
//     caller runs it only when there is none);
//   - the control plane is whole without the deleting CP: as many non-deleting
//     CP Machines as KCP replicas, each Ready, NodeHealthy, UpToDate and, with
//     stacked etcd, EtcdMemberHealthy, and KCP Available and not paused.
//
// The bool result reports that a CP Machine of this cluster is deleting, so the
// caller looks again soon.
func (r *VMEvacuationReconciler) acknowledgeCPsReplacedOutsideSession(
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
	var deleting, live []*clusterv1.Machine
	for i := range machines.Items {
		m := &machines.Items[i]
		if m.DeletionTimestamp.IsZero() {
			live = append(live, m)
		} else {
			deleting = append(deleting, m)
		}
	}
	if len(deleting) == 0 {
		return false, nil
	}

	if whole, why := controlPlaneWholeWithoutDeleting(kcp, live); !whole {
		log.V(1).Info("A CP Machine is deleting but the control plane is not whole without it; not acknowledging any host session yet",
			"reason", why)
		return true, nil
	}

	liveVMs := make([]cpVM, 0, len(live))
	liveOnHost := map[string]int{}
	for _, m := range live {
		vm, err := r.resolveCPVM(ctx, maasClient, m)
		if err != nil {
			return true, err
		}
		liveVMs = append(liveVMs, vm)
		liveOnHost[vm.host]++
	}
	sort.Slice(liveVMs, func(i, j int) bool { return liveVMs[i].machine.Name < liveVMs[j].machine.Name })

	for _, m := range deleting {
		old, err := r.resolveCPVM(ctx, maasClient, m)
		if err != nil {
			if isMAASNotFound(err) {
				continue // the old VM is gone, so no host session can have recorded it from now on
			}
			return true, err
		}
		if old.host == "" {
			continue
		}
		clusterTag := ""
		for _, t := range old.tags {
			if maintenance.IsVMClusterTag(t) {
				clusterTag = t
				break
			}
		}
		if clusterTag == "" {
			continue
		}
		hostMachine, err := maasClient.Machines().Machine(old.host).Get(ctx)
		if err != nil {
			return true, errors.Wrapf(err, "failed to get host %s", old.host)
		}
		opID, inSession := liveEvacuationOpID(hostMachine.Tags())
		if !inSession {
			continue
		}
		if liveOnHost[old.host] > 0 {
			// Another CP of this cluster is still on the host: the normal path evicts
			// it and tags its replacement.
			continue
		}
		readyTag := maintenance.BuildVMReadyOpTag(opID)
		var chosen *cpVM
		for i := range liveVMs {
			if liveVMs[i].pool == hostMachine.ResourcePoolName() {
				chosen = &liveVMs[i]
				break
			}
		}
		if chosen == nil {
			log.Info("CP replaced outside the host's maintenance session, but no CP of this cluster is in the host's resource pool; the host waits for its evacuation timeout",
				"opID", opID, "host", old.host, "resourcePool", hostMachine.ResourcePoolName(), "deletingMachine", m.Name)
			continue
		}
		if hasTag(chosen.tags, readyTag) && hasTag(chosen.tags, maintenance.TagVMControlPlane) && hasTag(chosen.tags, clusterTag) {
			continue
		}
		if err := tagCPVMForAck(ctx, maasClient, chosen.systemID, clusterTag, opID); err != nil {
			return true, err
		}
		log.Info("Acknowledged a host maintenance session for a CP this cluster already replaced outside it",
			"opID", opID, "host", old.host, "deletingMachine", m.Name, "taggedVM", chosen.systemID,
			"taggedMachine", chosen.machine.Name, "readyTag", readyTag)
	}
	return true, nil
}

// resolveCPVM reads a CP Machine's MAAS VM: system ID, parent host, pool and tags.
func (r *VMEvacuationReconciler) resolveCPVM(ctx context.Context, maasClient maasclient.ClientSetInterface, m *clusterv1.Machine) (cpVM, error) {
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
	if vm.systemID == "" {
		return vm, nil
	}
	det, err := maasClient.Machines().Machine(vm.systemID).Get(ctx)
	if err != nil {
		return vm, errors.Wrapf(err, "failed to get VM %s", vm.systemID)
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

// controlPlaneWholeWithoutDeleting reports whether the control plane is whole
// without its deleting CP Machines, and why not.
func controlPlaneWholeWithoutDeleting(kcp *unstructured.Unstructured, live []*clusterv1.Machine) (bool, string) {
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

// isMAASNotFound reports whether a MAAS client error is a 404.
func isMAASNotFound(err error) bool {
	code, ok := maasclient.HTTPStatus(err)
	return ok && code == 404
}
