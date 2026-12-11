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
	"encoding/base64"
	"fmt"
	"strings"
	"time"

	"github.com/spectrocloud/maas-client-go/maasclient"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	capierrors "sigs.k8s.io/cluster-api/errors"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/annotations"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/predicates"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	//infrav1alpha3 "github.com/spectrocloud/cluster-api-provider-maas/api/v1alpha3"
	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maasdns "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/dns"
	lxd "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/lxd"
	maasmachine "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/machine"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/virsh"
)

var ErrRequeueDNS = errors.New("need to requeue DNS")

// MaasMachineReconciler reconciles a MaasMachine object
type MaasMachineReconciler struct {
	client.Client
	Log      logr.Logger
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
	Tracker  clustercache.ClusterCache
}

//+kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=maasmachines,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=maasmachines/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=clusters;machines,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=get;list;watch;create;update;patch

func (r *MaasMachineReconciler) Reconcile(ctx context.Context, req ctrl.Request) (_ ctrl.Result, rerr error) {
	log := r.Log.WithValues("maasmachine", req.Name)

	// Fetch the MaasMachine instance.
	maasMachine := &infrav1beta1.MaasMachine{}
	err := r.Get(ctx, req.NamespacedName, maasMachine)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Add system-id to logger for better traceability if it's already known
	if maasMachine.Spec.SystemID != nil && *maasMachine.Spec.SystemID != "" {
		log = log.WithValues("system-id", *maasMachine.Spec.SystemID)
	}

	// Fetch the Machine.
	machine, err := util.GetOwnerMachine(ctx, r.Client, maasMachine.ObjectMeta)
	if err != nil {
		return ctrl.Result{}, err
	}
	if machine == nil {
		log.Info("Machine Controller has not yet set OwnerRef")
		return ctrl.Result{}, nil
	}

	// Fetch the Cluster.
	cluster, err := util.GetClusterFromMetadata(ctx, r.Client, machine.ObjectMeta)
	if err != nil {
		log.Info("Machine is missing cluster label or cluster does not exist")
		return ctrl.Result{}, nil
	}

	if annotations.IsPaused(cluster, maasMachine) {
		log.Info("MaasMachine or linked Cluster is marked as paused. Won't reconcile")
		return ctrl.Result{}, nil
	}

	log = log.WithValues("cluster", cluster.Name)

	// Get Infra cluster
	maasCluster := &infrav1beta1.MaasCluster{}
	infraClusterName := client.ObjectKey{
		Namespace: maasMachine.Namespace,
		Name:      cluster.Spec.InfrastructureRef.Name,
	}

	if err := r.Client.Get(ctx, infraClusterName, maasCluster); err != nil {
		log.Info("MaasCluster is not available yet")
		return ctrl.Result{}, nil
	}

	// Create the cluster scope
	clusterScope, err := scope.NewClusterScope(scope.ClusterScopeParams{
		Client:         r.Client,
		Logger:         log,
		Cluster:        cluster,
		MaasCluster:    maasCluster,
		Tracker:        r.Tracker,
		ControllerName: "maasmachine",
	})
	if err != nil {
		return ctrl.Result{}, err
	}

	// Create the machine scope
	machineScope, err := scope.NewMachineScope(scope.MachineScopeParams{
		Logger:       log,
		Client:       r.Client,
		Tracker:      r.Tracker,
		Cluster:      cluster,
		ClusterScope: clusterScope,
		Machine:      machine,
		MaasMachine:  maasMachine,
	})
	if err != nil {
		log.Error(err, "failed to create scope")
		return ctrl.Result{}, err
	}

	// Always close the scope when exiting this function so we can persist any MaasMachine changes.
	defer func() {
		if err := machineScope.Close(); err != nil && rerr == nil {
			rerr = err
		}
	}()

	// Handle deleted machines
	if !maasMachine.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, machineScope, clusterScope)
	}

	// Handle non-deleted machines
	return r.reconcileNormal(ctx, machineScope, clusterScope)
}

func (r *MaasMachineReconciler) reconcileDelete(_ context.Context, machineScope *scope.MachineScope, clusterScope *scope.ClusterScope) (ctrl.Result, error) {
	machineScope.Info("Reconciling MaasMachine delete")

	maasMachine := machineScope.MaasMachine

	// Check if the host evacuation finalizer is present - if so, requeue for HMC controller
	if controllerutil.ContainsFinalizer(maasMachine, HostEvacuationFinalizer) {
		// Evacuation requires the MAAS systemID; if it's missing, there's nothing to evacuate.
		hasSystemID := maasMachine.Spec.SystemID != nil && *maasMachine.Spec.SystemID != ""
		if !hasSystemID {
			machineScope.Info("No systemID/providerID; removing evacuation finalizer to unblock deletion")
			controllerutil.RemoveFinalizer(maasMachine, HostEvacuationFinalizer)
			return ctrl.Result{}, nil
		}

		// Log using Spec.SystemID directly to avoid providerID parse errors
		machineScope.Info("Host evacuation finalizer present, requeuing for HMC controller to handle evacuation",
			"systemID", *maasMachine.Spec.SystemID)
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	machineSvc := maasmachine.NewService(machineScope)

	// Find existing instance
	m, err := r.findMachine(machineScope, machineSvc)
	if err != nil {
		machineScope.Error(err, "unable to find machine")
		return ctrl.Result{}, err
	}

	if m == nil {
		// Gate finalizer removal to avoid races during early delete phases.
		if gate, _ := r.shouldGateFinalizerRemoval(maasMachine); gate {
			deletionAge := time.Since(maasMachine.DeletionTimestamp.Time)
			machineScope.Info("Not removing finalizer yet; waiting for deletion age threshold", "age", deletionAge.String())
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		machineScope.V(2).Info("Unable to locate MaaS instance by ID or tags", "system-id", machineScope.GetInstanceID())
		r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, "NoMachineFound", "Unable to find matching MaaS machine")
		controllerutil.RemoveFinalizer(maasMachine, infrav1beta1.MachineFinalizer)
		return ctrl.Result{}, nil
	}

	if err := r.reconcileDNSAttachment(machineScope, clusterScope, m); err != nil {
		if errors.Is(err, ErrRequeueDNS) {
			return ctrl.Result{}, nil
			//return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}

		machineScope.Error(err, "failed to reconcile LB attachment")
		return ctrl.Result{}, err
	}

	// If LXD host feature is enabled and this is a control-plane node, proactively
	// attempt to unregister the VM host before releasing the machine. This avoids
	// MAAS 400 errors requiring VM host removal.
	// unregister the VM host before releasing the machine so upgrades/deletes pass cleanly.
	if clusterScope.IsLXDHostEnabled() && machineScope.IsControlPlane() {
		r.bestEffortUnregisterLXDHost(clusterScope, machineScope, m)
	}

	if err := r.tryReleaseWithVMHostHandling(context.Background(), machineScope, clusterScope, machineSvc, m); err != nil {
		return ctrl.Result{}, err
	}

	// If this is an LXD VM, delete it after successful release
	r.maybeDeleteDynamicLXDVM(clusterScope, machineScope, m.ID)

	// Finalize deletion: mark conditions, event, and remove finalizer
	r.finalizeMachineDeletion(machineScope, maasMachine, m.ID)

	//// v1alpah3 MAASMachine finalizer
	//// Machine is deleted so remove the finalizer.
	//controllerutil.RemoveFinalizer(maasMachine, infrav1alpha3.MachineFinalizer)

	return reconcile.Result{}, nil
}

// shouldGateFinalizerRemoval returns true if finalizer removal should be delayed to avoid races during early delete
func (r *MaasMachineReconciler) shouldGateFinalizerRemoval(maasMachine *infrav1beta1.MaasMachine) (bool, time.Duration) {
	if maasMachine == nil || maasMachine.DeletionTimestamp.IsZero() {
		return false, 0
	}
	deletionAge := time.Since(maasMachine.DeletionTimestamp.Time)
	if deletionAge < 2*time.Minute {
		return true, 30 * time.Second
	}
	return false, 0
}

// bestEffortUnregisterLXDHost unregisters the LXD VM host if possible, logging any errors
func (r *MaasMachineReconciler) bestEffortUnregisterLXDHost(clusterScope *scope.ClusterScope, machineScope *scope.MachineScope, m *infrav1beta1.Machine) {
	api := clusterScope.GetMaasClientIdentity()
	hostName := canonicalLXDHostName(m.Hostname)
	if hostName == "lxd-host-" {
		return
	}
	if uerr := lxd.UnregisterLXDHostByNameWithMaasClient(api.Token, api.URL, hostName); uerr != nil {
		machineScope.Error(uerr, "best-effort unregister of LXD VM host before release failed", "hostName", hostName)
		return
	}
	machineScope.Info("Best-effort unregistered LXD VM host before release", "hostName", hostName)
}

// canonicalLXDHostName returns lxd-host-<lowercase hostname> or an empty suffix if hostname is empty
func canonicalLXDHostName(hostname string) string {
	name := strings.ToLower(strings.TrimSpace(hostname))
	return fmt.Sprintf("lxd-host-%s", name)
}

// tryReleaseWithVMHostHandling releases the machine, handling VM host dependencies when required
func (r *MaasMachineReconciler) tryReleaseWithVMHostHandling(ctx context.Context, machineScope *scope.MachineScope, clusterScope *scope.ClusterScope, machineSvc *maasmachine.Service, m *infrav1beta1.Machine) error {
	if err := machineSvc.ReleaseMachine(m.ID); err != nil {
		// If MAAS requires VM host removal first, attempt best-effort unregister and retry once
		if isVMHostRemovalRequiredError(err) {
			api := clusterScope.GetMaasClientIdentity()

			// For control-plane BM that backs an LXD VM host, force-delete guest VMs to unblock release
			if clusterScope.IsLXDHostEnabled() && machineScope.IsControlPlane() {
				r.forceDeleteGuestVMsIfControlPlane(ctx, clusterScope, machineScope, m.ID)
			}

			// Unregister by canonical name lxd-host-<hostname>
			hostName := canonicalLXDHostName(m.Hostname)
			if hostName == "lxd-host-" {
				return err
			}
			if uerr := lxd.UnregisterLXDHostByNameWithMaasClient(api.Token, api.URL, hostName); uerr != nil {
				machineScope.Error(uerr, "failed to unregister LXD VM host prior to release")
				return err
			}
			machineScope.Info("Unregistered LXD VM host prior to release", "hostName", hostName)
			// retry release
			if rerr := machineSvc.ReleaseMachine(m.ID); rerr != nil {
				machineScope.Error(rerr, "failed to release machine after unregistering VM host")
				return rerr
			}
			return nil
		}
		machineScope.Error(err, "failed to release machine")
		return err
	}
	return nil
}

// forceDeleteGuestVMsIfControlPlane removes guest VMs from a VM host backed by this control-plane machine
func (r *MaasMachineReconciler) forceDeleteGuestVMsIfControlPlane(ctx context.Context, clusterScope *scope.ClusterScope, machineScope *scope.MachineScope, hostSystemID string) {
	api := clusterScope.GetMaasClientIdentity()
	client := maasclient.NewAuthenticatedClientSet(api.URL, api.Token)
	if hosts, herr := client.VMHosts().List(ctx, nil); herr == nil {
		for _, h := range hosts {
			if h.HostSystemID() == hostSystemID {
				if guests, gerr := h.Machines().List(ctx); gerr == nil {
					for _, g := range guests {
						gid := g.SystemID()
						if gid == "" {
							continue
						}
						// Fetch details to confirm and delete
						if gm, ge := client.Machines().Machine(gid).Get(ctx); ge == nil {
							if derr := client.Machines().Machine(gm.SystemID()).Delete(ctx); derr != nil {
								machineScope.Error(derr, "failed to delete guest VM during host release cleanup", "guestSystemID", gm.SystemID())
							}
						}
					}
				}
				break
			}
		}
	}
}

// maybeDeleteDynamicLXDVM deletes the LXD VM if the MaasMachine was dynamically created
func (r *MaasMachineReconciler) maybeDeleteDynamicLXDVM(clusterScope *scope.ClusterScope, machineScope *scope.MachineScope, systemID string) {
	if !machineScope.GetDynamicLXD() {
		return
	}
	machineScope.Info("Deleting LXD VM after release", "system-id", systemID)
	api := clusterScope.GetMaasClientIdentity()
	if uerr := lxd.DeleteLXDVMWithMaasClient(api.Token, api.URL, systemID); uerr != nil {
		machineScope.Error(uerr, "failed to delete LXD VM after release", "system-id", systemID)
		return
	}
	machineScope.Info("Successfully deleted LXD VM after release", "system-id", systemID)
}

// finalizeMachineDeletion marks conditions, records event, and removes the finalizer
func (r *MaasMachineReconciler) finalizeMachineDeletion(machineScope *scope.MachineScope, maasMachine *infrav1beta1.MaasMachine, systemID string) {
	conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.DeletedReason})
	r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeNormal, "SuccessfulRelease", "Released instance %q", systemID)
	controllerutil.RemoveFinalizer(maasMachine, infrav1beta1.MachineFinalizer)
}

// findInstance queries the EC2 apis and retrieves the instance if it exists, returns nil otherwise.
func (r *MaasMachineReconciler) findMachine(machineScope *scope.MachineScope, machineSvc *maasmachine.Service) (*infrav1beta1.Machine, error) {

	id := machineScope.GetInstanceID()
	if id == nil || *id == "" {
		return nil, nil
	}

	m, err := machineSvc.GetMachine(*id)
	if err != nil {
		r.Log.Error(err, "Unable to find machine")
		return nil, errors.Wrapf(err, "Unable to find machine")
	}

	return m, nil
}

func (r *MaasMachineReconciler) reconcileNormal(ctx context.Context, machineScope *scope.MachineScope, clusterScope *scope.ClusterScope) (ctrl.Result, error) {
	machineScope.Info("Reconciling MaasMachine")

	maasMachine := machineScope.MaasMachine

	// Add finalizer first if not exist to avoid the race condition between init and delete
	if !controllerutil.ContainsFinalizer(maasMachine, infrav1beta1.MachineFinalizer) {
		controllerutil.AddFinalizer(maasMachine, infrav1beta1.MachineFinalizer)
		return ctrl.Result{}, nil
	}

	// For host machines in HCP clusters (where LXD is enabled), proactively add the evacuation finalizer
	// This ensures VMs are evacuated before the host is deleted
	// This must be done BEFORE the machine starts being deleted, otherwise Kubernetes
	// will reject the finalizer addition with "no new finalizers can be added if the object is being deleted"
	isHostMachine := maasMachine.Spec.Parent == nil || *maasMachine.Spec.Parent == ""
	isHCPCluster := clusterScope.IsLXDHostEnabled()

	if isHostMachine && isHCPCluster && !controllerutil.ContainsFinalizer(maasMachine, HostEvacuationFinalizer) {
		machineScope.Info("Adding evacuation finalizer to host machine in HCP cluster")
		controllerutil.AddFinalizer(maasMachine, HostEvacuationFinalizer)
		return ctrl.Result{}, nil
	}

	if !ptr.Deref(machineScope.Cluster.Status.Initialization.InfrastructureProvisioned, false) {
		machineScope.Info("Cluster infrastructure is not ready yet")
		conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.WaitingForClusterInfrastructureReason})
		return ctrl.Result{}, nil
	}

	// Make sure bootstrap data is available and populated.
	if machineScope.Machine.Spec.Bootstrap.DataSecretName == nil {
		machineScope.Info("Bootstrap data secret reference is not yet available")
		conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.WaitingForBootstrapDataReason})
		return ctrl.Result{}, nil
	}

	machineSvc := maasmachine.NewService(machineScope)

	// Find existing instance
	m, err := r.findMachine(machineScope, machineSvc)
	if err != nil {
		machineScope.Error(err, "unable to find m")
		conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionUnknown, Reason: infrav1beta1.MachineNotFoundReason, Message: err.Error()})
		return ctrl.Result{}, err
	}

	// Create new m
	// TODO(saamalik) confirm that we'll never "recreate" a m; e.g: findMachine should always return err
	// if there used to be a m
	if m == nil || !(m.State == infrav1beta1.MachineStateDeployed || m.State == infrav1beta1.MachineStateDeploying) {
		// Avoid a flickering condition between Started and Failed if there's a persistent failure with createInstance
		if !keepsDeployReason(conditions.GetReason(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition)) {
			conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.MachineDeployStartedReason})
			if patchErr := machineScope.PatchObject(); patchErr != nil {
				machineScope.Error(patchErr, "failed to patch conditions")
				return ctrl.Result{}, patchErr
			}
		}
		m, err = r.deployMachine(machineScope, machineSvc)
		if err != nil {
			if errors.Is(err, maasmachine.ErrBrokenMachine) {
				machineScope.Info("Broken machine; backing off and retrying")
				conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.MachineDeployingReason, Message: "retrying after broken machine"})
				return ctrl.Result{RequeueAfter: 2 * time.Minute}, nil
			}
			if errors.Is(err, maasmachine.ErrVMComposing) {
				// VM just composed and is commissioning; requeue shortly
				return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
			}
			if isWaitingForVirshHost(err) {
				machineScope.Info("No eligible virsh VM host yet; requeueing", "reason", err.Error())
				return ctrl.Result{RequeueAfter: time.Minute}, nil
			}
			machineScope.Error(err, "unable to create m")
			var orphan *virsh.OrphanDomainError
			if errors.As(err, &orphan) {
				r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "VirshOrphanDomain", "%s", orphan.Error())
			}
			if res, ok := virshDeployRetry(machineScope.MaasMachine, err); ok {
				return res, nil
			}
			conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.MachineDeployFailedReason, Message: err.Error()})
			return ctrl.Result{}, err
		}

		// HMC will not know when machine is Deployed.
		// So MAAS Machine controller only will remove the stale tags.
		// Clean up stale maintenance tags after successful deployment
		// This ensures new machines start with a clean tag state
		if err := r.cleanupStaleTagsAfterDeployment(machineScope, clusterScope, m.ID); err != nil {
			machineScope.Error(err, "failed to cleanup stale tags after deployment", "systemID", m.ID)
			// Don't fail the deployment for tag cleanup errors
		}
	}

	// Make sure Spec.ProviderID and Spec.InstanceID are always set.
	machineScope.SetProviderID(m.ID, m.AvailabilityZone)
	machineScope.SetFailureDomain(m.AvailabilityZone)
	machineScope.SetSystemID(m.ID)
	machineScope.SetMachineHostname(m.Hostname)

	existingMachineState := machineScope.GetMachineState()
	machineScope.Logger = machineScope.Logger.WithValues("state", m.State, "m-id", *machineScope.GetInstanceID())
	machineScope.SetMachineState(m.State)
	machineScope.SetPowered(m.Powered)

	// Proceed to reconcile the MaasMachine state.
	if existingMachineState == nil || *existingMachineState != m.State {
		machineScope.Info("MaaS m state changed", "old-state", existingMachineState)
	}

	switch s := m.State; {
	case s == infrav1beta1.MachineStateReady, s == infrav1beta1.MachineStateAllocated:
		machineScope.SetNotReady()
		conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.MachineDeployingReason})
		// Note: Network interface verification happens before deployment is triggered (see above).
		// This is a safety check in case the machine reached Ready/Allocated through a different path.

	case s == infrav1beta1.MachineStateDiskErasing, s == infrav1beta1.MachineStateReleasing, s == infrav1beta1.MachineStateNew:
		machineScope.SetNotReady()
		machineScope.Info("Unexpected Maas m termination")
		r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "MachineUnexpectedTermination", "Unexpected Maas m termination")
		conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.MachineTerminatedReason})
		machineScope.SetFailureReason(capierrors.UpdateMachineError)
		machineScope.SetFailureMessage(errors.Errorf("Maas machine state %q is unexpected", m.State))
	case machineScope.MachineIsInKnownState() && isConfirmedPoweredOff(m.PowerState):
		if *machineScope.GetMachineState() == infrav1beta1.MachineStateDeployed {
			machineScope.Info("Deployed machine is powered off trying power on")
			if err := machineSvc.PowerOnMachine(); err != nil {
				return ctrl.Result{}, errors.Wrap(err, "unable to power on deployed machine")
			}

			return ctrl.Result{RequeueAfter: 1 * time.Minute}, nil
		}

		machineScope.SetNotReady()
		machineScope.Info("Machine is powered off!")
		conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.MachinePoweredOffReason})
	case s == infrav1beta1.MachineStateDeploying:
		machineScope.SetNotReady()
		conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.MachineDeployingReason})
	case s == infrav1beta1.MachineStateDeployed:
		if !m.Powered {
			// PCP-7384: power state is not a confirmed "off" (error/unknown/"") — the BMC query
			// failed, so the node is very likely still running. Power-on is intentionally skipped;
			// log it so the decision is visible instead of silently marking Ready.
			machineScope.V(1).Info("power state not confirmed off; skipping power-on", "powerState", m.PowerState)
		}
		machineScope.SetReady()
		conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionTrue, Reason: infrav1beta1.MachineDeployedReason})
	default:
		machineScope.SetNotReady()
		machineScope.Info("MaaS m state is undefined", "state", m.State)
		r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "MachineUnhandledState", "MaaS m state is undefined")
		machineScope.SetFailureReason(capierrors.UpdateMachineError)
		machineScope.SetFailureMessage(errors.Errorf("MaaS m state %q is undefined", m.State))
		conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionUnknown, Reason: infrav1beta1.MachineStateUndefinedReason})
	}

	// tasks that can take place during all known instance states
	if machineScope.MachineIsInKnownState() {
		// TODO(saamalik) tags / labels

		// Set the address if good
		machineScope.SetAddresses(m.Addresses)

		if err := r.reconcileDNSAttachment(machineScope, clusterScope, m); err != nil {
			if errors.Is(err, ErrRequeueDNS) {
				return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
			}
			machineScope.Error(err, "failed to reconcile DNS attachment")
			return ctrl.Result{}, err
		}
	}

	// tasks that can only take place during operational instance states
	// Tried to not requeue here, but during error conditions (e.g: machine fails to boot)
	// there is no easy way to check other than a requeue
	if o, _ := clusterScope.IsAPIServerOnline(); !o {
		machineScope.Info("API Server is not online; requeue")
		return ctrl.Result{RequeueAfter: 5 * time.Minute}, nil
	} else if !machineScope.MachineIsOperational() {
		machineScope.Info("Machine is not operational; requeue")
		return ctrl.Result{RequeueAfter: 5 * time.Minute}, nil
	} else {
		if err := machineScope.SetNodeProviderID(); err != nil {
			machineScope.Error(err, "Unable to set Node hostname")
			r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "NodeProviderUpdateFailed", "Unable to set the node provider update")
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
	}

	return ctrl.Result{}, nil
}

// isConfirmedPoweredOff reports whether a raw MAAS power_state reading is a positively-confirmed
// off, and therefore safe to act on by issuing a power-on.
//
// MAAS reports "error" (or an empty/unrecognised value) when the BMC query itself failed, which
// says nothing about the chassis - the host is very often still running, with only its management
// path unreachable. MAAS's IPMI driver executes op-power_on as `ipmipower --cycle --on-if-off`
// (Canonical Launchpad #1730089, Won't-Fix), so acting on an unconfirmed reading hard power-cycles
// a healthy node.
//
// Restricting to a confirmed off loses no recovery: MAAS must be able to reach the BMC in order to
// execute a power-on at all, and whenever it can reach the BMC it reports "on" or "off" - never
// "error". A genuinely down node therefore reports a confirmed off as soon as its BMC is reachable,
// and is recovered on that reconcile.
// isWaitingForVirshHost reports a deploy that is waiting for virsh host capacity rather than
// failing. The MachineDeployed condition already carries the reason.
func isWaitingForVirshHost(err error) bool {
	var noHost *virsh.NoEligibleHostError
	return errors.As(err, &noHost)
}

// keepsDeployReason reports a MachineDeployed reason that must not be reset to Started before
// each deploy attempt: resetting it makes every reconcile write the condition twice.
func keepsDeployReason(reason string) bool {
	return reason == infrav1beta1.MachineDeployFailedReason || reason == infrav1beta1.VirshVMNotProgressingReason
}

// virshDeployRetry sets the MachineDeployed condition and requeue for virsh deploy errors that
// must not be retried on the default backoff. ok is false for any other error.
func virshDeployRetry(mm *infrav1beta1.MaasMachine, err error) (res ctrl.Result, ok bool) {
	switch {
	case isVirshVMNotProgressing(err):
		// Terminal for this VM; a MachineHealthCheck replaces the Machine. Still re-check
		// occasionally in case someone commissions it by hand.
		conditions.Set(mm, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.VirshVMNotProgressingReason, Message: err.Error()})
		return ctrl.Result{RequeueAfter: 5 * time.Minute}, true
	case isVirshComposeError(err):
		conditions.Set(mm, metav1.Condition{Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.MachineDeployFailedReason, Message: err.Error()})
		return ctrl.Result{RequeueAfter: time.Minute}, true
	}
	return ctrl.Result{}, false
}

// isVirshComposeError reports a failed virsh compose that is retried on a fixed interval.
func isVirshComposeError(err error) bool {
	var failed *maasmachine.ComposeError
	return errors.As(err, &failed)
}

// isVirshVMNotProgressing reports a composed virsh VM that MAAS will not commission.
func isVirshVMNotProgressing(err error) bool {
	var stuck *maasmachine.VMNotProgressingError
	var orphan *virsh.OrphanDomainError
	return errors.As(err, &stuck) || errors.As(err, &orphan)
}

func isConfirmedPoweredOff(powerState string) bool {
	return powerState == infrav1beta1.MachinePowerStateOff
}

func (r *MaasMachineReconciler) deployMachine(machineScope *scope.MachineScope, machineSvc *maasmachine.Service) (*infrav1beta1.Machine, error) {
	machineScope.Info("Deploying on MaaS machine")

	userDataB64, userDataErr := r.resolveUserData(machineScope)
	if userDataErr != nil {
		return nil, errors.Wrapf(userDataErr, "failed to resolve userdata")
	}

	m, err := machineSvc.DeployMachine(userDataB64)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to deploy MaasMachine instance")
	}

	return m, nil
}

func (r *MaasMachineReconciler) resolveUserData(machineScope *scope.MachineScope) (string, error) {
	userData, err := machineScope.GetRawBootstrapData()
	if err != nil {
		r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "FailedGetBootstrapData", err.Error())
		return "", err
	}

	// Base64 encode the userdata
	return base64.StdEncoding.EncodeToString(userData), nil
}

func (r *MaasMachineReconciler) reconcileDNSAttachment(machineScope *scope.MachineScope, clusterScope *scope.ClusterScope, m *infrav1beta1.Machine) error {
	if !machineScope.IsControlPlane() {
		return nil
	}

	if clusterScope.IsCustomEndpoint() {
		return nil
	}

	dnssvc := maasdns.NewService(clusterScope)

	// In order to prevent sending request to a "not-ready" control plane machines, it is required to remove the machine
	// from the DNS as soon as the machine gets deleted or when the machine is in a not running state.
	if !machineScope.MaasMachine.DeletionTimestamp.IsZero() || !machineScope.MachineIsRunning() {
		registered, err := dnssvc.MachineIsRegisteredWithAPIServerDNS(m)
		if err != nil {
			//r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "FailedDetachControlPlaneDNS",
			//	"Failed to deregister control plane instance %q from DNS: failed to determine registration status: %v", m.ID, err)
			return errors.Wrapf(err, "machine %q - error determining registration status", m.ID)
		}

		machineScope.MaasMachine.Status.DNSAttached = registered

		if registered {
			// Wait for Cluster to delete this guy
			conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.DNSAttachedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.DNSDetachPending})
			machineScope.Info("machine waiting for cluster to de-register DNS")
			return ErrRequeueDNS
		}

		// Already deregistered - nothing more to do
		return nil
	}

	registered, err := dnssvc.MachineIsRegisteredWithAPIServerDNS(m)
	if err != nil {
		//r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "FailedAttachControlPlaneELB",
		//	"Failed to register control plane instance %q with load balancer: failed to determine registration status: %v", i.ID, err)
		return errors.Wrapf(err, "normal machine %q - error determining registration status", m.ID)
	}

	machineScope.MaasMachine.Status.DNSAttached = registered

	if !registered {
		conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.DNSAttachedCondition, Status: metav1.ConditionFalse, Reason: infrav1beta1.DNSAttachPending})
		// Wait for Cluster to add me
		machineScope.Info("machine waiting for cluster to register DNS")
		return ErrRequeueDNS
	}

	conditions.Set(machineScope.MaasMachine, metav1.Condition{Type: infrav1beta1.DNSAttachedCondition, Status: metav1.ConditionTrue, Reason: infrav1beta1.DNSAttachedReason})

	// Already registered - nothing more to do
	return nil
}

// SetupWithManager will add watches for this controller
func (r *MaasMachineReconciler) SetupWithManager(_ context.Context, mgr ctrl.Manager, options controller.Options) error {
	clusterToMaasMachines, err := util.ClusterToTypedObjectsMapper(mgr.GetClient(), &infrav1beta1.MaasMachineList{}, mgr.GetScheme())
	if err != nil {
		return err
	}

	err = ctrl.NewControllerManagedBy(mgr).
		For(&infrav1beta1.MaasMachine{}).
		WithOptions(options).
		Watches(
			&clusterv1.Machine{},
			handler.EnqueueRequestsFromMapFunc(util.MachineToInfrastructureMapFunc(infrav1beta1.GroupVersion.WithKind("MaasMachine"))),
		).
		Watches(
			&infrav1beta1.MaasCluster{},
			handler.EnqueueRequestsFromMapFunc(r.MaasClusterToMaasMachines),
		).
		Watches(
			&clusterv1.Cluster{},
			handler.EnqueueRequestsFromMapFunc(clusterToMaasMachines),
		).
		WithEventFilter(predicates.ResourceNotPaused(mgr.GetScheme(), r.Log)).
		Complete(r)
	if err != nil {
		return errors.Wrap(err, "failed setting up with a controller manager")
	}

	r.Recorder = mgr.GetEventRecorderFor("maasmachine-controller")
	return err
}

// MaasClusterToMaasMachines is a handler.ToRequestsFunc to be used to enqeue
// requests for reconciliation of MaasMachines.
func (r *MaasMachineReconciler) MaasClusterToMaasMachines(_ context.Context, o client.Object) []ctrl.Request {
	var result []ctrl.Request
	c, ok := o.(*infrav1beta1.MaasCluster)
	if !ok {
		panic(fmt.Sprintf("Expected a MaasCluster but got a %T", o))
	}

	cluster, err := util.GetOwnerCluster(context.TODO(), r.Client, c.ObjectMeta)
	switch {
	case apierrors.IsNotFound(err) || cluster == nil:
		return result
	case err != nil:
		return result
	}

	labels := map[string]string{clusterv1.ClusterNameLabel: cluster.Name}
	machineList := &clusterv1.MachineList{}
	if err := r.Client.List(context.TODO(), machineList, client.InNamespace(c.Namespace), client.MatchingLabels(labels)); err != nil {
		return nil
	}
	for _, m := range machineList.Items {
		if m.Spec.InfrastructureRef.Name == "" {
			continue
		}
		name := client.ObjectKey{Namespace: m.Namespace, Name: m.Spec.InfrastructureRef.Name}
		result = append(result, ctrl.Request{NamespacedName: name})
	}

	return result
}

// isVMHostRemovalRequiredError returns true if the MAAS error indicates the
// machine cannot be released until VM hosts are removed. Uses specific patterns
// and requires HTTP 400 in the message to reduce false positives.
func isVMHostRemovalRequiredError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if !strings.Contains(msg, "status: 400") {
		return false
	}
	if strings.Contains(msg, "must be removed first") || strings.Contains(msg, "VM hosts") {
		return true
	}
	return false
}

// getNodeIP selects the best node IP from the machine addresses, preferring
// ExternalIP and falling back to InternalIP.
func getNodeIP(addresses []clusterv1.MachineAddress) string {
	var internal string
	for _, addr := range addresses {
		if addr.Type == clusterv1.MachineExternalIP && addr.Address != "" {
			return addr.Address
		}
		if addr.Type == clusterv1.MachineInternalIP && internal == "" {
			internal = addr.Address
		}
	}
	return internal
}

// cleanupStaleTagsAfterDeployment cleans up stale maintenance tags after successful machine deployment
func (r *MaasMachineReconciler) cleanupStaleTagsAfterDeployment(machineScope *scope.MachineScope, clusterScope *scope.ClusterScope, systemID string) error {
	// Only cleanup tags for bare metal machines (not VMs)
	// Check if this is a VM by looking at the Parent field in MaasMachine spec
	if machineScope.MaasMachine.Spec.Parent != nil && *machineScope.MaasMachine.Spec.Parent != "" {
		return nil // This is a VM, skip tag cleanup
	}

	// Create MAAS client and services
	maasClient, err := maintenance.NewMAASClient(r.Client, machineScope.MaasMachine.Namespace)
	if err != nil {
		machineScope.Error(err, "failed to create MAAS client for tag cleanup", "systemID", systemID)
		return err
	}
	tagService := maintenance.NewTagService(maasClient)
	inventoryService := maintenance.NewInventoryService(maasClient)

	// Get current machine details to check existing tags and power type
	machine, err := inventoryService.GetHost(systemID)
	if err != nil {
		machineScope.Error(err, "failed to get machine details for tag cleanup", "systemID", systemID)
		return err
	}

	// Double-check: Skip if this is a VM based on PowerType (lxd VMs)
	if machine.PowerType == "lxd" {
		machineScope.Info("Skipping tag cleanup for LXD VM", "systemID", systemID, "powerType", machine.PowerType)
		return nil
	}

	// Define static maintenance tags to clean up
	maintenanceTags := []string{
		maintenance.TagHostMaintenance,
		maintenance.TagHostNoSchedule,
		maintenance.TagVMControlPlane, // VM control plane tag
	}

	// Remove any existing static maintenance tags
	for _, tag := range maintenanceTags {
		if err := tagService.RemoveTagFromHost(systemID, tag); err != nil {
			machineScope.Error(err, "failed to remove stale maintenance tag", "tag", tag, "systemID", systemID)
			// Continue with other tags even if one fails
		} else {
			machineScope.Info("Cleaned up stale maintenance tag", "tag", tag, "systemID", systemID)
		}
	}

	// Remove any dynamic tags with prefixes (operation ID tags, VM cluster tags, VM ready tags)
	for _, tag := range machine.Tags {
		if strings.HasPrefix(tag, maintenance.TagHostOpPrefix) {
			// Remove operation ID tags (maas-lxd-hcp-op-*)
			if err := tagService.RemoveTagFromHost(systemID, tag); err != nil {
				machineScope.Error(err, "failed to remove operation ID tag", "tag", tag, "systemID", systemID)
				// Continue with other tags even if one fails
			} else {
				machineScope.Info("Cleaned up operation ID tag", "tag", tag, "systemID", systemID)
			}
		} else if strings.HasPrefix(tag, maintenance.TagVMClusterPrefix) {
			// Remove VM cluster tags (maas-lxd-wlc-*)
			if err := tagService.RemoveTagFromHost(systemID, tag); err != nil {
				machineScope.Error(err, "failed to remove VM cluster tag", "tag", tag, "systemID", systemID)
				// Continue with other tags even if one fails
			} else {
				machineScope.Info("Cleaned up VM cluster tag", "tag", tag, "systemID", systemID)
			}
		} else if strings.HasPrefix(tag, maintenance.TagVMReadyOpPrefix) {
			// Remove VM ready operation tags (maas-lxd-ready-op-*)
			if err := tagService.RemoveTagFromHost(systemID, tag); err != nil {
				machineScope.Error(err, "failed to remove VM ready operation tag", "tag", tag, "systemID", systemID)
				// Continue with other tags even if one fails
			} else {
				machineScope.Info("Cleaned up VM ready operation tag", "tag", tag, "systemID", systemID)
			}
		}
	}

	return nil
}
