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

	"k8s.io/apimachinery/pkg/runtime"

	"github.com/go-logr/logr"
	"github.com/pkg/errors"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/controllers/clustercache"
	capierrors "sigs.k8s.io/cluster-api/errors"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/annotations"
	conditions "sigs.k8s.io/cluster-api/util/conditions/deprecated/v1beta1"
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
)

var ErrRequeueDNS = errors.New("need to requeue DNS")

// NoScheduleCleanupPendingAnnotation makes noschedule cleanup a resumable
// phase after a successful release.
const NoScheduleCleanupPendingAnnotation = "maas.lxd.io/noschedule-cleanup-pending"

// setAnnotation sets key to value on the MaasMachine, or removes it when value is
// empty, patching only the metadata it changed.
func (r *MaasMachineReconciler) setAnnotation(ctx context.Context, mm *infrav1beta1.MaasMachine, key, value string) error {
	if mm.Annotations == nil && value == "" {
		return nil
	}
	patch := client.MergeFrom(mm.DeepCopy())
	if value == "" {
		delete(mm.Annotations, key)
	} else {
		if mm.Annotations == nil {
			mm.Annotations = map[string]string{}
		}
		mm.Annotations[key] = value
	}
	return r.Patch(ctx, mm, patch)
}

// TagCleanupPendingAnnotation records that a freshly deployed host still owes the
// one-time cleanup of tags left by a previous occupant. Scoping the cleanup to the
// deployment transition keeps it from stripping tags an operator set later, while
// the annotation makes the obligation survive a restart until it succeeds.
const TagCleanupPendingAnnotation = "maas.lxd.io/tag-cleanup-pending"

// MaasMachineReconciler reconciles a MaasMachine object
type MaasMachineReconciler struct {
	client.Client
	// APIReader reads without the informer cache. Placement memory uses it so a
	// retry right after a compose failure sees the avoidance just written. Nil
	// falls back to Client.
	APIReader client.Reader
	Log       logr.Logger
	Scheme    *runtime.Scheme
	Recorder  record.EventRecorder
	Tracker   clustercache.ClusterCache

	// evacuationState deduplicates the "waiting for HMC" log: one line per
	// distinct HostEvacuationReady state, not one every 10s.
	evacuationState evacuationStateTracker

	// Release policy. Zero values fall back to maint.DefaultReleaseConfig.
	ReleaseAPITimeout              time.Duration
	ReleaseRetryBudget             time.Duration
	OrphanOnOutOfServiceHost       bool
	OutOfServiceParentReleaseGrace time.Duration

	// MarkOutOfServiceHostBroken marks an out-of-service host Broken in MAAS when its
	// evacuation completes. MAAS then releases and powers it off.
	MarkOutOfServiceHostBroken bool
	// brokenMarker is the test seam for marking a host Broken; nil uses MAAS.
	brokenMarker func(*scope.MachineScope) hostBrokenMarker

	// Test seams for the out-of-band guest path; nil uses the MAAS client.
	listGuestVMsFunc   func(context.Context, *scope.ClusterScope, string, time.Duration) ([]guestVM, error)
	deleteGuestVMsFunc func(context.Context, *scope.ClusterScope, []guestVM, time.Duration) error

	// Test seam for the delete-path MAAS lookup; nil uses the MAAS client.
	machineLookup func(context.Context, *scope.MachineScope) (*infrav1beta1.Machine, error)
}

//+kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=maasmachines,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=maasmachines/status,verbs=get;update;patch
//+kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch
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
			r.evacuationState.forget(req.Namespace + "/" + req.Name)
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

func (r *MaasMachineReconciler) reconcileDelete(ctx context.Context, machineScope *scope.MachineScope, clusterScope *scope.ClusterScope) (ctrl.Result, error) {
	machineScope.Info("Reconciling MaasMachine delete")

	maasMachine := machineScope.MaasMachine

	// Once this controller has released its own finalizer it must stop acting on
	// the machine, even when another finalizer keeps the object around. A later
	// reconcile would otherwise release the VM and delete the MAAS record that
	// orphaning (OrphanedOnOutOfServiceParent) promises to preserve.
	if !controllerutil.ContainsFinalizer(maasMachine, infrav1beta1.MachineFinalizer) {
		return ctrl.Result{}, nil
	}

	// Nothing left to report once the finalizer is gone; drop the log state so
	// a deleted host does not stay in the tracker for the process lifetime.
	if !controllerutil.ContainsFinalizer(maasMachine, HostEvacuationFinalizer) {
		r.evacuationState.forget(evacuationStateKey(maasMachine))
	}

	// Check if the host evacuation finalizer is present - if so, requeue for HMC controller
	if controllerutil.ContainsFinalizer(maasMachine, HostEvacuationFinalizer) {
		// Evacuation requires the MAAS systemID; if it's missing, there's nothing to evacuate.
		hasSystemID := maasMachine.Spec.SystemID != nil && *maasMachine.Spec.SystemID != ""
		if !hasSystemID {
			machineScope.Info("No systemID/providerID; removing evacuation finalizer to unblock deletion")
			controllerutil.RemoveFinalizer(maasMachine, HostEvacuationFinalizer)
			r.evacuationState.forget(evacuationStateKey(maasMachine))
			return ctrl.Result{}, nil
		}

		// One line per distinct evacuation state, not one every 10s. HMC writes
		// HostEvacuationReady; when it is absent, HMC has not reported yet.
		reason := conditions.GetReason(maasMachine, infrav1beta1.HostEvacuationReadyCondition)
		if reason == "" {
			reason = "WaitingForHMC"
		}
		detail := conditions.GetMessage(maasMachine, infrav1beta1.HostEvacuationReadyCondition)
		key := evacuationStateKey(maasMachine)
		if r.evacuationState.changed(key, reason+"|"+detail) {
			machineScope.Info("Host evacuation pending",
				"systemID", *maasMachine.Spec.SystemID, "reason", reason, "detail", detail)
		} else {
			machineScope.V(2).Info("Host evacuation pending (unchanged)",
				"systemID", *maasMachine.Spec.SystemID, "reason", reason)
		}
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	// An out-of-service HCP host is never released through the normal path. With
	// MarkOutOfServiceHostBroken it is marked Broken in MAAS (which releases and
	// powers it off); otherwise it is left allocated. Either way the admin retires
	// it through the runbook.
	if hostOutOfServiceOp := maasMachine.Annotations[HostOutOfServiceAnnotation]; hostOutOfServiceOp != "" {
		systemID := ""
		if maasMachine.Spec.SystemID != nil {
			systemID = *maasMachine.Spec.SystemID
		}
		reason := infrav1beta1.HostLeftAllocatedReason
		msg := fmt.Sprintf("out-of-service host %s left allocated (opID %s); Mark Broken is off, so CAPMAAS did not power it off: "+
			"power it off out of band before anything else if it may still be running, then release it through the runbook", systemID, hostOutOfServiceOp)
		if r.MarkOutOfServiceHostBroken && systemID != "" {
			wait, done, outcome := r.markOutOfServiceHostBroken(ctx, machineScope, systemID, hostOutOfServiceOp)
			if !done {
				return ctrl.Result{RequeueAfter: wait}, nil
			}
			reason, msg = outcome.reason, outcome.message
		}
		statusPatch := client.MergeFrom(maasMachine.DeepCopy())
		conditions.MarkFalse(maasMachine, infrav1beta1.ReleaseReadyCondition, reason,
			clusterv1.ConditionSeverityWarning, "%s", msg)
		if err := r.Status().Patch(ctx, maasMachine, statusPatch); err != nil {
			machineScope.Error(err, "failed to set ReleaseReady HostLeftAllocated")
			return ctrl.Result{RequeueAfter: time.Minute}, err
		}
		if r.Recorder != nil {
			// The reason is the outcome, so the retirement result can be found by
			// reason: the ReleaseReady condition that also carries it is deleted
			// with the MaasMachine moments later.
			eventType := corev1.EventTypeWarning
			if reason == infrav1beta1.HostMarkedBrokenReason {
				eventType = corev1.EventTypeNormal
			}
			r.Recorder.Eventf(maasMachine, eventType, reason, "%s", msg)
		}
		finalizerPatch := client.MergeFrom(maasMachine.DeepCopy())
		controllerutil.RemoveFinalizer(maasMachine, infrav1beta1.MachineFinalizer)
		if err := r.Patch(ctx, maasMachine, finalizerPatch); err != nil {
			machineScope.Error(err, "failed to remove Machine finalizer for out-of-service host")
			return ctrl.Result{}, err
		}
		// The object is gone once its last finalizer is removed; patching it again
		// on close only fails with NotFound.
		machineScope.SkipPatchOnClose()
		return ctrl.Result{}, nil
	}

	// Enforce the deadline the release policy persisted before touching MAAS. A
	// lookup failure must not bypass that budget: without this, a persistent read
	// failure would reconcile straight back into the lookup every time and
	// ReleaseStuck would never fire.
	if wait, deferred := releaseDeferred(r.loadReleaseAttempts(maasMachine)); deferred {
		return ctrl.Result{RequeueAfter: wait}, nil
	}

	// Find existing instance. A read failure is an observation: it proves nothing
	// about the release, so it must not orphan, but it must advance the retry
	// budget and back off.
	m, err := r.lookupMachine(ctx, machineScope)
	if err != nil {
		machineScope.Error(err, "unable to find machine")
		state := r.recordObservationAttempt(ctx, maasMachine, releaseClassStateRead)
		return r.retryReleaseWithState(ctx, maasMachine, state, err)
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

	if machineScope.MaasMachine.Annotations[NoScheduleCleanupPendingAnnotation] != "" {
		if err := r.removeNoScheduleAfterRelease(ctx, clusterScope, machineScope, m.ID); err != nil {
			return ctrl.Result{RequeueAfter: time.Minute}, err
		}
		r.finalizeMachineDeletion(machineScope, maasMachine, m.ID)
		return ctrl.Result{}, nil
	}

	if err := r.reconcileDNSAttachment(ctx, machineScope, clusterScope, m); err != nil {
		if errors.Is(err, ErrRequeueDNS) {
			return ctrl.Result{}, nil
			//return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}

		machineScope.Error(err, "failed to reconcile LB attachment")
		return ctrl.Result{}, err
	}

	eraseMode := infrav1beta1.EraseModeNone
	if clusterScope != nil && clusterScope.MaasCluster != nil {
		eraseMode = clusterScope.MaasCluster.Spec.EraseDisksOnRelease
	}
	machineSvc := maasmachine.NewService(machineScope)
	res, orphaned, err := r.releaseMachineWithPolicy(ctx, machineScope, clusterScope, machineSvc, m, eraseMode)
	if orphaned {
		return ctrl.Result{}, nil
	}
	if err != nil || !res.IsZero() {
		return res, err
	}

	// If this is an LXD VM, delete its MAAS record after release. A failed
	// record delete keeps the finalizer and retries.
	if res, err := r.maybeDeleteDynamicLXDVM(ctx, machineSvc, machineScope, m.ID); err != nil || !res.IsZero() {
		return res, err
	}

	// HMC keeps noschedule through completion; release owns its removal now
	// that the host is no longer under evacuation.
	if err := r.removeNoScheduleAfterRelease(ctx, clusterScope, machineScope, m.ID); err != nil {
		return ctrl.Result{RequeueAfter: time.Minute}, err
	}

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
func (r *MaasMachineReconciler) bestEffortUnregisterLXDHost(ctx context.Context, clusterScope *scope.ClusterScope, machineScope *scope.MachineScope, m *infrav1beta1.Machine, timeout time.Duration) {
	hostName := canonicalLXDHostName(m.Hostname)
	if hostName == "lxd-host-" || clusterScope == nil {
		return
	}
	api := clusterScope.GetMaasClientIdentity()
	if uerr := lxd.UnregisterLXDHostByNameWithContext(ctx, api.Token, api.URL, hostName, timeout); uerr != nil {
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

// removeNoScheduleAfterRelease removes the HMC/placement tag from a released
// host. The tag is kept during evacuation so placement cannot put a VM on a
// host that is about to be released.
func (r *MaasMachineReconciler) removeNoScheduleAfterRelease(ctx context.Context, clusterScope *scope.ClusterScope, machineScope *scope.MachineScope, systemID string) error {
	mm := machineScope.MaasMachine
	if mm.Spec.Parent != nil && *mm.Spec.Parent != "" {
		return nil
	}
	if clusterScope == nil || !clusterScope.IsLXDHostEnabled() {
		return nil
	}
	maasClient, err := maintenance.NewMAASClient(r.Client, mm.Namespace)
	if err != nil {
		return err
	}
	if err := maintenance.NewTagService(maasClient).RemoveTagFromHost(systemID, maintenance.TagHostNoSchedule); err != nil {
		patch := client.MergeFrom(mm.DeepCopy())
		if mm.Annotations == nil {
			mm.Annotations = map[string]string{}
		}
		mm.Annotations[NoScheduleCleanupPendingAnnotation] = "true"
		if perr := r.Patch(ctx, mm, patch); perr != nil {
			machineScope.Error(perr, "failed to persist noschedule cleanup obligation")
		}
		machineScope.Error(err, "failed to remove noschedule after release", "systemID", systemID)
		return err
	}
	if mm.Annotations != nil && mm.Annotations[NoScheduleCleanupPendingAnnotation] != "" {
		patch := client.MergeFrom(mm.DeepCopy())
		delete(mm.Annotations, NoScheduleCleanupPendingAnnotation)
		if err := r.Patch(ctx, mm, patch); err != nil {
			return err
		}
	}
	return nil
}

// finalizeMachineDeletion marks conditions, records event, and removes the finalizer
func (r *MaasMachineReconciler) finalizeMachineDeletion(machineScope *scope.MachineScope, maasMachine *infrav1beta1.MaasMachine, systemID string) {
	conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, "Deleted", clusterv1.ConditionSeverityInfo, "")
	r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeNormal, "SuccessfulRelease", "Released instance %q", systemID)
	controllerutil.RemoveFinalizer(maasMachine, infrav1beta1.MachineFinalizer)
}

// lookupMachine returns the MAAS machine backing this scope, or nil when the
// record is gone. Tests override machineLookup.
func (r *MaasMachineReconciler) lookupMachine(ctx context.Context, machineScope *scope.MachineScope) (*infrav1beta1.Machine, error) {
	if r.machineLookup != nil {
		return r.machineLookup(ctx, machineScope)
	}
	return r.findMachine(ctx, machineScope, maasmachine.NewService(machineScope))
}

// findInstance queries the EC2 apis and retrieves the instance if it exists, returns nil otherwise.
func (r *MaasMachineReconciler) findMachine(ctx context.Context, machineScope *scope.MachineScope, machineSvc *maasmachine.Service) (*infrav1beta1.Machine, error) {

	id := machineScope.GetInstanceID()
	if id == nil || *id == "" {
		return nil, nil
	}

	timeout := r.ReleaseAPITimeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	m, err := machineSvc.GetMachineContext(ctx, *id, timeout)
	if err != nil {
		r.Log.Error(err, "Unable to find machine")
		return nil, errors.Wrapf(err, "Unable to find machine")
	}

	return m, nil
}

// evacuationCompleted reports whether HMC has already evacuated the host backing this
// MaasMachine. HMC writes the annotation after a successful evacuation and skips such
// machines from then on.
func evacuationCompleted(maasMachine *infrav1beta1.MaasMachine) bool {
	return maasMachine != nil && maasMachine.Annotations[EvacuationCompletedAnnotation] != ""
}

// shouldAddEvacuationFinalizer reports whether the proactive host evacuation finalizer must be
// ensured on this MaasMachine.
//
// The finalizer exists so a host cannot be released before its VMs are evacuated. The machine
// controller adds it before deletion, and HMC removes it after a successful evacuation. Once
// HMC has recorded completion with EvacuationCompletedAnnotation, the finalizer must not be
// re-added: HMC will not run another evacuation for a completed host, so a re-added finalizer
// would have no remover while the machine controller only requeues. A host with no completion
// record still gets the finalizer, including during the drain window, so a machine that missed
// the proactive add is still protected.
func shouldAddEvacuationFinalizer(maasMachine *infrav1beta1.MaasMachine, clusterScope *scope.ClusterScope) bool {
	if maasMachine == nil || clusterScope == nil || clusterScope.MaasCluster == nil {
		return false
	}
	if !clusterScope.IsLXDHostEnabled() {
		return false
	}
	isHostMachine := maasMachine.Spec.Parent == nil || *maasMachine.Spec.Parent == ""
	if !isHostMachine {
		return false
	}
	if controllerutil.ContainsFinalizer(maasMachine, HostEvacuationFinalizer) {
		return false
	}
	return !evacuationCompleted(maasMachine)
}

func (r *MaasMachineReconciler) reconcileNormal(ctx context.Context, machineScope *scope.MachineScope, clusterScope *scope.ClusterScope) (ctrl.Result, error) {
	machineScope.Info("Reconciling MaasMachine")

	maasMachine := machineScope.MaasMachine

	// Add finalizer first if not exist to avoid the race condition between init and delete
	if !controllerutil.ContainsFinalizer(maasMachine, infrav1beta1.MachineFinalizer) {
		controllerutil.AddFinalizer(maasMachine, infrav1beta1.MachineFinalizer)
		return ctrl.Result{}, nil
	}

	// A host under an out-of-service host verdict is left allocated for an operator. Normal
	// reconciliation must not power it on, deploy to it or rewrite its tags; the
	// deletion path owns finalizer removal. HMC can publish the verdict while the
	// owner Machine is already deleting but this MaasMachine is not yet, so this
	// cannot key off a deletionTimestamp.
	if maasMachine.Annotations[HostOutOfServiceAnnotation] != "" {
		machineScope.Info("Host is under an out-of-service host verdict; leaving it allocated")
		return ctrl.Result{RequeueAfter: 5 * time.Minute}, nil
	}

	// For host machines in HCP clusters (where LXD is enabled), proactively add the evacuation
	// finalizer so VMs are evacuated before the host is deleted. A host machine without the
	// finalizer returns here either way. The add is suppressed only after HMC has recorded a
	// completed evacuation; see shouldAddEvacuationFinalizer.
	isHostMachine := maasMachine.Spec.Parent == nil || *maasMachine.Spec.Parent == ""
	isHCPCluster := clusterScope.IsLXDHostEnabled()

	if isHostMachine && isHCPCluster && !controllerutil.ContainsFinalizer(maasMachine, HostEvacuationFinalizer) {
		if shouldAddEvacuationFinalizer(maasMachine, clusterScope) {
			machineScope.Info("Adding evacuation finalizer to host machine in HCP cluster")
			controllerutil.AddFinalizer(maasMachine, HostEvacuationFinalizer)
		}
		return ctrl.Result{}, nil
	}

	if !ptr.Deref(machineScope.Cluster.Status.Initialization.InfrastructureProvisioned, false) {
		machineScope.Info("Cluster infrastructure is not ready yet")
		conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.WaitingForClusterInfrastructureReason, clusterv1.ConditionSeverityInfo, "")
		return ctrl.Result{}, nil
	}

	// Make sure bootstrap data is available and populated.
	if machineScope.Machine.Spec.Bootstrap.DataSecretName == nil {
		machineScope.Info("Bootstrap data secret reference is not yet available")
		conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.WaitingForBootstrapDataReason, clusterv1.ConditionSeverityInfo, "")
		return ctrl.Result{}, nil
	}

	// If control-plane static IP is configured, wait for IP assignment to be populated by external controller.
	if machineScope.IsControlPlane() {
		if staticIPConfig := machineScope.GetStaticIPConfig(); staticIPConfig != nil && machineScope.GetStaticIP() == "" {
			machineScope.Info("Static IP is configured for control-plane but IP field is empty, waiting for external controller to populate it")
			conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.WaitingForStaticIPReason, clusterv1.ConditionSeverityInfo, "")
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
	}

	machineSvc := maasmachine.NewService(machineScope)
	if machineScope.GetDynamicLXD() {
		machineSvc.Placement = r.placementTracker(machineScope, clusterScope)
	}

	// Find existing instance
	m, err := r.findMachine(ctx, machineScope, machineSvc)
	if err != nil {
		machineScope.Error(err, "unable to find m")
		conditions.MarkUnknown(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.MachineNotFoundReason, "%s", err.Error())
		return ctrl.Result{}, err
	}

	// Create new m
	// TODO(saamalik) confirm that we'll never "recreate" a m; e.g: findMachine should always return err
	// if there used to be a m
	if m == nil || !(m.State == infrav1beta1.MachineStateDeployed || m.State == infrav1beta1.MachineStateDeploying) {
		// If machine is in Ready or Allocated state, verify network interfaces before deploying.
		// This ensures correct subnet assignment before deployment starts (avoids wrong eth0 subnet
		// on 2nd VM when MAAS compose links eth0 to a different subnet than requested).
		if m != nil && machineScope.GetDynamicLXD() &&
			(m.State == infrav1beta1.MachineStateReady || m.State == infrav1beta1.MachineStateAllocated) {
			machineScope.Info("Verifying VM network interfaces before deployment", "machineID", m.ID, "state", m.State)
			if err := machineSvc.VerifyVMNetworkInterfaces(ctx, m.ID); err != nil {
				machineScope.Error(err, "Failed to verify VM network interfaces before deploy, requeuing", "machineID", m.ID)
				conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.MachineDeployingReason, clusterv1.ConditionSeverityWarning, "verifying network interfaces")
				return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
			}
			machineScope.Info("Network interfaces verified successfully, proceeding with deployment", "machineID", m.ID)
		}

		// After a counted compose failure, wait composeRetryDelay before the next
		// compose. The avoidance patch wakes this reconcile at once; without the
		// gate an all-hosts-avoided fallback retries a failing host every second.
		if m == nil {
			if wait, ok := composeRetryWait(machineScope.MaasMachine, time.Now()); ok {
				return ctrl.Result{RequeueAfter: wait}, nil
			}
		}

		// Avoid a flickering condition between Started and Failed if there's a persistent failure with createInstance
		if reason := conditions.GetReason(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition); reason != infrav1beta1.MachineDeployFailedReason &&
			reason != infrav1beta1.ComposeFailedReason && reason != infrav1beta1.DeployFailedRetryingReason {
			conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.MachineDeployStartedReason, clusterv1.ConditionSeverityInfo, "")
			if patchErr := machineScope.PatchObject(); patchErr != nil {
				machineScope.Error(patchErr, "failed to patch conditions")
				return ctrl.Result{}, patchErr
			}
		}
		m, err = r.deployMachine(machineScope, machineSvc)
		if err == nil && m != nil {
			clearComposeRetryAfter(machineScope.MaasMachine)
			// The host is being (re)deployed, so whatever tags it carries now belong
			// to a previous occupant. Record the obligation to clean them; the
			// cleanup below runs until it succeeds and is not retried on later
			// reconciles once it has.
			if perr := r.setAnnotation(ctx, machineScope.MaasMachine, TagCleanupPendingAnnotation, "true"); perr != nil {
				machineScope.Error(perr, "failed to record tag cleanup obligation")
				return ctrl.Result{}, perr
			}
		}
		if err != nil {
			if errors.Is(err, maasmachine.ErrBrokenMachine) {
				machineScope.Info("Broken machine; backing off and retrying")
				conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.MachineDeployingReason, clusterv1.ConditionSeverityInfo, "retrying after broken machine")
				return ctrl.Result{RequeueAfter: 2 * time.Minute}, nil
			}
			if errors.Is(err, maasmachine.ErrVMComposing) {
				// VM just composed and is commissioning; requeue shortly
				return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
			}
			if errors.Is(err, maasmachine.ErrMachineCommissioning) {
				// The machine is still commissioning in MAAS and we have no control over it during
				// this stage; the static IP is configured on a later reconcile. Report it at info
				// severity rather than as a deployment failure, so waiting for commissioning stops
				// showing up as an error event in Palette. See PCP-6208.
				machineScope.Info("Machine is commissioning in MaaS; static IP configuration will be retried after commissioning completes")
				conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.MachineDeployingReason, clusterv1.ConditionSeverityInfo, "waiting for commissioning to complete")
				return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
			}
			machineScope.Error(err, "unable to create m")
			// Record the reason as an Event as well as a condition. The condition is only
			// visible to someone reading the MaasMachine object, so a machine that cannot
			// deploy - a static IP that is already taken, no eligible host - otherwise looks
			// stuck with no explanation in the event stream. See PCP-6208.
			var deployErr *maasmachine.DeployFailedError
			if errors.As(err, &deployErr) || errors.Is(err, maasmachine.ErrStaleSystemID) {
				// The deployment failed on the machine itself, or the stored machine no
				// longer exists in MAAS; the stored IDs are cleared and the next reconcile
				// allocates another machine.
				machineScope.Info("Deployment failed on the machine; allocating another", "detail", err.Error())
				if conditions.GetReason(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition) != infrav1beta1.DeployFailedRetryingReason ||
					conditions.GetMessage(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition) != err.Error() {
					r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, infrav1beta1.DeployFailedRetryingReason, "%s", err.Error())
				}
				conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.DeployFailedRetryingReason, clusterv1.ConditionSeverityWarning, "%s", err.Error())
				return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
			}
			reason := infrav1beta1.MachineDeployFailedReason
			var composeErr *maasmachine.ComposeError
			if errors.As(err, &composeErr) {
				// Name the vm-host and whether it counts against it, so the condition
				// explains why the next attempt goes elsewhere.
				reason = infrav1beta1.ComposeFailedReason
			}
			r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, reason, "%s", err.Error())
			conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, reason, clusterv1.ConditionSeverityError, "%s", err.Error())
			if countedComposeFailure(err) {
				// The host answered with a server error. Do not return the error: the
				// rate limiter would retry within milliseconds against MAAS that just
				// failed. The avoidance is already recorded, so the next attempt goes
				// to another host.
				setComposeRetryAfter(machineScope.MaasMachine, time.Now())
				return ctrl.Result{RequeueAfter: composeRetryDelay}, nil
			}
			return ctrl.Result{}, err
		}

	}

	// One-time cleanup of a previous occupant's tags, retried until it succeeds.
	// It is deliberately not run on every Deployed reconcile: that would remove a
	// noschedule tag an operator set on a healthy host later. It is also skipped
	// while the owner Machine is deleting, because an in-flight evacuation keeps
	// its operation tag until the session completes.
	if m != nil && m.State == infrav1beta1.MachineStateDeployed &&
		machineScope.Machine.DeletionTimestamp.IsZero() &&
		maasMachine.Annotations[TagCleanupPendingAnnotation] != "" {
		if err := r.cleanupStaleTagsAfterDeployment(machineScope, clusterScope, m.ID); err != nil {
			machineScope.Error(err, "failed to cleanup stale tags after deployment", "systemID", m.ID)
			return ctrl.Result{RequeueAfter: time.Minute}, err
		}
		if err := r.setAnnotation(ctx, maasMachine, TagCleanupPendingAnnotation, ""); err != nil {
			machineScope.Error(err, "failed to clear tag cleanup obligation")
			return ctrl.Result{RequeueAfter: time.Minute}, err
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
		conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.MachineDeployingReason, clusterv1.ConditionSeverityWarning, "")
		// Note: Network interface verification happens before deployment is triggered (see above).
		// This is a safety check in case the machine reached Ready/Allocated through a different path.
		if machineScope.GetDynamicLXD() {
			if err := machineSvc.VerifyVMNetworkInterfaces(ctx, m.ID); err != nil {
				machineScope.Error(err, "Failed to verify VM network interfaces (safety check)", "machineID", m.ID, "state", s)
				// Requeue to retry verification - deployment should not proceed until interfaces are correct
				return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
			}
		}
	case s == infrav1beta1.MachineStateDiskErasing, s == infrav1beta1.MachineStateReleasing, s == infrav1beta1.MachineStateNew:
		machineScope.SetNotReady()
		machineScope.Info("Unexpected Maas m termination")
		r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "MachineUnexpectedTermination", "Unexpected Maas m termination")
		conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.MachineTerminatedReason, clusterv1.ConditionSeverityError, "")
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
		conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.MachinePoweredOffReason, clusterv1.ConditionSeverityWarning, "")
	case s == infrav1beta1.MachineStateDeploying:
		machineScope.SetNotReady()
		conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, infrav1beta1.MachineDeployingReason, clusterv1.ConditionSeverityWarning, "")
	case s == infrav1beta1.MachineStateDeployed:
		// A successful deploy resets the machine's deploy-failure count (PCP-8306).
		maasmachine.ClearDeployFailures(machineScope.MaasMachine)
		if !m.Powered {
			// PCP-7384: power state is not a confirmed "off" (error/unknown/"") — the BMC query
			// failed, so the node is very likely still running. Power-on is intentionally skipped;
			// log it so the decision is visible instead of silently marking Ready.
			machineScope.V(1).Info("power state not confirmed off; skipping power-on", "powerState", m.PowerState)
		}
		machineScope.SetReady()
		conditions.MarkTrue(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition)
	default:
		machineScope.SetNotReady()
		machineScope.Info("MaaS m state is undefined", "state", m.State)
		r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "MachineUnhandledState", "MaaS m state is undefined")
		machineScope.SetFailureReason(capierrors.UpdateMachineError)
		machineScope.SetFailureMessage(errors.Errorf("MaaS m state %q is undefined", m.State))
		conditions.MarkUnknown(machineScope.MaasMachine, infrav1beta1.MachineDeployedCondition, "", "")
	}

	// tasks that can take place during all known instance states
	if machineScope.MachineIsInKnownState() {
		// TODO(saamalik) tags / labels

		// Set the address if good
		machineScope.SetAddresses(m.Addresses)

		if err := r.reconcileDNSAttachment(ctx, machineScope, clusterScope, m); err != nil {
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

func (r *MaasMachineReconciler) reconcileDNSAttachment(ctx context.Context, machineScope *scope.MachineScope, clusterScope *scope.ClusterScope, m *infrav1beta1.Machine) error {
	if !machineScope.IsControlPlane() {
		return nil
	}

	if clusterScope.IsCustomEndpoint() {
		return nil
	}

	// Bound the DNS reads with the same MAAS API deadline the release path uses,
	// and honour reconcile cancellation.
	ctx, cancel := context.WithTimeout(ctx, r.releaseConfig().APITimeout)
	defer cancel()

	dnssvc := maasdns.NewService(clusterScope)

	// In order to prevent sending request to a "not-ready" control plane machines, it is required to remove the machine
	// from the DNS as soon as the machine gets deleted or when the machine is in a not running state.
	if !machineScope.MaasMachine.DeletionTimestamp.IsZero() || !machineScope.MachineIsRunning() {
		registered, err := dnssvc.MachineIsRegisteredWithAPIServerDNSContext(ctx, m)
		if err != nil {
			//r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "FailedDetachControlPlaneDNS",
			//	"Failed to deregister control plane instance %q from DNS: failed to determine registration status: %v", m.ID, err)
			return errors.Wrapf(err, "machine %q - error determining registration status", m.ID)
		}

		machineScope.MaasMachine.Status.DNSAttached = registered

		if registered {
			// Wait for Cluster to delete this guy
			conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.DNSAttachedCondition, infrav1beta1.DNSDetachPending, clusterv1.ConditionSeverityWarning, "")
			machineScope.Info("machine waiting for cluster to de-register DNS")
			return ErrRequeueDNS
		}

		// Already deregistered - nothing more to do
		return nil
	}

	registered, err := dnssvc.MachineIsRegisteredWithAPIServerDNSContext(ctx, m)
	if err != nil {
		//r.Recorder.Eventf(machineScope.MaasMachine, corev1.EventTypeWarning, "FailedAttachControlPlaneELB",
		//	"Failed to register control plane instance %q with load balancer: failed to determine registration status: %v", i.ID, err)
		return errors.Wrapf(err, "normal machine %q - error determining registration status", m.ID)
	}

	machineScope.MaasMachine.Status.DNSAttached = registered

	if !registered {
		conditions.MarkFalse(machineScope.MaasMachine, infrav1beta1.DNSAttachedCondition, infrav1beta1.DNSAttachPending, clusterv1.ConditionSeverityWarning, "")
		// Wait for Cluster to add me
		machineScope.Info("machine waiting for cluster to register DNS")
		return ErrRequeueDNS
	}

	conditions.MarkTrue(machineScope.MaasMachine, infrav1beta1.DNSAttachedCondition)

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
		maintenance.TagHostOutOfService,
		maintenance.TagVMControlPlane, // VM control plane tag
	}

	// A Deployed host is not automatically a clean one. HMC deliberately holds
	// tags on hosts that stay Deployed: an unhealthy host carries noschedule,
	// and an out-of-service host left allocated carries host-out-of-service plus maintenance and
	// noschedule. Removing those here would fight HMC and strip the tag within
	// one reconcile. Only tags with no current owner are stale.
	skip := staleTagExemptions(machineScope.MaasMachine)

	// Try every removal, but report failures: the caller keeps the one-time
	// cleanup marker until all of them succeed, so a transient MAAS error cannot
	// leave stale tags behind permanently.
	var failed []string
	var firstErr error
	remove := func(tag, kind string) {
		if err := tagService.RemoveTagFromHost(systemID, tag); err != nil {
			if maintenance.IsTagNotFound(err) {
				return
			}
			machineScope.Error(err, "failed to remove stale tag", "kind", kind, "tag", tag, "systemID", systemID)
			failed = append(failed, tag)
			if firstErr == nil {
				firstErr = err
			}
			return
		}
		machineScope.Info("Cleaned up stale tag", "kind", kind, "tag", tag, "systemID", systemID)
	}

	// Remove any existing static maintenance tags
	for _, tag := range maintenanceTags {
		if skip[tag] {
			machineScope.V(1).Info("Keeping owned maintenance tag", "tag", tag, "systemID", systemID)
			continue
		}
		if !containsTag(machine.Tags, tag) {
			continue
		}
		remove(tag, "maintenance")
	}

	// Remove any dynamic tags with prefixes (operation ID tags, VM cluster tags, VM ready tags)
	for _, tag := range machine.Tags {
		switch {
		case strings.HasPrefix(tag, maintenance.TagHostOpPrefix):
			remove(tag, "operation")
		case strings.HasPrefix(tag, maintenance.TagVMClusterPrefix):
			remove(tag, "vm-cluster")
		case strings.HasPrefix(tag, maintenance.TagVMReadyOpPrefix):
			remove(tag, "vm-ready-op")
		}
	}

	if firstErr != nil {
		return fmt.Errorf("failed to remove %d stale tag(s) %v: %w", len(failed), failed, firstErr)
	}
	return nil
}

// staleTagExemptions reports which static maintenance tags currently have an
// owner and so must not be treated as stale leftovers.
//
// A tag is owned when:
//   - the host is under an out-of-service host verdict (HostOutOfServiceAnnotation): host-out-of-service,
//     maintenance and noschedule all belong to that verdict;
//   - HMC itself added noschedule because the node was unhealthy
//     (NoScheduleUnhealthyOwnedAnnotation). The observation clock alone is not
//     ownership: it starts before HMC adds the tag.
//
// Operation tags are not ownership here. This cleanup runs only after a
// deployment while the owner Machine is not deleting, so an operation tag on
// the host belongs to a previous occupant and is removed below; keeping
// maintenance and noschedule because of it would exclude the host from
// placement permanently.
//
// Anything else is a leftover from a previous occupant, which is what this
// cleanup exists to remove.
func staleTagExemptions(maasMachine *infrav1beta1.MaasMachine) map[string]bool {
	skip := map[string]bool{}
	if maasMachine == nil {
		return skip
	}
	ann := maasMachine.Annotations

	if ann[HostOutOfServiceAnnotation] != "" {
		skip[maintenance.TagHostOutOfService] = true
		skip[maintenance.TagHostMaintenance] = true
		skip[maintenance.TagHostNoSchedule] = true
	}
	if ann[NoScheduleUnhealthyOwnedAnnotation] != "" {
		skip[maintenance.TagHostNoSchedule] = true
	}
	return skip
}
