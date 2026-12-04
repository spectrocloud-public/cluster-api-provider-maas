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
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maint "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

// HMCMaintenanceReconciler handles host maintenance operations via ConfigMap triggers
type HMCMaintenanceReconciler struct {
	client.Client
	Log      logr.Logger
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
	// Namespace is the controller namespace (namespaced deployment)
	Namespace string
	// GenericEventChannel allows external triggers to enqueue reconcile requests
	GenericEventChannel chan event.GenericEvent

	// Evacuation lifecycle. Zero values fall back to DefaultHMCConfig.
	EvacuationTimeout time.Duration

	// evacuationState deduplicates the requeue log and EvacuationBlocked event:
	// one line/event per distinct VM set, not one every 10s.
	evacuationState evacuationStateTracker
}

// EvacuationCompletedAnnotation marks a MaasMachine that has already completed
// host evacuation. When present, the controller will not re-add the evacuation
// finalizer or re-start a maintenance session.
const EvacuationCompletedAnnotation = "maas.lxd.io/evacuation-completed"

// HMC events introduced by S3.
const (
	StaleSessionClosedEvent      = "StaleSessionClosed"
	EvacuationTimedOutEvent      = "EvacuationTimedOut"
	SkipEvacuationRequestedEvent = "SkipEvacuationRequested"
)

// Reconcile handles both MaasMachine evacuation finalizers and ConfigMap triggers
func (r *HMCMaintenanceReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	r.Namespace = request.Namespace

	// Try MaasMachine first
	var maasMachine infrav1beta1.MaasMachine
	if err := r.Get(ctx, request.NamespacedName, &maasMachine); err == nil {
		// Successfully got MaasMachine, handle evacuation
		return r.reconcileMaasMachine(ctx, &maasMachine)
	}

	// Try ConfigMap
	var configMap corev1.ConfigMap
	if err := r.Get(ctx, request.NamespacedName, &configMap); err == nil {
		// Successfully got ConfigMap, handle maintenance triggers
		return r.reconcileConfigMap(ctx, request)
	}

	// Neither resource found, ignore
	r.Log.V(1).Info("No MaasMachine or ConfigMap found", "name", request.Name, "namespace", request.Namespace)
	return ctrl.Result{}, nil
}

// reconcileConfigMap handles ConfigMap reconciliation (fallback scenario)
// This is triggered when:
// 1. External operator manually creates/updates the hcp-maintenance-session ConfigMap with trigger fields
// 2. Session needs to be monitored/managed independently of MaasMachine lifecycle
func (r *HMCMaintenanceReconciler) reconcileConfigMap(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	// Only process the maintenance session ConfigMap
	if request.Name != maint.SessionCMName {
		return ctrl.Result{}, nil
	}

	// Load or create session
	st, cm, err := maint.LoadSession(ctx, r.Client, r.Namespace)
	if err != nil {
		r.Log.Error(err, "load session")
		return ctrl.Result{}, err
	}

	// Optional external trigger via CM (manual operator intervention)
	if start, host := maint.ShouldStartFromTrigger(cm); start {
		r.Log.Info("External trigger detected in ConfigMap", "host", host)
		if st.Status == maint.StatusActive && st.OpID != "" && st.CurrentHost != "" && st.CurrentHost != host {
			live, owner, oldMM, err := r.sessionOwner(ctx, r.Namespace, st.CurrentHost)
			if err != nil {
				return ctrl.Result{}, err
			}
			if live {
				r.Log.Info("External trigger deferred; another live host owns the session",
					"owner", st.CurrentHost, "ownerMachine", owner, "opID", st.OpID)
				return ctrl.Result{}, nil
			}
			if err := r.cleanupStaleSessionTags(ctx, r.Namespace, st.CurrentHost, st.OpID, oldMM != nil, r.Log); err != nil {
				return ctrl.Result{}, err
			}
			if _, err := maint.CompleteSession(ctx, r.Client, r.Namespace, st.CurrentHost, st.OpID); err != nil {
				return ctrl.Result{}, err
			}
		}
		st, err = maint.StartSession(ctx, r.Client, r.Namespace, host)
		if err != nil {
			r.Log.Error(err, "start session")
			return ctrl.Result{}, err
		}
		r.Log.Info("HMC session started from external trigger", "opId", st.OpID, "host", host)
		if err := r.consumeStartTrigger(ctx, r.Namespace); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Active session with no owner is stale.
	if st.Status == maint.StatusActive && st.OpID != "" && st.CurrentHost == "" {
		if _, err := maint.CompleteSession(ctx, r.Client, r.Namespace, "", st.OpID); err != nil {
			return ctrl.Result{}, err
		}
		r.Log.Info("Closed active session with no current host", "opID", st.OpID)
		return ctrl.Result{}, nil
	}

	// No active session: nothing to do
	if st.Status != maint.StatusActive || st.CurrentHost == "" || st.OpID == "" {
		r.Log.V(1).Info("No active session or missing required fields",
			"status", st.Status, "host", st.CurrentHost, "opId", st.OpID)
		return ctrl.Result{}, nil
	}

	// Check if session has exceeded max active sessions (should be 1)
	if st.ActiveSessions > 1 {
		r.Log.Error(nil, "Multiple active sessions detected, aborting",
			"activeSessions", st.ActiveSessions)
		return ctrl.Result{}, fmt.Errorf("multiple active sessions detected: %d", st.ActiveSessions)
	}

	// A ConfigMap event must not re-tag a host whose session is stale.
	live, owner, oldMM, err := r.sessionOwner(ctx, r.Namespace, st.CurrentHost)
	if err != nil {
		r.Log.Error(err, "check session owner")
		return ctrl.Result{}, err
	}
	if !live {
		r.Log.Info("Closing stale session during ConfigMap resync",
			"host", st.CurrentHost, "ownerMachine", owner, "opID", st.OpID)
		if err := r.cleanupStaleSessionTags(ctx, r.Namespace, st.CurrentHost, st.OpID, oldMM != nil, r.Log); err != nil {
			return ctrl.Result{}, err
		}
		if _, err := maint.CompleteSession(ctx, r.Client, r.Namespace, st.CurrentHost, st.OpID); err != nil {
			return ctrl.Result{}, err
		}
		if r.Recorder != nil && oldMM != nil {
			r.Recorder.Eventf(oldMM, corev1.EventTypeNormal, StaleSessionClosedEvent,
				"Closed stale maintenance session opID %s owned by host %s", st.OpID, st.CurrentHost)
		}
		return ctrl.Result{}, nil
	}

	hmcService, err := NewHostMaintenanceService(r.Client, r.Namespace)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := hmcService.CaptureSnapshotForHost(ctx, st.CurrentHost, r.Log); err != nil {
		r.Log.Error(err, "capture replacement snapshot from ConfigMap resync", "host", st.CurrentHost)
		return ctrl.Result{}, err
	}

	// Tag host with maintenance markers using real MAAS client
	maasClient, err := maint.NewMAASClient(r.Client, r.Namespace)
	if err != nil {
		r.Log.Error(err, "failed to create MAAS client")
		return ctrl.Result{}, err
	}
	tags := maint.NewTagService(maasClient)
	if err := maint.EnsureHostMaintenanceTags(tags, st.CurrentHost, st.OpID); err != nil {
		r.Log.Error(err, "ensure host maintenance tags", "host", st.CurrentHost)
		return ctrl.Result{}, err
	}
	r.Log.Info("host maintenance tags ensured from ConfigMap reconciliation",
		"host", st.CurrentHost, "opId", st.OpID, "activeSessions", st.ActiveSessions)

	return ctrl.Result{}, nil
}

// reconcileMaasMachine handles MaasMachine reconciliation for evacuation finalizers
func (r *HMCMaintenanceReconciler) reconcileMaasMachine(ctx context.Context, maasMachine *infrav1beta1.MaasMachine) (ctrl.Result, error) {
	log := r.Log.WithValues("maasmachine", maasMachine.Name)
	interval := r.checkInterval()

	// Only process host machines (not VMs)
	if maasMachine.Spec.Parent != nil && *maasMachine.Spec.Parent != "" {
		return ctrl.Result{}, nil
	}

	var capiMachine clusterv1.Machine
	ownerRefs := maasMachine.GetOwnerReferences()
	if len(ownerRefs) == 0 {
		log.V(1).Info("MaasMachine has no owner references")
		return ctrl.Result{}, nil
	}
	var machineOwnerRef *metav1.OwnerReference
	for i := range ownerRefs {
		ref := &ownerRefs[i]
		if ref.Kind == "Machine" && ref.APIVersion == clusterv1.GroupVersion.String() {
			machineOwnerRef = ref
			break
		}
	}
	if machineOwnerRef == nil {
		log.V(1).Info("MaasMachine has no Machine owner reference")
		return ctrl.Result{}, nil
	}
	machineKey := types.NamespacedName{Name: machineOwnerRef.Name, Namespace: maasMachine.Namespace}
	if err := r.Get(ctx, machineKey, &capiMachine); err != nil {
		log.Error(err, "failed to get owner CAPI Machine", "machine", machineOwnerRef.Name)
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if capiMachine.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	hostSystemID := ""
	if maasMachine.Spec.SystemID != nil {
		hostSystemID = *maasMachine.Spec.SystemID
	}

	// Recovery path: the completion annotation is set. Issuing no MAAS writes
	// here keeps the PCP-7993 contract (a re-added finalizer is removed) even
	// when MAAS is unreachable. Session completion and tag cleanup are
	// idempotent and best effort.
	if evacuationCompleted(maasMachine) {
		opID := maasMachine.Annotations[EvacuationCompletedAnnotation]
		// Remove the re-added finalizer first. This path must not depend on
		// MAAS, so a hung API cannot block every host at HMC concurrency 1.
		if controllerutil.ContainsFinalizer(maasMachine, HostEvacuationFinalizer) {
			controllerutil.RemoveFinalizer(maasMachine, HostEvacuationFinalizer)
			if err := r.Update(ctx, maasMachine); err != nil {
				log.Error(err, "failed to remove re-added evacuation finalizer")
				return ctrl.Result{RequeueAfter: interval}, err
			}
		}
		if _, err := maint.CompleteSession(ctx, r.Client, maasMachine.Namespace, hostSystemID, opID); err != nil {
			log.Error(err, "failed to complete session on recovery", "opID", opID)
		}
		if hasMaasMachineAnnotation(maasMachine, maint.SkipEvacuationAnnotation) {
			// Keep the operator's skip reason instead of overwriting it with a
			// successful completion on the next reconcile.
			if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse,
				infrav1beta1.HostEvacuationSkipRequestedReason, clusterv1.ConditionSeverityWarning,
				fmt.Sprintf("opID=%s; skip-evacuation requested by operator", opID)); err != nil {
				log.Error(err, "failed to set HostEvacuationReady condition")
			}
		} else {
			r.markEvacuationComplete(ctx, maasMachine, log, opID)
		}
		return ctrl.Result{}, nil
	}

	// Without a systemID HMC cannot inspect the host. Surface the failure;
	// the MaasMachine controller removes the evacuation finalizer so deletion
	// can still proceed.
	if hostSystemID == "" {
		cause := fmt.Errorf("maasMachine has no systemID")
		r.setEvacuationCheckFailed(ctx, maasMachine, log, cause)
		return ctrl.Result{}, cause
	}

	if !controllerutil.ContainsFinalizer(maasMachine, HostEvacuationFinalizer) {
		r.evacuationState.forget(evacuationStateKey(maasMachine))
		log.Error(nil, "evacuation finalizer missing; it should have been added during reconcileNormal",
			"maasMachine", maasMachine.Name, "finalizers", maasMachine.Finalizers)
		return ctrl.Result{}, nil
	}

	hmcService, err := NewHostMaintenanceService(r.Client, maasMachine.Namespace)
	if err != nil {
		log.Error(err, "failed to create host maintenance service")
		r.setEvacuationCheckFailed(ctx, maasMachine, log, err)
		return ctrl.Result{RequeueAfter: interval}, err
	}

	// Session ownership. Only one host may own the session. A stale owner is
	// closed, its tags are removed, and this host starts a new session.
	st, _, err := maint.LoadSession(ctx, r.Client, maasMachine.Namespace)
	if err != nil {
		log.Error(err, "failed to load maintenance session")
		r.setEvacuationCheckFailed(ctx, maasMachine, log, err)
		return ctrl.Result{RequeueAfter: interval}, err
	}
	if st.Status == maint.StatusActive && st.OpID != "" && st.CurrentHost != hostSystemID {
		live, owner, oldMM, err := r.sessionOwner(ctx, maasMachine.Namespace, st.CurrentHost)
		if err != nil {
			log.Error(err, "failed to check session owner")
			r.setEvacuationCheckFailed(ctx, maasMachine, log, err)
			return ctrl.Result{RequeueAfter: interval}, err
		}
		if live {
			msg := fmt.Sprintf("session opID=%s is owned by host %s (%s)", st.OpID, st.CurrentHost, owner)
			if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse,
				infrav1beta1.HostEvacuationWaitingForSessionReason, clusterv1.ConditionSeverityInfo, msg); err != nil {
				log.Error(err, "failed to set HostEvacuationReady condition")
			}
			log.Info("Waiting for the host that owns the maintenance session",
				"opID", st.OpID, "owner", st.CurrentHost)
			return ctrl.Result{RequeueAfter: interval}, nil
		}

		log.Info("Closing stale maintenance session", "opID", st.OpID, "oldHost", st.CurrentHost)
		if err := r.cleanupStaleSessionTags(ctx, maasMachine.Namespace, st.CurrentHost, st.OpID, oldMM != nil, log); err != nil {
			return ctrl.Result{RequeueAfter: interval}, err
		}
		if _, err := maint.CompleteSession(ctx, r.Client, maasMachine.Namespace, st.CurrentHost, st.OpID); err != nil {
			log.Error(err, "failed to close stale session", "opID", st.OpID)
			return ctrl.Result{RequeueAfter: interval}, err
		}
		eventObj := oldMM
		if eventObj == nil {
			eventObj = maasMachine
		}
		if r.Recorder != nil {
			r.Recorder.Eventf(eventObj, corev1.EventTypeNormal, StaleSessionClosedEvent,
				"Closed stale maintenance session opID %s owned by host %s", st.OpID, st.CurrentHost)
		}
		st = maint.State{}
	}

	if st.OpID == "" || st.Status != maint.StatusActive {
		st, err = maint.StartSession(ctx, r.Client, maasMachine.Namespace, hostSystemID)
		if err != nil {
			log.Error(err, "failed to start maintenance session")
			r.setEvacuationCheckFailed(ctx, maasMachine, log, err)
			return ctrl.Result{RequeueAfter: interval}, err
		}
		log.Info("Maintenance session started", "opId", st.OpID, "host", st.CurrentHost)
	}
	if st.CurrentHost != hostSystemID {
		msg := fmt.Sprintf("session opID=%s belongs to host %s", st.OpID, st.CurrentHost)
		if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse,
			infrav1beta1.HostEvacuationWaitingForSessionReason, clusterv1.ConditionSeverityInfo, msg); err != nil {
			log.Error(err, "failed to set HostEvacuationReady condition")
		}
		return ctrl.Result{RequeueAfter: interval}, nil
	}

	// Operator escape hatch. The release that follows decides power-off and
	// guest cleanup; HMC only stops waiting and runs the ordered completion.
	if hasMaasMachineAnnotation(maasMachine, maint.SkipEvacuationAnnotation) {
		if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse,
			infrav1beta1.HostEvacuationSkipRequestedReason, clusterv1.ConditionSeverityWarning,
			fmt.Sprintf("opID=%s; skip-evacuation requested by operator", st.OpID)); err != nil {
			log.Error(err, "failed to set HostEvacuationReady condition")
		}
		if r.Recorder != nil {
			r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, SkipEvacuationRequestedEvent,
				"Skip-evacuation requested for host %s (opID %s)", hostSystemID, st.OpID)
		}
		if err := r.completeEvacuation(ctx, maasMachine, hmcService, hostSystemID, st.OpID, true, log); err != nil {
			log.Error(err, "failed to complete skip-evacuation", "opID", st.OpID)
			return ctrl.Result{RequeueAfter: interval}, err
		}
		return ctrl.Result{}, nil
	}

	if err := hmcService.CaptureSnapshot(ctx, maasMachine, log); err != nil {
		log.Error(err, "failed to capture replacement snapshot")
		r.setEvacuationCheckFailed(ctx, maasMachine, log, err)
		return ctrl.Result{RequeueAfter: interval}, err
	}

	maasClient, err := maint.NewMAASClient(r.Client, maasMachine.Namespace)
	if err != nil {
		log.Error(err, "failed to create MAAS client")
		r.setEvacuationCheckFailed(ctx, maasMachine, log, err)
		return ctrl.Result{RequeueAfter: interval}, err
	}
	tagService := maint.NewTagService(maasClient)
	if err := maint.EnsureHostMaintenanceTags(tagService, hostSystemID, st.OpID); err != nil {
		log.Error(err, "failed to ensure maintenance tags")
		r.setEvacuationCheckFailed(ctx, maasMachine, log, err)
		return ctrl.Result{RequeueAfter: interval}, err
	}

	evacuationReady, vms, blockedGate, err := hmcService.CheckEvacuationGates(ctx, maasMachine, log)
	if err != nil {
		log.Error(err, "failed to check evacuation gates")
		r.setEvacuationCheckFailed(ctx, maasMachine, log, err)
		return ctrl.Result{RequeueAfter: interval}, err
	}

	if !evacuationReady {
		if r.evacuationTimedOut(st) {
			detail := buildHostEvacuationMessage(st.OpID, buildHostEvacuationSnapshot(vms))
			detail = strings.TrimPrefix(detail, fmt.Sprintf("opID=%s; ", st.OpID))
			msg := fmt.Sprintf("opID=%s; evacuation timed out after %s; %s; move or delete the VMs, or run: "+
				"kubectl annotate maasmachine %s -n %s %s=\"timed-out\"",
				st.OpID, r.evacuationTimeout(), detail, maasMachine.Name, maasMachine.Namespace,
				maint.SkipEvacuationAnnotation)
			if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse,
				infrav1beta1.HostEvacuationTimedOutReason, clusterv1.ConditionSeverityWarning, msg); err != nil {
				log.Error(err, "failed to set HostEvacuationReady condition")
			}
			if r.evacuationState.shouldEmit(evacuationStateKey(maasMachine)+"|timeout-event", st.OpID, 30*time.Minute) && r.Recorder != nil {
				r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, EvacuationTimedOutEvent, "%s", msg)
			}
			r.reportUnmanagedVMs(ctx, maasMachine, log, hostSystemID, st.OpID, st.StartedAt, vms)
			log.Info("Evacuation timed out; halting until an operator acts",
				"host", hostSystemID, "opID", st.OpID, "remainingVMs", len(vms))
			return ctrl.Result{RequeueAfter: interval}, nil
		}
		r.reportEvacuationSnapshot(ctx, maasMachine, log, hostSystemID, st.OpID, st.StartedAt, blockedGate, vms)
		return ctrl.Result{RequeueAfter: interval}, nil
	}

	if err := r.completeEvacuation(ctx, maasMachine, hmcService, hostSystemID, st.OpID, false, log); err != nil {
		log.Error(err, "failed to complete evacuation")
		return ctrl.Result{RequeueAfter: interval}, err
	}
	return ctrl.Result{}, nil
}

func (r *HMCMaintenanceReconciler) checkInterval() time.Duration {
	return maint.DefaultHMCConfig().EvacuationCheckInterval
}

func (r *HMCMaintenanceReconciler) evacuationTimeout() time.Duration {
	if r.EvacuationTimeout > 0 {
		return r.EvacuationTimeout
	}
	return maint.DefaultHMCConfig().EvacuationTimeout
}

func (r *HMCMaintenanceReconciler) evacuationTimedOut(st maint.State) bool {
	return !st.StartedAt.IsZero() && time.Since(st.StartedAt) >= r.evacuationTimeout()
}

func hasMaasMachineAnnotation(maasMachine *infrav1beta1.MaasMachine, key string) bool {
	return maasMachine != nil && maasMachine.Annotations != nil && maasMachine.Annotations[key] != ""
}

// sessionOwner reports whether the session's currentHost still has a host
// MaasMachine whose owner CAPI Machine is deleting and has not completed
// evacuation. The MaasMachine is returned so callers can emit events on it.
func (r *HMCMaintenanceReconciler) sessionOwner(ctx context.Context, namespace, hostSystemID string) (bool, string, *infrav1beta1.MaasMachine, error) {
	if hostSystemID == "" {
		return false, "", nil, nil
	}
	list := &infrav1beta1.MaasMachineList{}
	if err := r.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return false, "", nil, err
	}
	for i := range list.Items {
		mm := &list.Items[i]
		if mm.Spec.SystemID == nil || *mm.Spec.SystemID != hostSystemID {
			continue
		}
		if evacuationCompleted(mm) {
			return false, mm.Name, mm, nil
		}
		machine, err := util.GetOwnerMachine(ctx, r.Client, mm.ObjectMeta)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false, mm.Name, mm, nil
			}
			return false, mm.Name, mm, err
		}
		if machine == nil {
			return false, mm.Name, mm, nil
		}
		return !machine.DeletionTimestamp.IsZero(), mm.Name, mm, nil
	}
	return false, "", nil, nil
}

// consumeStartTrigger removes the one-shot start trigger so the resulting
// ConfigMap update cannot create and close a new session forever.
func (r *HMCMaintenanceReconciler) consumeStartTrigger(ctx context.Context, namespace string) error {
	_, cm, err := maint.LoadSession(ctx, r.Client, namespace)
	if err != nil {
		return err
	}
	if cm == nil || cm.Data == nil {
		return nil
	}
	if cm.Data[maint.CmKeyTriggerStart] == "" && cm.Data[maint.CmKeyTriggerHost] == "" {
		return nil
	}
	delete(cm.Data, maint.CmKeyTriggerStart)
	delete(cm.Data, maint.CmKeyTriggerHost)
	return r.Update(ctx, cm)
}

// cleanupStaleSessionTags removes the old owner's maintenance and op tags.
// noschedule is removed only when no MaasMachine owns that host, because the
// MaasMachine controller owns it until release.
func (r *HMCMaintenanceReconciler) cleanupStaleSessionTags(
	ctx context.Context,
	namespace, hostSystemID, opID string,
	hostOwned bool,
	log logr.Logger,
) error {
	if hostSystemID == "" || opID == "" {
		return nil
	}
	maasClient, err := maint.NewMAASClient(r.Client, namespace)
	if err != nil {
		return err
	}
	tags := maint.NewTagService(maasClient)
	var firstErr error
	for _, tag := range []string{maint.BuildOpTag(opID), maint.TagHostMaintenance} {
		if err := tags.RemoveTagFromHost(hostSystemID, tag); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("remove tag %s from host %s: %w", tag, hostSystemID, err)
		}
	}
	if !hostOwned {
		if err := tags.RemoveTagFromHost(hostSystemID, maint.TagHostNoSchedule); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("remove noschedule from host %s: %w", hostSystemID, err)
		}
	}
	if firstErr != nil {
		log.Error(firstErr, "stale-session tag cleanup failed; session kept for retry", "host", hostSystemID, "opID", opID)
	}
	return firstErr
}

func (r *HMCMaintenanceReconciler) markEvacuationComplete(
	ctx context.Context,
	maasMachine *infrav1beta1.MaasMachine,
	log logr.Logger,
	opID string,
) {
	message := "evacuation complete"
	if opID != "" {
		message = fmt.Sprintf("opID=%s; evacuation complete", opID)
	}
	if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionTrue,
		infrav1beta1.HostEvacuationCompleteReason, clusterv1.ConditionSeverityNone, message); err != nil {
		log.Error(err, "failed to set HostEvacuationReady condition")
	}
	r.evacuationState.forget(evacuationStateKey(maasMachine))
}

// completeEvacuation runs the ordered completion: annotate, complete the
// session, clear maintenance/op tags, delete the op tag definitions, then
// remove the finalizer last. Every step is idempotent.
func (r *HMCMaintenanceReconciler) completeEvacuation(
	ctx context.Context,
	maasMachine *infrav1beta1.MaasMachine,
	hmcService *HostMaintenanceService,
	hostSystemID, opID string,
	skipRequested bool,
	log logr.Logger,
) error {
	if opID == "" {
		opID = maasMachine.Annotations[EvacuationCompletedAnnotation]
	}

	// 1. Completion annotation. Patch narrowly: the condition helper works on
	// a copy, so the in-memory resourceVersion can be stale.
	annotationPatch := client.MergeFrom(maasMachine.DeepCopy())
	if maasMachine.Annotations == nil {
		maasMachine.Annotations = map[string]string{}
	}
	if maasMachine.Annotations[EvacuationCompletedAnnotation] != opID {
		maasMachine.Annotations[EvacuationCompletedAnnotation] = opID
		if err := r.Patch(ctx, maasMachine, annotationPatch); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}

	// 2. Compare-and-swap session completion. A session owned by another host
	// must not be cleared from here.
	completed, err := maint.CompleteSession(ctx, r.Client, maasMachine.Namespace, hostSystemID, opID)
	if err != nil {
		return err
	}
	if !completed {
		return fmt.Errorf("session is owned by another host or opID; refusing to complete host %s", hostSystemID)
	}

	// 3. Clear maintenance and op tags; noschedule stays for the release path.
	if err := hmcService.ClearMaintenanceTags(ctx, maasMachine, opID, log); err != nil {
		return err
	}

	// 4. Delete the session tag definitions (404 counts as done). Until
	// maas-client-go exposes Tags.Delete, the helper logs and continues.
	hmcService.DeleteSessionTagDefinitions(opID, log)

	// 5. Terminal condition and event. A skip stays visible as the reason
	// that forced the completion; the event carries the audit.
	if !skipRequested {
		r.markEvacuationComplete(ctx, maasMachine, log, opID)
	}
	if r.Recorder != nil {
		r.Recorder.Eventf(maasMachine, corev1.EventTypeNormal, HostEvacuationCompletedEvent,
			"Host %s evacuated (opID %s)", hostSystemID, opID)
	}

	// 6. Finalizer last. Patch only the finalizer so the status patch above
	// cannot make this metadata update conflict on a stale resourceVersion.
	if controllerutil.ContainsFinalizer(maasMachine, HostEvacuationFinalizer) {
		finalizerPatch := client.MergeFrom(maasMachine.DeepCopy())
		controllerutil.RemoveFinalizer(maasMachine, HostEvacuationFinalizer)
		if err := r.Patch(ctx, maasMachine, finalizerPatch); err != nil {
			return err
		}
	}
	r.evacuationState.forget(evacuationStateKey(maasMachine))
	log.Info("Host evacuation completed successfully", "host", hostSystemID, "opID", opID)
	return nil
}

// reportEvacuationSnapshot publishes the current evacuation state on the host
// MaasMachine. It emits an event and a state-change log line only when the VM
// set or the reason changes, not on every requeue.
func (r *HMCMaintenanceReconciler) reportEvacuationSnapshot(
	ctx context.Context,
	maasMachine *infrav1beta1.MaasMachine,
	log logr.Logger,
	hostSystemID, opID string,
	startedAt time.Time,
	blockedGate string,
	vms []maint.Machine,
) {
	snap := buildHostEvacuationSnapshot(vms)
	reason := infrav1beta1.HostEvacuationVMsRemainingReason
	severity := clusterv1.ConditionSeverityWarning
	eventReason := HostEvacuationBlockedEvent
	if snap.Total == 0 {
		reason = infrav1beta1.HostEvacuationWaitingForReplacementReason
		severity = clusterv1.ConditionSeverityInfo
		eventReason = WLCReplacementPendingEvent
	}

	message := buildHostEvacuationMessage(opID, snap)
	if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse, reason, severity, message); err != nil {
		log.Error(err, "failed to set HostEvacuationReady condition")
	}

	key := evacuationStateKey(maasMachine)

	// An unmanaged VM is an operator action, not a replacement wait.
	if r.reportUnmanagedVMs(ctx, maasMachine, log, hostSystemID, opID, startedAt, vms) {
		return
	}
	if r.evacuationState.changed(key, opID+"|"+reason+"|"+snap.Signature) {
		log.Info("Host evacuation blocked",
			"host", hostSystemID, "opID", opID, "reason", reason,
			"remainingVMs", snap.Total, "detail", message)
		if r.Recorder != nil {
			r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, eventReason, "%s", message)
		}
		return
	}
	log.V(2).Info("Host evacuation state unchanged",
		"host", hostSystemID, "opID", opID, "reason", reason, "remainingVMs", snap.Total)
}

// reportUnmanagedVMs emits the same Warning stream at first detection and at
// most every 10 minutes. It never changes the condition.
func (r *HMCMaintenanceReconciler) reportUnmanagedVMs(
	ctx context.Context,
	maasMachine *infrav1beta1.MaasMachine,
	log logr.Logger,
	hostSystemID, opID string,
	startedAt time.Time,
	vms []maint.Machine,
) bool {
	var unmanaged []maint.Machine
	for _, vm := range vms {
		if classifyMaintenanceVM(vm) == vmClassUnmanaged {
			unmanaged = append(unmanaged, vm)
		}
	}
	if len(unmanaged) == 0 {
		return false
	}
	sort.Slice(unmanaged, func(i, j int) bool { return unmanaged[i].SystemID < unmanaged[j].SystemID })
	details := make([]string, 0, len(unmanaged))
	signatureParts := make([]string, 0, len(unmanaged))
	for _, vm := range unmanaged {
		details = append(details, fmt.Sprintf("%s (%s, pool=%s)", maintenanceVMName(vm), vm.SystemID, vm.ResourcePool))
		signatureParts = append(signatureParts, vm.SystemID)
	}
	blockedFor := "unknown"
	if !startedAt.IsZero() {
		blockedFor = time.Since(startedAt).Round(time.Second).String()
	}
	message := fmt.Sprintf("opID=%s; host %s has %d unmanaged VM(s): %s; blocked for %s; move or delete them, or run: "+
		"kubectl annotate maasmachine %s -n %s %s=\"unmanaged\"",
		opID, hostSystemID, len(unmanaged), strings.Join(details, ", "), blockedFor,
		maasMachine.Name, maasMachine.Namespace, maint.SkipEvacuationAnnotation)
	signature := opID + "|" + strings.Join(signatureParts, ",")
	if r.evacuationState.shouldEmit(evacuationStateKey(maasMachine)+"|unmanaged", signature, 10*time.Minute) {
		log.Info("Unmanaged VMs block evacuation", "host", hostSystemID, "opID", opID,
			"count", len(unmanaged), "detail", message)
		if r.Recorder != nil {
			r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, UnmanagedVMsBlockingEvacuationEvent,
				"%s", message)
		}
	}
	return true
}

// setEvacuationCheckFailed records a failed gate/session check on the machine.
func (r *HMCMaintenanceReconciler) setEvacuationCheckFailed(
	ctx context.Context,
	maasMachine *infrav1beta1.MaasMachine,
	log logr.Logger,
	cause error,
) {
	if cause == nil {
		return
	}
	message := fmt.Sprintf("evacuation check failed: %v", cause)
	if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse,
		infrav1beta1.HostEvacuationCheckFailedReason, clusterv1.ConditionSeverityWarning, message); err != nil {
		log.Error(err, "failed to set HostEvacuationReady condition")
	}
}

func (r *HMCMaintenanceReconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager, options controller.Options) error {
	recover := true
	options.RecoverPanic = &recover

	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorderFor("hmc-controller")
	}

	if r.GenericEventChannel == nil {
		r.GenericEventChannel = make(chan event.GenericEvent)
	}

	c, err := ctrl.NewControllerManagedBy(mgr).
		Named("hmc").
		For(&infrav1beta1.MaasMachine{}).
		Watches(
			&corev1.ConfigMap{},
			handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
				if obj.GetName() == maint.SessionCMName {
					return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()}}}
				}
				return nil
			}),
		).
		WithOptions(options).
		Build(r)
	if err != nil {
		return err
	}

	if err := c.Watch(
		source.Channel(r.GenericEventChannel, &handler.EnqueueRequestForObject{}),
	); err != nil {
		return err
	}

	return err
}
