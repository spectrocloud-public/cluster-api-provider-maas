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
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8suuid "k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/tools/record"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util"
	capiConditions "sigs.k8s.io/cluster-api/util/conditions"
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

// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machines,verbs=get;list;watch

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

	// newTagService builds the tag service for a namespace. Tests override it to
	// exercise the out-of-service host path without a MAAS server; nil uses the real client.
	newTagService func(namespace string) (maint.TagService, error)
	// newHostReader reads a host's MAAS record for a namespace. Tests override it;
	// nil uses the real client.
	newHostReader func(namespace string) (hostReader, error)

	// OutOfServiceHostLXDProbe decides the out-of-service host LXD signal from a live MAAS vm-host
	// refresh (which contacts the host's LXD API) instead of cached power states.
	OutOfServiceHostLXDProbe bool
	// lxdProbe is the test seam for the reachability probe; nil uses the real one.
	lxdProbe func(ctx context.Context, namespace, systemID string) (bool, error)

	// OutOfServiceHostVerdictDisabled is the kill switch: the verdict is not published.
	// Gates still run and are recorded (dry run), and a host that would have been
	// declared out of service is held pending rather than released. Existing verdict state is
	// left for the operator to retire through the runbook.
	OutOfServiceHostVerdictDisabled bool

	// outOfServiceHostPolicy loads the policy. Tests override it; nil reads the ConfigMap.
	outOfServiceHostPolicy func(ctx context.Context, namespace string) (maint.OutOfServiceHostPolicy, []string)

	// OutOfServiceHostBMCProbe adds the out-of-band signals to the out-of-service host verdict:
	// the host's BMC must not answer a power query, and another host's BMC must,
	// so a management-network outage is not read as one host being down. It only
	// adds required conditions, so enabling it can only withhold verdicts.
	OutOfServiceHostBMCProbe bool
	// bmcProbe is the test seam for the power query; nil uses the real one.
	bmcProbe func(ctx context.Context, namespace, systemID string) (bmcState, error)
	// peerLXDProbe is the test seam for the live peer LXD check; nil queries one
	// VM of the peer through MAAS.
	peerLXDProbe PeerLXDProbe

	// Evacuation lifecycle. Zero values fall back to DefaultHMCConfig.
	EvacuationTimeout           time.Duration
	UnhealthyNoScheduleAfter    time.Duration
	OutOfServiceHostGracePeriod time.Duration
	// outOfServiceHostEvalInterval is the minimum spacing between out-of-service host evaluations
	// of one host. Zero uses the check interval; negative disables the throttle
	// (tests that evaluate back to back).
	outOfServiceHostEvalInterval time.Duration
	// outOfServiceHostProbeBudget overrides maint.OutOfServiceHostProbeBudget in tests.
	outOfServiceHostProbeBudget time.Duration
	// OutOfServiceHostMinSamples and OutOfServiceHostOffSamples are test seams; zero uses the
	// fixed defaults.
	OutOfServiceHostMinSamples int
	OutOfServiceHostOffSamples int

	// evacuationState deduplicates the requeue log and EvacuationBlocked event:
	// one line/event per distinct VM set, not one every 10s.
	evacuationState evacuationStateTracker

	rackMu      sync.Mutex
	rackHost    string
	rackChecked time.Time
	rackOK      bool
	rackErr     error

	bmcGuardMu      sync.Mutex
	bmcGuardHost    string
	bmcGuardChecked time.Time
	bmcGuardOK      bool
	bmcGuardErr     error
}

// OutOfServiceHostVerdictAnnotation excludes one host from the out-of-service host verdict when set
// to "disabled": the gates are not evaluated and normal deletion proceeds.
const OutOfServiceHostVerdictAnnotation = "maas.lxd.io/out-of-service-host-verdict"

// OutOfServiceHostEvaluationAnnotation records the last out-of-service host evaluation: each gate's
// result and the outcome. Written on every evaluation, so a customer can see why a
// verdict was or was not published without reading controller logs.
const OutOfServiceHostEvaluationAnnotation = "maas.lxd.io/out-of-service-host-evaluation"

// EvacuationCompletedAnnotation marks a MaasMachine that has already completed
// host evacuation. When present, the controller will not re-add the evacuation
// finalizer or re-start a maintenance session.
const EvacuationCompletedAnnotation = "maas.lxd.io/evacuation-completed"

// HMC events introduced by S3.
const (
	StaleSessionClosedEvent      = "StaleSessionClosed"
	EvacuationTimedOutEvent      = "EvacuationTimedOut"
	SkipEvacuationRequestedEvent = "SkipEvacuationRequested"
	HostOutOfServiceEvent        = "HostOutOfService"
	// OutOfServiceHostVerdictWithheldEvent: a check stopped the verdict after the node
	// and LXD evidence already pointed to an out-of-service host.
	OutOfServiceHostVerdictWithheldEvent = "OutOfServiceHostVerdictWithheld"
	// OutOfServiceHostPolicyIgnoredFieldsEvent: the policy has unknown or invalid keys.
	OutOfServiceHostPolicyIgnoredFieldsEvent = "OutOfServiceHostPolicyIgnoredFields"
	HostUnhealthyNoScheduleEvent             = "HostUnhealthyNoSchedule"
)

const (
	// HostOutOfServiceAnnotation records the out-of-service host opID on the host MaasMachine.
	HostOutOfServiceAnnotation = "maas.lxd.io/host-out-of-service"
	// HostOutOfServiceSinceAnnotation starts the out-of-service host grace period.
	HostOutOfServiceSinceAnnotation = "maas.lxd.io/host-out-of-service-since"
	// NoScheduleUnhealthyAnnotation records that HMC added noschedule because
	// the node was unhealthy.
	NoScheduleUnhealthyAnnotation = "maas.lxd.io/noschedule-unhealthy"
	// NoScheduleUnhealthyOwnedAnnotation records that HMC actually added the tag:
	// "pending" is written before the MAAS write and "true" after it, so a failed
	// annotation patch or a restart between the two writes keeps ownership.
	NoScheduleUnhealthyOwnedAnnotation = "maas.lxd.io/noschedule-unhealthy-owned"
	noScheduleOwnedPending             = "pending"
	noScheduleOwnedTrue                = "true"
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
		if request.Name == maint.OutOfServiceHostPolicyConfigMap {
			return r.reconcileOutOfServiceHostPolicy(ctx, &configMap)
		}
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
		noscheduleResult, noscheduleErr := r.reconcileUnhealthyNoSchedule(ctx, maasMachine, &capiMachine, log)
		if noscheduleErr != nil {
			return ctrl.Result{RequeueAfter: interval}, noscheduleErr
		}
		return noscheduleResult, nil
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

	// Out-of-service host verdict. An out-of-service host gets its own opID and never takes or
	// completes the shared maintenance session.
	outOfService, pendingVerdict, outOfServiceOpID, outOfServiceSince, err := r.evaluateOutOfServiceHost(ctx, maasMachine, &capiMachine, hmcService, hostSystemID, log)
	if err != nil {
		log.Error(err, "failed to evaluate out-of-service host verdict")
		r.setEvacuationCheckFailed(ctx, maasMachine, log, err)
		return ctrl.Result{RequeueAfter: interval}, err
	}
	if pendingVerdict {
		switch pendingVerdictRoute(maasMachine) {
		case pendingSkipOutOfService:
			// The verdict was published before and is pending again (a tag retry
			// or a dry run turned on). Skip through the out-of-service path so the
			// host keeps its retirement state and is not released normally.
			opID := maasMachine.Annotations[HostOutOfServiceAnnotation]
			log.Info("Skip-evacuation requested while the out-of-service verdict is pending", "host", hostSystemID, "opID", opID)
			return r.reconcileOutOfServiceHost(ctx, maasMachine, hmcService, hostSystemID, opID, outOfServiceSince, log)
		case pendingSkipNormal:
			// No verdict was ever published: the operator's skip runs the normal
			// skip path below instead of waiting on a verdict that may never mature.
			log.Info("Skip-evacuation requested while the out-of-service verdict is pending; using the normal skip path", "host", hostSystemID)
		default:
			log.Info("Out-of-service host verdict pending; not acquiring a session", "host", hostSystemID)
			return ctrl.Result{RequeueAfter: interval}, nil
		}
	}
	if outOfService {
		if err := r.releaseSessionForOutOfServiceVerdict(ctx, maasMachine.Namespace, hostSystemID, log); err != nil {
			return ctrl.Result{RequeueAfter: interval}, err
		}
		return r.reconcileOutOfServiceHost(ctx, maasMachine, hmcService, hostSystemID, outOfServiceOpID, outOfServiceSince, log)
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
		if err := r.completeEvacuation(ctx, maasMachine, hmcService, hostSystemID, st.OpID, true, false, log); err != nil {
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
			msg := evacuationTimedOutMessage(st.OpID, "", r.evacuationTimeout(), vms, maasMachine)
			if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse,
				infrav1beta1.HostEvacuationTimedOutReason, clusterv1.ConditionSeverityWarning, msg); err != nil {
				log.Error(err, "failed to set HostEvacuationReady condition")
			}
			if r.evacuationState.shouldEmit(evacuationStateKey(maasMachine)+"|timeout-event", st.OpID, evacuationHaltNoticeInterval) && r.Recorder != nil {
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

	if err := r.completeEvacuation(ctx, maasMachine, hmcService, hostSystemID, st.OpID, false, false, log); err != nil {
		log.Error(err, "failed to complete evacuation")
		return ctrl.Result{RequeueAfter: interval}, err
	}
	return ctrl.Result{}, nil
}

// outOfServiceHostEvaluation is the record written to OutOfServiceHostEvaluationAnnotation.
type outOfServiceHostEvaluation struct {
	Node          string `json:"node,omitempty"`
	LXD           string `json:"lxd,omitempty"`
	BMC           string `json:"bmc,omitempty"`
	BMCGuard      string `json:"bmcGuard,omitempty"`
	RackGuard     string `json:"rackGuard,omitempty"`
	PowerType     string `json:"powerType,omitempty"`
	Since         string `json:"since,omitempty"`
	Outcome       string `json:"outcome,omitempty"`
	BMCOffSamples int    `json:"bmcOffSamples,omitempty"`
	GraceSamples  int    `json:"graceSamples,omitempty"`
	// At is when this evaluation ran. It throttles re-evaluation: writing the
	// record re-enqueues the host, and samples must be at least one check
	// interval apart rather than back-to-back reconciles.
	At string `json:"at,omitempty"`
}

// outOfServiceHostPolicyFor loads the effective policy, falling back to code defaults on any
// read or parse failure. Invalid fields are reported once an hour per host.
func (r *HMCMaintenanceReconciler) outOfServiceHostPolicyFor(ctx context.Context, namespace string, maasMachine *infrav1beta1.MaasMachine, log logr.Logger) maint.OutOfServiceHostPolicy {
	policy, warns := r.loadOutOfServiceHostPolicy(ctx, namespace)
	if len(warns) > 0 {
		signature := strings.Join(warns, "; ")
		if r.evacuationState.shouldEmit(evacuationStateKey(maasMachine)+"|out-of-service-host-policy", signature, time.Hour) {
			log.Info("Out-of-service host policy: invalid or unknown fields use their defaults", "warnings", signature)
			if r.Recorder != nil {
				r.Recorder.Event(maasMachine, corev1.EventTypeWarning, OutOfServiceHostPolicyIgnoredFieldsEvent,
					outOfServiceHostPolicyIgnoredMessage(namespace, signature))
			}
		}
	}
	return policy
}

func (r *HMCMaintenanceReconciler) loadOutOfServiceHostPolicy(ctx context.Context, namespace string) (maint.OutOfServiceHostPolicy, []string) {
	if r.outOfServiceHostPolicy != nil {
		return r.outOfServiceHostPolicy(ctx, namespace)
	}
	return maint.LoadOutOfServiceHostPolicy(ctx, r.Client, namespace)
}

// outOfServiceHostPolicyIgnoredMessage is the OutOfServiceHostPolicyIgnoredFields text.
// Palette shows only the message, so it names the source and the fix.
func outOfServiceHostPolicyIgnoredMessage(namespace, signature string) string {
	return fmt.Sprintf("Out-of-service host policy (cluster.outOfServiceHostPolicy, ConfigMap %s/%s): ignored: %s. Unknown or invalid keys use their defaults; clamped keys use the stated limit.",
		namespace, maint.OutOfServiceHostPolicyConfigMap, signature)
}

// reconcileOutOfServiceHostPolicy reports an invalid policy as soon as the ConfigMap
// is written (and once at controller start, from the initial list), instead of only
// when a host is next evaluated, which may be during a real host failure (PCP-8363).
// The event goes on the namespace's MaasCluster, or on the ConfigMap if there is none.
func (r *HMCMaintenanceReconciler) reconcileOutOfServiceHostPolicy(ctx context.Context, cm *corev1.ConfigMap) (ctrl.Result, error) {
	key := cm.Namespace + "|out-of-service-host-policy-configmap"
	_, warns := r.loadOutOfServiceHostPolicy(ctx, cm.Namespace)
	if len(warns) == 0 {
		// Valid again: a later mistake with the same text is reported at once.
		r.evacuationState.forget(key)
		return ctrl.Result{}, nil
	}
	signature := strings.Join(warns, "; ")
	if !r.evacuationState.shouldEmit(key, signature, time.Hour) {
		return ctrl.Result{}, nil
	}
	r.Log.Info("Out-of-service host policy: invalid or unknown fields use their defaults",
		"namespace", cm.Namespace, "warnings", signature)
	if r.Recorder == nil {
		return ctrl.Result{}, nil
	}
	clusters := &infrav1beta1.MaasClusterList{}
	if err := r.List(ctx, clusters, client.InNamespace(cm.Namespace)); err != nil {
		// Forget the signature so the retry reports it.
		r.evacuationState.forget(key)
		return ctrl.Result{}, err
	}
	msg := outOfServiceHostPolicyIgnoredMessage(cm.Namespace, signature)
	if len(clusters.Items) == 0 {
		r.Recorder.Event(cm, corev1.EventTypeWarning, OutOfServiceHostPolicyIgnoredFieldsEvent, msg)
		return ctrl.Result{}, nil
	}
	for i := range clusters.Items {
		r.Recorder.Event(&clusters.Items[i], corev1.EventTypeWarning, OutOfServiceHostPolicyIgnoredFieldsEvent, msg)
	}
	return ctrl.Result{}, nil
}

// guardOptionsFor builds the guard peer set from the policy and the host's placement.
func guardOptionsFor(scope string, maasMachine *infrav1beta1.MaasMachine) GuardOptions {
	opts := GuardOptions{Scope: scope, MinPeers: maint.OutOfServiceHostGuardMinPeers, MaxPeers: maint.OutOfServiceHostGuardMaxPeers}
	if maasMachine.Spec.FailureDomain != nil {
		opts.Zone = *maasMachine.Spec.FailureDomain
	}
	if maasMachine.Spec.ResourcePool != nil {
		opts.Pool = *maasMachine.Spec.ResourcePool
	}
	// Without placement information there is nothing to scope by.
	if (opts.Scope == "zone" && opts.Zone == "") || (opts.Scope == "pool" && opts.Pool == "") {
		opts.Scope = "any"
	}
	return opts
}

// peerScopeText describes where peers were looked up, for user-facing messages.
func peerScopeText(opts GuardOptions) string {
	switch {
	case opts.Scope == "pool" && opts.Pool != "":
		return "resource pool " + opts.Pool
	case opts.Scope == "zone" && opts.Zone != "":
		return "zone " + opts.Zone
	default:
		return "any pool or zone"
	}
}

// emitVerdictWithheld tells the user that a check stopped a verdict the node and
// LXD evidence pointed to. Only for publishing mode: a dry run reports through the
// evaluation record. Palette shows the message but neither the reason nor the
// object, so the message names the host, the machine, the cause and the fix. It
// is sent at most once an hour per host and cause.
func (r *HMCMaintenanceReconciler) emitVerdictWithheld(maasMachine *infrav1beta1.MaasMachine, hostSystemID string,
	verdictEnabled bool, nodeReason, lxdNote, cause, fix string) {
	if !verdictEnabled || r.Recorder == nil {
		return
	}
	if !r.evacuationState.shouldEmit(evacuationStateKey(maasMachine)+"|out-of-service-host-withheld", cause, time.Hour) {
		return
	}
	r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, OutOfServiceHostVerdictWithheldEvent,
		"Out-of-service host verdict withheld for host %s (MaasMachine %s): the node is not healthy (NodeHealthy reason %q) and %s, but %s. The verdict is not published and the normal release path runs. %s",
		hostSystemID, maasMachine.Name, nodeReason, lxdNote, cause, fix)
}

// previousEvaluation returns the record written by the last evaluation, if any.
func previousEvaluation(maasMachine *infrav1beta1.MaasMachine) outOfServiceHostEvaluation {
	var prev outOfServiceHostEvaluation
	if maasMachine.Annotations == nil {
		return prev
	}
	_ = json.Unmarshal([]byte(maasMachine.Annotations[OutOfServiceHostEvaluationAnnotation]), &prev)
	return prev
}

// previousEvaluationSince returns the grace clock recorded by an earlier dry-run
// evaluation, if any.
func previousEvaluationSince(maasMachine *infrav1beta1.MaasMachine) string {
	return previousEvaluation(maasMachine).Since
}

// recordOutOfServiceHostEvaluation writes the gate results of this evaluation. It is
// best-effort and skips the write when nothing changed, so it cannot loop.
func (r *HMCMaintenanceReconciler) recordOutOfServiceHostEvaluation(ctx context.Context, maasMachine *infrav1beta1.MaasMachine, eval *outOfServiceHostEvaluation, log logr.Logger) {
	raw, err := json.Marshal(eval)
	if err != nil {
		return
	}
	if maasMachine.Annotations != nil && maasMachine.Annotations[OutOfServiceHostEvaluationAnnotation] == string(raw) {
		return
	}
	// Patch a copy: the API response must not replace the in-memory object, whose
	// status may still hold changes that are being written by this same reconcile.
	patched := maasMachine.DeepCopy()
	if patched.Annotations == nil {
		patched.Annotations = map[string]string{}
	}
	patched.Annotations[OutOfServiceHostEvaluationAnnotation] = string(raw)
	if err := r.Patch(ctx, patched, client.MergeFrom(maasMachine)); err != nil {
		log.V(1).Info("failed to record out-of-service host evaluation", "error", err.Error())
		return
	}
	// Keep the in-memory object in sync without letting the API response replace it.
	if maasMachine.Annotations == nil {
		maasMachine.Annotations = map[string]string{}
	}
	maasMachine.Annotations[OutOfServiceHostEvaluationAnnotation] = string(raw)
}

func (r *HMCMaintenanceReconciler) evaluateOutOfServiceHost(
	ctx context.Context,
	maasMachine *infrav1beta1.MaasMachine,
	machine *clusterv1.Machine,
	hmcService *HostMaintenanceService,
	hostSystemID string,
	log logr.Logger,
) (outOfService bool, pending bool, opID string, since time.Time, err error) {
	if strings.EqualFold(maasMachine.Annotations[OutOfServiceHostVerdictAnnotation], "disabled") {
		// Per-host opt-out: the gates are not evaluated at all.
		return false, false, "", time.Time{}, nil
	}

	// The publication switches are read before the throttle, so a cached publish
	// is never reused after dryRun or the kill switch has been turned on.
	policy := r.outOfServiceHostPolicyFor(ctx, maasMachine.Namespace, maasMachine, log)
	verdictEnabled := !policy.DryRun && !r.OutOfServiceHostVerdictDisabled

	// Throttle: an evaluation younger than one check interval is not repeated.
	// Without this, the record write re-enqueues the host at once, back-to-back
	// reconciles count as consecutive samples, and a published host is probed
	// (a MAAS vm-host refresh against the out-of-service host) every few seconds.
	if prev := previousEvaluation(maasMachine); prev.At != "" {
		if at, perr := time.Parse(time.RFC3339, prev.At); perr == nil && time.Since(at) < r.outOfServiceHostEvalEvery() {
			switch {
			case strings.HasPrefix(prev.Outcome, "pending") || strings.HasPrefix(prev.Outcome, "would-publish") || strings.HasPrefix(prev.Outcome, "held"):
				var prevSince time.Time
				if prev.Since != "" {
					prevSince, _ = time.Parse(time.RFC3339, prev.Since)
				}
				return false, true, "", prevSince, nil
			case prev.Outcome == "publish" && verdictEnabled && maasMachine.Annotations[HostOutOfServiceAnnotation] != "":
				// Stay on the out-of-service host path until the next interval re-checks
				// whether the verdict still holds.
				var outOfServiceSince time.Time
				if raw := maasMachine.Annotations[HostOutOfServiceSinceAnnotation]; raw != "" {
					outOfServiceSince, _ = time.Parse(time.RFC3339, raw)
				}
				return true, false, maasMachine.Annotations[HostOutOfServiceAnnotation], outOfServiceSince, nil
			case strings.HasPrefix(prev.Outcome, "clear") &&
				maasMachine.Annotations[HostOutOfServiceAnnotation] == "" &&
				maasMachine.Annotations[HostOutOfServiceSinceAnnotation] == "":
				// A completed clear is reused for one interval, so a normal deletion
				// or a BMC answering "on" is not probed again on every re-enqueue. A
				// clear whose tag cleanup failed leaves the annotations set and is
				// retried.
				return false, false, "", time.Time{}, nil
			}
		}
	}

	// With publication disabled, existing verdict state (a published verdict or
	// its grace clock) is neither published nor cleared: the evaluation is a
	// dry run. The operator retires it through the runbook.
	holdExisting := !verdictEnabled && maasMachine.Annotations != nil &&
		(maasMachine.Annotations[HostOutOfServiceAnnotation] != "" || maasMachine.Annotations[HostOutOfServiceSinceAnnotation] != "")
	eval := &outOfServiceHostEvaluation{At: time.Now().UTC().Format(time.RFC3339)}
	defer func() { r.recordOutOfServiceHostEvaluation(ctx, maasMachine, eval, log) }()
	// MAAS probes share one budget per pass; Kubernetes writes keep ctx.
	probeCtx, cancelProbes := context.WithTimeout(ctx, r.outOfServiceHostProbeBudgetOrDefault())
	defer cancelProbes()

	// A Machine whose Node never joined is still provisioning (or failed to): it
	// has no workloads to fence, so the normal release path applies. Once a
	// verdict has started (since or published) it is never cleared this way.
	verdictStarted := maasMachine.Annotations[HostOutOfServiceAnnotation] != "" ||
		maasMachine.Annotations[HostOutOfServiceSinceAnnotation] != ""
	if !machineHasNode(machine) && !verdictStarted {
		eval.Node = "n/a"
		eval.Outcome = "clear: node never joined"
		return r.clearOrHold(ctx, maasMachine, hostSystemID, log, "node never joined", holdExisting, eval)
	}

	nodeUnreachable, nodeApplicable, nodeReason := nodeUnreachableVerdict(machine)
	if nodeApplicable && !nodeUnreachable {
		eval.Node = "fail"
		eval.Outcome = "clear: node healthy"
		return r.clearOrHold(ctx, maasMachine, hostSystemID, log, "node healthy", holdExisting, eval)
	}
	if nodeApplicable {
		eval.Node = "pass"
	} else {
		// The Machine controller owns NodeHealthy (MHC only mirrors it), so a missing
		// condition is silence, not evidence either way. Hold the verdict until
		// the condition exists instead of skipping the gate.
		eval.Node = "unknown"
		eval.Outcome = "pending: node condition missing"
		return false, true, "", time.Time{}, nil
	}

	vms, err := hmcService.ListHostVMs(hostSystemID)
	if err != nil {
		eval.Outcome = "pending: list host VMs"
		return false, true, "", time.Time{}, err
	}
	// The LXD side of the verdict. The default reads cached VM power states, which
	// MAAS does not refresh while the host is unreachable. With the probe enabled,
	// ask MAAS to contact the host's LXD API instead: a reachable API is positive
	// evidence that the host is alive, and an unreachable one is the condition a
	// out-of-service verdict is for.
	lxdUnreachable := lxdUnreachableSignal(vms)
	// The live probe is chosen by the policy (default cached) or forced on by the
	// flag. The cached signal is not refreshed while the host is unreachable, so a
	// verdict on it alone is weaker evidence.
	useLXDProbe := policy.LXD.Enable && (r.OutOfServiceHostLXDProbe || policy.LXD.HealthCheckMethod == maint.LXDCheckRefreshHost)
	if !policy.LXD.Enable {
		eval.LXD = "disabled"
	} else if useLXDProbe {
		reachable, perr := r.lxdReachable(probeCtx, maasMachine.Namespace, hostSystemID, maint.OutOfServiceHostLXDTimeout, maint.OutOfServiceHostUnavailableHTTPStatuses)
		if perr != nil {
			eval.LXD = "unknown"
			eval.Outcome = "pending: LXD probe unknown"
			return false, true, "", time.Time{}, perr
		}
		lxdUnreachable = !reachable
		if reachable {
			eval.LXD = "pass"
		} else {
			eval.LXD = "fail"
		}
		log.Info("Out-of-service host LXD reachability probe", "host", hostSystemID, "reachable", reachable)
	} else if lxdUnreachable {
		eval.LXD = "fail (cached)"
	} else {
		eval.LXD = "pass (cached)"
	}

	// Local evidence first: if this host's VMs are visibly on/off again, the
	// verdict is invalid regardless of what the other hosts report, and an
	// unrelated rack-guard read failure must not preserve it.
	if policy.LXD.Enable {
		if !lxdUnreachable {
			eval.Outcome = "clear: LXD reachable"
			return r.clearOrHold(ctx, maasMachine, hostSystemID, log, "LXD signal not met", holdExisting, eval)
		}
	} else {
		eval.LXD = "disabled"
	}

	lxdNote := "LXD unreachable"
	if !policy.LXD.Enable {
		lxdNote = "the LXD check is disabled"
	}

	bmcEvidence := ""
	// The flag forces the BMC gate on; the policy may turn it off.
	bmcGate := r.OutOfServiceHostBMCProbe || policy.BMC.Enable
	if bmcGate {
		host, herr := hmcService.HostDetails(hostSystemID)
		if herr != nil {
			eval.Outcome = "pending: host details"
			return false, true, "", time.Time{}, herr
		}
		powerType := strings.ToLower(strings.TrimSpace(host.PowerType))
		eval.PowerType = powerType
		if !maint.QueryablePowerType(powerType) {
			// The driver cannot answer a power query (for example manual or webhook),
			// so there is no BMC evidence for this host; decide on the other checks.
			// Its errors must never be read as an unreachable BMC.
			eval.BMC = "not-applicable (skipped)"
			bmcEvidence = fmt.Sprintf("BMC not available for power type %q (skipped)", powerType)
			log.Info("Out-of-service host BMC check skipped: power type has no power query; set bmc.enable: false to stop querying",
				"host", hostSystemID, "powerType", powerType)
		} else {
			state, perr := r.bmcState(probeCtx, maasMachine.Namespace, hostSystemID, maint.OutOfServiceHostOwnBMCTimeout, maint.OutOfServiceHostUnavailableHTTPStatuses)
			// A dead BMC or a host without power never gets a 500/503: MAAS keeps
			// retrying the power controller until our timeout fires or it gives up
			// with 504. For the host itself that is an unreachable BMC, which still
			// needs another host's BMC to answer before it counts.
			bmcNoAnswer := errors.Is(perr, errBMCNoAnswer)
			if bmcNoAnswer {
				log.Info("Out-of-service host BMC did not answer; treating it as unreachable", "host", hostSystemID, "reason", perr.Error())
				state, perr = bmcUnreachable, nil
			}
			if perr != nil {
				// Unknown: nothing proven about the host, keep it pending.
				eval.BMC = "unknown"
				eval.Outcome = "pending: BMC unknown"
				return false, true, "", time.Time{}, perr
			}
			eval.BMC = state.String()
			switch state {
			case bmcOn:
				// With the BMC check on, its answer is taken as-is: powered on means the
				// host is alive and its OS or LXD is what is broken, so the normal
				// release path runs. A site where out-of-service hosts still report "on" sees this
				// in a dry run and sets bmc.enable: false. Log it: the withheld verdict
				// is otherwise only visible as an absence.
				log.Info("Out-of-service host BMC probe", "host", hostSystemID, "state", state.String(), "verdict", "withheld",
					"hint", "if this host is down even though its BMC reports on, set bmc.enable: false")
				eval.Outcome = "clear: BMC reports on"
				r.emitVerdictWithheld(maasMachine, hostSystemID, verdictEnabled, nodeReason, lxdNote,
					"the BMC reports the host powered on",
					"If this host is down even though its BMC reports on, set cluster.outOfServiceHostPolicy.bmc.enable: false in the Kubernetes pack values.")
				return r.clearOrHold(ctx, maasMachine, hostSystemID, log, "BMC reports the host powered on", holdExisting, eval)
			case bmcOff:
				// The power controller answered "off": the host is not running. That is
				// out-of-service host evidence, and because it answered, the management path is
				// healthy, so no separate BMC guard is needed. A self-rebooting chassis
				// can answer "off" briefly, so require consecutive samples.
				offSamples := 1
				if prev := previousEvaluation(maasMachine); prev.BMC == "off" {
					offSamples = prev.BMCOffSamples + 1
				}
				// Cap the counter once satisfied so unchanged evidence keeps the
				// record stable.
				if offSamples > r.outOfServiceHostOffSamples() {
					offSamples = r.outOfServiceHostOffSamples()
				}
				eval.BMCOffSamples = offSamples
				if offSamples < r.outOfServiceHostOffSamples() {
					eval.Outcome = "pending: BMC off samples"
					log.Info("Out-of-service host BMC reports off; waiting for consecutive samples",
						"host", hostSystemID, "samples", offSamples, "required", r.outOfServiceHostOffSamples())
					return false, true, "", time.Time{}, nil
				}
				bmcEvidence = "BMC reports off"
				log.Info("Out-of-service host BMC probe", "host", hostSystemID, "state", state.String(), "samples", offSamples)
			case bmcUnreachable:
				// The power controller did not answer. A management-network outage would
				// look the same, so require another host's BMC to answer.
				var guardOK bool
				var guardErr error
				// The peer BMC check is part of the BMC check: an unreachable BMC only
				// counts when another host's BMC answers.
				// It runs whether the policy or the flag turned the BMC check on.
				guardOK, guardErr = r.bmcGuard(probeCtx, maasMachine, hostSystemID, maint.OutOfServiceHostBMCTimeout, maint.OutOfServiceHostUnavailableHTTPStatuses,
					guardOptionsFor(policy.ComparePeersIn, maasMachine), maint.OutOfServiceHostGuardCacheTTL)
				if guardErr != nil {
					// A management-network read failure is unknown: keep the grace clock.
					eval.BMCGuard = "unknown"
					eval.Outcome = "pending: BMC guard unknown"
					return false, true, "", time.Time{}, guardErr
				}
				if !guardOK {
					eval.BMCGuard = "fail"
					eval.Outcome = "clear: BMC guard not met"
					r.emitVerdictWithheld(maasMachine, hostSystemID, verdictEnabled, nodeReason, lxdNote,
						"its BMC is unreachable and no other host's BMC in "+peerScopeText(guardOptionsFor(policy.ComparePeersIn, maasMachine))+
							" answered, so the management network may be down",
						"If the other hosts are in another pool or zone, set cluster.outOfServiceHostPolicy.comparePeersIn: any in the Kubernetes pack values.")
					return r.clearOrHold(ctx, maasMachine, hostSystemID, log, "BMC guard not met", holdExisting, eval)
				}
				eval.BMCGuard = "pass"
				bmcEvidence = "BMC unreachable while another host's BMC answered"
				if bmcNoAnswer {
					bmcEvidence = "BMC did not answer while another host's BMC answered"
				}
				log.Info("Out-of-service host BMC probe", "host", hostSystemID, "state", state.String(), "guard", true)
			default:
				eval.Outcome = "pending: unexpected BMC state"
				return false, true, "", time.Time{}, fmt.Errorf("unexpected BMC state %s", state)
			}
		}
	}

	if policy.LXD.PeerLXD {
		opts := guardOptionsFor(policy.ComparePeersIn, maasMachine)
		guardOK, guardErr := r.rackGuard(probeCtx, hmcService, maasMachine.Namespace, hostSystemID, opts, maint.OutOfServiceHostGuardCacheTTL)
		if guardErr != nil {
			// A read failure is unknown: keep the grace clock and retry.
			eval.RackGuard = "unknown"
			eval.Outcome = "pending: rack guard unknown"
			return false, true, "", time.Time{}, guardErr
		}
		if !guardOK {
			eval.RackGuard = "fail"
			eval.Outcome = "clear: rack guard not met"
			r.emitVerdictWithheld(maasMachine, hostSystemID, verdictEnabled, nodeReason, lxdNote,
				"no other host's LXD in "+peerScopeText(opts)+
					" answered, which looks like a site-wide LXD or rack outage rather than one out-of-service host",
				"For a single-host site, set cluster.outOfServiceHostPolicy.lxd.peerLxd: false in the Kubernetes pack values.")
			return r.clearOrHold(ctx, maasMachine, hostSystemID, log, "rack guard not met", holdExisting, eval)
		}
		eval.RackGuard = "pass"
	} else {
		eval.RackGuard = "disabled"
	}

	rawSince := ""
	if maasMachine.Annotations != nil {
		rawSince = maasMachine.Annotations[HostOutOfServiceSinceAnnotation]
		opID = maasMachine.Annotations[HostOutOfServiceAnnotation]
	}
	if rawSince == "" && !verdictEnabled {
		// A dry run does not persist the grace clock on the host, so carry it in the
		// evaluation record instead. Enabling the verdict later starts a fresh clock.
		rawSince = previousEvaluationSince(maasMachine)
	}
	now := time.Now().UTC()
	since = now
	if rawSince != "" {
		if t, err := time.Parse(time.RFC3339, rawSince); err == nil {
			since = t
		}
	} else if verdictEnabled {
		// Dry runs must stay read-only: only an enforcing verdict persists the clock.
		if err := r.setAnnotation(ctx, maasMachine, HostOutOfServiceSinceAnnotation, now.Format(time.RFC3339)); err != nil {
			return false, true, "", time.Time{}, err
		}
	}
	eval.Since = since.UTC().Format(time.RFC3339)
	samples := 1
	if prev := previousEvaluation(maasMachine); prev.Since == eval.Since &&
		(prev.Outcome == "pending: grace" || prev.Outcome == "publish" || strings.HasPrefix(prev.Outcome, "would-publish")) {
		samples = prev.GraceSamples + 1
	}
	if samples > r.outOfServiceHostMinSamples() {
		samples = r.outOfServiceHostMinSamples()
	}
	eval.GraceSamples = samples
	if time.Since(since) < r.outOfServiceHostGracePeriod(policy) || samples < r.outOfServiceHostMinSamples() {
		log.Info("Out-of-service host signals present; waiting for grace period",
			"host", hostSystemID, "nodeReason", nodeReason, "since", since, "samples", samples, "required", r.outOfServiceHostMinSamples())
		eval.Outcome = "pending: grace"
		return false, true, "", since, nil
	}

	if !verdictEnabled {
		// All gates passed, but publication is disabled. Hold the host instead of
		// letting the delete path release it: the verdict would have kept it.
		eval.Outcome = "would-publish (disabled)"
		log.Info("Out-of-service host verdict suppressed: verdict disabled", "host", hostSystemID, "nodeReason", nodeReason, "since", since)
		return false, true, "", since, nil
	}

	if opID == "" {
		opID = string(k8suuid.NewUUID())
		if err := r.setAnnotation(ctx, maasMachine, HostOutOfServiceAnnotation, opID); err != nil {
			return false, true, "", since, err
		}
	}

	// The verdict is recorded as published only after every tag is on the host,
	// so a cached publish never skips a missing tag. Until then it stays pending
	// and the next pass retries the writes with the same opID.
	eval.Outcome = "pending: publish tags"
	tags, err := r.tags(maasMachine.Namespace)
	if err != nil {
		return false, true, opID, since, err
	}
	// The out-of-service tag goes on first, so VEC sees it before the
	// maintenance and op tags make the host look like a live evacuation.
	if err := tags.EnsureTagInInventory(maint.TagHostOutOfService); err != nil {
		return false, true, opID, since, err
	}
	if err := tags.AddTagToHost(hostSystemID, maint.TagHostOutOfService); err != nil {
		return false, true, opID, since, err
	}
	if err := maint.EnsureHostMaintenanceTags(tags, hostSystemID, opID); err != nil {
		return false, true, opID, since, err
	}
	eval.Outcome = "publish"

	var heldFor time.Duration
	if !since.IsZero() {
		heldFor = time.Since(since)
	}
	evidence := outOfServiceHostEvidence(policy, useLXDProbe, bmcGate, bmcEvidence, heldFor)
	// The HostOutOfService condition is written by reconcileOutOfServiceHost only, so a blocked
	// out-of-service host gets one stable condition per reconcile instead of two writes
	// that each re-enqueue it.
	if r.evacuationState.changed(evacuationStateKey(maasMachine)+"|hostoutofservice", opID) {
		log.Info("Out-of-service host verdict published", "host", hostSystemID, "opID", opID, "nodeReason", nodeReason, "evidence", evidence)
		if r.Recorder != nil {
			r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, HostOutOfServiceEvent,
				"Host %s (MaasMachine %s) is out of service (opID %s): node not healthy (reason %s), %s; it is not released through the normal path and is retired when its evacuation completes",
				hostSystemID, maasMachine.Name, opID, nodeReason, evidence)
		}
	}
	return true, false, opID, since, nil
}

// outOfServiceHostEvidence lists what the published verdict rests on, so the event says
// which checks ran and what they found instead of a fixed phrase: a disabled LXD
// or peer check must not read as "LXD unreachable" or "rack guard ok", and a
// verdict without BMC evidence must say so.
func outOfServiceHostEvidence(policy maint.OutOfServiceHostPolicy, lxdProbed, bmcChecked bool, bmcEvidence string, heldFor time.Duration) string {
	parts := make([]string, 0, 4)
	switch {
	case !policy.LXD.Enable:
		parts = append(parts, "LXD check disabled")
	case lxdProbed:
		parts = append(parts, "LXD unreachable")
	default:
		parts = append(parts, "LXD VMs report power_state=error")
	}
	if policy.LXD.PeerLXD {
		parts = append(parts, "another host's LXD answered")
	} else {
		parts = append(parts, "peer LXD check disabled")
	}
	switch {
	case bmcChecked && bmcEvidence != "":
		parts = append(parts, bmcEvidence)
	case bmcChecked:
		parts = append(parts, "BMC checked")
	default:
		parts = append(parts, "BMC not checked (bmc.enable: false)")
	}
	if heldFor > 0 {
		parts = append(parts, "held for "+heldFor.Round(time.Second).String())
	}
	return strings.Join(parts, ", ")
}

// bmcGuard requires another HCP host's BMC to answer a power query, so a
// management-network outage is never read as one host being down. Negative,
// error-free samples are cached for two minutes; a positive is always fresh.
func (r *HMCMaintenanceReconciler) bmcGuard(ctx context.Context, maasMachine *infrav1beta1.MaasMachine, currentHost string, timeout time.Duration, unavailable []int, opts GuardOptions, ttl time.Duration) (bool, error) {
	if opts.MinPeers <= 0 {
		return true, nil
	}
	r.bmcGuardMu.Lock()
	defer r.bmcGuardMu.Unlock()
	if ttl <= 0 {
		ttl = 2 * time.Minute
	}
	key := fmt.Sprintf("%s|%s|%s|%s|%d|%d", currentHost, opts.Scope, opts.Zone, opts.Pool, opts.MinPeers, opts.MaxPeers)
	if r.bmcGuardHost == key && !r.bmcGuardChecked.IsZero() &&
		time.Since(r.bmcGuardChecked) < ttl && !r.bmcGuardOK && r.bmcGuardErr == nil {
		return false, nil
	}

	list := &infrav1beta1.MaasMachineList{}
	if err := r.Client.List(ctx, list, client.InNamespace(maasMachine.Namespace)); err != nil {
		r.bmcGuardErr = err
		return false, err
	}
	var firstErr error
	answered := 0
	for _, other := range guardPeers(list.Items, currentHost, opts) {
		state, err := r.bmcState(ctx, maasMachine.Namespace, *other.Spec.SystemID, timeout, unavailable)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if state == bmcOn || state == bmcOff {
			answered++
		}
		if answered >= opts.MinPeers {
			r.bmcGuardHost, r.bmcGuardChecked, r.bmcGuardOK, r.bmcGuardErr = key, time.Now(), true, nil
			return true, nil
		}
	}
	r.bmcGuardHost, r.bmcGuardChecked, r.bmcGuardOK, r.bmcGuardErr = key, time.Now(), false, firstErr
	if firstErr != nil {
		return false, firstErr
	}
	return false, nil
}

// rackGuard caches the other-host power sample for two minutes so the monitor
// does not list every other HCP host on every check.
func (r *HMCMaintenanceReconciler) rackGuard(ctx context.Context, hmcService *HostMaintenanceService, namespace, currentHost string, opts GuardOptions, ttl time.Duration) (bool, error) {
	r.rackMu.Lock()
	defer r.rackMu.Unlock()
	if ttl <= 0 {
		ttl = 2 * time.Minute
	}
	key := fmt.Sprintf("%s|%s|%s|%s|%d|%d", currentHost, opts.Scope, opts.Zone, opts.Pool, opts.MinPeers, opts.MaxPeers)
	if r.rackHost == key && !r.rackChecked.IsZero() &&
		time.Since(r.rackChecked) < ttl && !r.rackOK && r.rackErr == nil {
		return false, nil
	}
	// Ask each peer's LXD live, through a power query on one of its VMs. The
	// stored VM power states MAAS keeps for a peer are not refreshed while that
	// peer is unreachable, so reading them would pass the guard during a
	// site-wide LXD outage.
	probe := r.peerLXDProbe
	if probe == nil {
		probe = func(ctx context.Context, vmSystemID string) (bool, error) {
			state, err := r.bmcState(ctx, namespace, vmSystemID, maint.OutOfServiceHostBMCTimeout, maint.OutOfServiceHostUnavailableHTTPStatuses)
			if err != nil {
				return false, err
			}
			return state == bmcOn || state == bmcOff, nil
		}
	}
	r.rackOK, r.rackErr = hmcService.RackGuardOK(ctx, currentHost, opts, probe)
	r.rackHost = key
	r.rackChecked = time.Now()
	return r.rackOK, r.rackErr
}

// releaseSessionForOutOfServiceVerdict removes this host from the shared session when
// it acquired one before the out-of-service verdict matured.
func (r *HMCMaintenanceReconciler) releaseSessionForOutOfServiceVerdict(ctx context.Context, namespace, hostSystemID string, log logr.Logger) error {
	st, _, err := maint.LoadSession(ctx, r.Client, namespace)
	if err != nil {
		return err
	}
	if st.Status != maint.StatusActive || st.CurrentHost != hostSystemID || st.OpID == "" {
		return nil
	}
	if err := r.cleanupStaleSessionTags(ctx, namespace, hostSystemID, st.OpID, true, log); err != nil {
		return err
	}
	if _, err := maint.CompleteSession(ctx, r.Client, namespace, hostSystemID, st.OpID); err != nil {
		return err
	}
	log.Info("Released shared session for out-of-service host verdict", "host", hostSystemID, "opID", st.OpID)
	return nil
}

func (r *HMCMaintenanceReconciler) clearOutOfServiceVerdict(
	ctx context.Context,
	maasMachine *infrav1beta1.MaasMachine,
	hostSystemID string,
	log logr.Logger,
	reason string,
) error {
	if maasMachine.Annotations == nil {
		return nil
	}
	opID := maasMachine.Annotations[HostOutOfServiceAnnotation]
	if opID == "" && maasMachine.Annotations[HostOutOfServiceSinceAnnotation] == "" {
		return nil
	}
	if hostSystemID != "" {
		tags, err := r.tags(maasMachine.Namespace)
		if err != nil {
			return err
		}
		tagsToRemove := []string{maint.TagHostOutOfService}
		if opID != "" {
			tagsToRemove = append(tagsToRemove, maint.BuildOpTag(opID), maint.TagHostMaintenance)
		}
		for _, tag := range tagsToRemove {
			if err := tags.RemoveTagFromHost(hostSystemID, tag); err != nil {
				// A transient signal can set the clock before the tag definition has
				// ever been created, so "absent" is success, not a retry loop.
				if maint.IsTagNotFound(err) {
					continue
				}
				log.Error(err, "failed to remove out-of-service host tag; keeping verdict for retry", "host", hostSystemID, "tag", tag)
				return err
			}
		}
	}
	if err := r.setAnnotation(ctx, maasMachine, HostOutOfServiceAnnotation, ""); err != nil {
		return err
	}
	if err := r.setAnnotation(ctx, maasMachine, HostOutOfServiceSinceAnnotation, ""); err != nil {
		return err
	}
	if opID != "" {
		log.Info("Out-of-service host verdict cleared", "host", hostSystemID, "opID", opID, "reason", reason)
		if r.Recorder != nil {
			r.Recorder.Eventf(maasMachine, corev1.EventTypeNormal, HostOutOfServiceEvent,
				"Out-of-service host verdict cleared for %s (opID %s): %s", hostSystemID, opID, reason)
		}
	}
	return nil
}

type pendingRoute int

const (
	// pendingWait keeps a pending verdict waiting without a session.
	pendingWait pendingRoute = iota
	// pendingSkipOutOfService completes an operator skip through the
	// out-of-service path, keeping the host's retirement state.
	pendingSkipOutOfService
	// pendingSkipNormal lets an operator skip run the normal skip path.
	pendingSkipNormal
)

// pendingVerdictRoute decides what a pending verdict does. The operator's
// skip-evacuation is honored before the wait, so a verdict that never matures
// (for example a NodeHealthy condition that is never written) cannot hold the
// evacuation finalizer forever.
func pendingVerdictRoute(maasMachine *infrav1beta1.MaasMachine) pendingRoute {
	if !hasMaasMachineAnnotation(maasMachine, maint.SkipEvacuationAnnotation) {
		return pendingWait
	}
	if maasMachine.Annotations[HostOutOfServiceAnnotation] != "" {
		return pendingSkipOutOfService
	}
	return pendingSkipNormal
}

func (r *HMCMaintenanceReconciler) reconcileOutOfServiceHost(
	ctx context.Context,
	maasMachine *infrav1beta1.MaasMachine,
	hmcService *HostMaintenanceService,
	hostSystemID, opID string,
	outOfServiceSince time.Time,
	log logr.Logger,
) (ctrl.Result, error) {
	interval := r.checkInterval()
	if hasMaasMachineAnnotation(maasMachine, maint.SkipEvacuationAnnotation) {
		if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse,
			infrav1beta1.HostEvacuationSkipRequestedReason, clusterv1.ConditionSeverityWarning,
			fmt.Sprintf("opID=%s; skip-evacuation requested on out-of-service host %s", opID, hostSystemID)); err != nil {
			log.Error(err, "failed to set HostEvacuationReady condition")
		}
		if r.Recorder != nil {
			r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, SkipEvacuationRequestedEvent,
				"Skip-evacuation requested for out-of-service host %s (opID %s)", hostSystemID, opID)
		}
		if err := r.completeEvacuation(ctx, maasMachine, hmcService, hostSystemID, opID, true, true, log); err != nil {
			log.Error(err, "failed to complete out-of-service host skip-evacuation", "opID", opID)
			return ctrl.Result{RequeueAfter: interval}, err
		}
		return ctrl.Result{}, nil
	}
	ready, vms, _, err := hmcService.CheckEvacuationGates(ctx, maasMachine, log)
	if err != nil {
		r.setEvacuationCheckFailed(ctx, maasMachine, log, err)
		return ctrl.Result{RequeueAfter: interval}, err
	}
	if ready {
		if err := r.completeEvacuation(ctx, maasMachine, hmcService, hostSystemID, opID, false, true, log); err != nil {
			log.Error(err, "failed to complete out-of-service host evacuation", "opID", opID)
			return ctrl.Result{RequeueAfter: interval}, err
		}
		return ctrl.Result{}, nil
	}
	if !outOfServiceSince.IsZero() && time.Since(outOfServiceSince) >= r.evacuationTimeout() {
		// Same halt notice as the planned path: the operator must act here (for
		// example, a 1-CP WLC cannot replace its only CP), so name the blockers
		// and the command, and repeat it (PCP-8362).
		msg := evacuationTimedOutMessage(opID, "out-of-service host "+hostSystemID+" ", r.evacuationTimeout(), vms, maasMachine)
		if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse,
			infrav1beta1.HostEvacuationTimedOutReason, clusterv1.ConditionSeverityWarning, msg); err != nil {
			log.Error(err, "failed to set HostEvacuationReady condition")
		}
		if r.evacuationState.shouldEmit(evacuationStateKey(maasMachine)+"|out-of-service-timeout", opID, evacuationHaltNoticeInterval) && r.Recorder != nil {
			r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, EvacuationTimedOutEvent, "%s", msg)
		}
		log.Info("Out-of-service host evacuation timed out; halting until an operator acts",
			"host", hostSystemID, "opID", opID, "remainingVMs", len(vms))
		r.reportUnmanagedVMs(ctx, maasMachine, log, hostSystemID, opID, outOfServiceSince, vms)
		return ctrl.Result{RequeueAfter: interval}, nil
	}
	// Publish one stable condition per reconcile. Writing VMsRemaining here and
	// then overwriting it with HostOutOfService produced two status updates on every pass,
	// each of which re-enqueued HMC and called MAAS again.
	snap := buildHostEvacuationSnapshot(vms)
	msg := "host is out of service; " + buildHostEvacuationMessage(opID, snap)
	if err := setHostEvacuationCondition(ctx, r.Client, maasMachine, corev1.ConditionFalse,
		infrav1beta1.HostEvacuationHostOutOfServiceReason, clusterv1.ConditionSeverityWarning, msg); err != nil {
		log.Error(err, "failed to keep HostEvacuationReady at HostOutOfService")
	}
	// An untagged VM never gets an orphan tag, so it blocks retirement until an
	// operator acts: report it with the unblock command instead of the generic
	// blocked event.
	if r.reportUnmanagedVMs(ctx, maasMachine, log, hostSystemID, opID, outOfServiceSince, vms) {
		return ctrl.Result{RequeueAfter: interval}, nil
	}
	if r.Recorder != nil && r.evacuationState.changed(evacuationStateKey(maasMachine)+"|hostoutofservice|"+snap.Signature, opID) {
		r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, HostEvacuationBlockedEvent, "%s", msg)
	}
	return ctrl.Result{RequeueAfter: interval}, nil
}

// machineHasNode reports whether CAPI has linked a Node to the Machine. Until it
// has, a host that is still deploying reports NodeHealthy Unknown
// (InspectionFailed: no providerID yet), which says nothing about whether the
// host is out of service. Bare-metal deploys take longer than the noschedule
// delay, so without this every new HCP host was tagged noschedule while it
// deployed.
func machineHasNode(machine *clusterv1.Machine) bool {
	return machine != nil && machine.Status.NodeRef.Name != ""
}

// nodeHealthySignal reports whether the node is healthy for early noschedule.
// A missing condition, True, or NodeConnectionDown does not add the tag.
func nodeHealthySignal(machine *clusterv1.Machine) (healthy bool, reason string) {
	cond := capiConditions.Get(machine, clusterv1.MachineNodeHealthyCondition)
	if cond == nil {
		return true, "missing"
	}
	if cond.Status == metav1.ConditionTrue {
		return true, cond.Reason
	}
	if cond.Reason == clusterv1.MachineNodeConnectionDownReason {
		return true, cond.Reason
	}
	return false, cond.Reason
}

// nodeUnreachableSignal is the node half of the out-of-service host verdict: NodeHealthy is not
// True and the reason is not NodeConnectionDown.
func nodeUnreachableSignal(machine *clusterv1.Machine) (bool, string) {
	outOfService, _, reason := nodeUnreachableVerdict(machine)
	return outOfService, reason
}

// nodeUnreachableVerdict is the node half of the out-of-service host verdict. The
// second result says whether the signal could be evaluated at all: a missing
// MachineNodeHealthy condition means no MachineHealthCheck is reporting, which is
// not evidence that the host is down, so the gate is skipped rather than passed.
func nodeUnreachableVerdict(machine *clusterv1.Machine) (outOfService bool, applicable bool, reason string) {
	cond := capiConditions.Get(machine, clusterv1.MachineNodeHealthyCondition)
	if cond == nil {
		return false, false, "missing"
	}
	if cond.Status == metav1.ConditionTrue || cond.Reason == clusterv1.MachineNodeConnectionDownReason {
		return false, true, cond.Reason
	}
	return true, true, cond.Reason
}

func (r *HMCMaintenanceReconciler) reconcileUnhealthyNoSchedule(
	ctx context.Context,
	maasMachine *infrav1beta1.MaasMachine,
	machine *clusterv1.Machine,
	log logr.Logger,
) (ctrl.Result, error) {
	if maasMachine.Spec.SystemID == nil || *maasMachine.Spec.SystemID == "" {
		return ctrl.Result{}, nil
	}
	healthy, reason := nodeHealthySignal(machine)
	observed := ""
	owned := ""
	if maasMachine.Annotations != nil {
		observed = maasMachine.Annotations[NoScheduleUnhealthyAnnotation]
		owned = maasMachine.Annotations[NoScheduleUnhealthyOwnedAnnotation]
	}
	// A Machine whose Node never joined is still provisioning: its NodeHealthy is
	// not evidence about the host. Do not start the clock. A tag HMC already owns
	// is left to the normal path below.
	if !machineHasNode(machine) && owned == "" {
		if observed == "" {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, r.setAnnotation(ctx, maasMachine, NoScheduleUnhealthyAnnotation, "")
	}

	if healthy {
		// A missing condition or NodeConnectionDown does not prove recovery, but it
		// does stop the unhealthy window. Drop the observation clock so a later
		// qualifying window starts fresh; ownership of an added tag is kept until
		// genuine recovery.
		if !nodeHealthyTrue(machine) {
			if observed == "" {
				return ctrl.Result{}, nil
			}
			return ctrl.Result{}, r.setAnnotation(ctx, maasMachine, NoScheduleUnhealthyAnnotation, "")
		}
		if observed == "" && owned == "" {
			return ctrl.Result{}, nil
		}
		if owned == "" {
			// The tag was not added by HMC; only clear the observation clock.
			return ctrl.Result{}, r.setAnnotation(ctx, maasMachine, NoScheduleUnhealthyAnnotation, "")
		}
		reader, err := r.hostReader(maasMachine.Namespace)
		if err != nil {
			return ctrl.Result{}, err
		}
		host, err := reader.GetHost(*maasMachine.Spec.SystemID)
		if err != nil {
			return ctrl.Result{RequeueAfter: r.checkInterval()}, err
		}
		if containsTag(host.Tags, maint.TagHostMaintenance) || hasOpTag(host.Tags) {
			return ctrl.Result{}, nil
		}
		// A pending intent whose MAAS write never happened leaves nothing to remove.
		if containsTag(host.Tags, maint.TagHostNoSchedule) {
			tags, err := r.tags(maasMachine.Namespace)
			if err != nil {
				return ctrl.Result{}, err
			}
			if err := tags.RemoveTagFromHost(*maasMachine.Spec.SystemID, maint.TagHostNoSchedule); err != nil {
				return ctrl.Result{RequeueAfter: r.checkInterval()}, err
			}
		}
		if err := r.setAnnotation(ctx, maasMachine, NoScheduleUnhealthyAnnotation, ""); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.setAnnotation(ctx, maasMachine, NoScheduleUnhealthyOwnedAnnotation, ""); err != nil {
			return ctrl.Result{}, err
		}
		if r.Recorder != nil {
			r.Recorder.Eventf(maasMachine, corev1.EventTypeNormal, HostUnhealthyNoScheduleEvent,
				"NodeHealthy is True (%s); removed noschedule", reason)
		}
		return ctrl.Result{}, nil
	}

	firstSeen := time.Now()
	if observed != "" {
		if t, err := time.Parse(time.RFC3339, observed); err == nil {
			firstSeen = t
		}
	} else {
		if err := r.setAnnotation(ctx, maasMachine, NoScheduleUnhealthyAnnotation, time.Now().UTC().Format(time.RFC3339)); err != nil {
			return ctrl.Result{}, err
		}
	}
	if wait := r.unhealthyNoScheduleAfter() - time.Since(firstSeen); wait > 0 {
		return ctrl.Result{RequeueAfter: wait}, nil
	}

	reader, err := r.hostReader(maasMachine.Namespace)
	if err != nil {
		return ctrl.Result{}, err
	}
	host, err := reader.GetHost(*maasMachine.Spec.SystemID)
	if err != nil {
		return ctrl.Result{RequeueAfter: r.checkInterval()}, err
	}
	tags, err := r.tags(maasMachine.Namespace)
	if err != nil {
		return ctrl.Result{}, err
	}
	switch {
	case !containsTag(host.Tags, maint.TagHostNoSchedule):
		// Persist the intent before the MAAS write. If the write succeeds and the
		// next annotation patch fails, or HMC restarts in between, the retry finds
		// the tag present with a pending intent and still claims it.
		if owned != noScheduleOwnedPending {
			if err := r.setAnnotation(ctx, maasMachine, NoScheduleUnhealthyOwnedAnnotation, noScheduleOwnedPending); err != nil {
				return ctrl.Result{}, err
			}
		}
		if err := tags.EnsureTagInInventory(maint.TagHostNoSchedule); err != nil {
			return ctrl.Result{RequeueAfter: r.checkInterval()}, err
		}
		if err := tags.AddTagToHost(*maasMachine.Spec.SystemID, maint.TagHostNoSchedule); err != nil {
			return ctrl.Result{RequeueAfter: r.checkInterval()}, err
		}
		if err := r.setAnnotation(ctx, maasMachine, NoScheduleUnhealthyOwnedAnnotation, noScheduleOwnedTrue); err != nil {
			return ctrl.Result{}, err
		}
	case owned == noScheduleOwnedPending:
		// The tag is present and HMC recorded the intent while it was absent: the
		// earlier pass added it. A tag an operator set before that is never
		// claimed, because no intent was written for it.
		if err := r.setAnnotation(ctx, maasMachine, NoScheduleUnhealthyOwnedAnnotation, noScheduleOwnedTrue); err != nil {
			return ctrl.Result{}, err
		}
	}
	if r.evacuationState.changed(evacuationStateKey(maasMachine)+"|unhealthy-noschedule", reason) {
		if r.Recorder != nil {
			r.Recorder.Eventf(maasMachine, corev1.EventTypeWarning, HostUnhealthyNoScheduleEvent,
				"NodeHealthy is %s (%s) for %s; added noschedule", "not-True", reason, r.unhealthyNoScheduleAfter())
		}
	}
	return ctrl.Result{}, nil
}

func nodeHealthyTrue(machine *clusterv1.Machine) bool {
	cond := capiConditions.Get(machine, clusterv1.MachineNodeHealthyCondition)
	return cond != nil && cond.Status == metav1.ConditionTrue
}

func hasOpTag(tags []string) bool {
	for _, tag := range tags {
		if strings.HasPrefix(tag, maint.TagHostOpPrefix) {
			return true
		}
	}
	return false
}

func (r *HMCMaintenanceReconciler) setAnnotation(ctx context.Context, maasMachine *infrav1beta1.MaasMachine, key, value string) error {
	patch := client.MergeFrom(maasMachine.DeepCopy())
	if maasMachine.Annotations == nil {
		maasMachine.Annotations = map[string]string{}
	}
	if value == "" {
		delete(maasMachine.Annotations, key)
	} else {
		maasMachine.Annotations[key] = value
	}
	return r.Patch(ctx, maasMachine, patch)
}

func (r *HMCMaintenanceReconciler) checkInterval() time.Duration {
	return maint.OutOfServiceHostCheckInterval
}

// The HMC lifecycle durations are controller settings, not verdict policy: the
// flags are lab/ops overrides and the defaults apply otherwise.

func (r *HMCMaintenanceReconciler) evacuationTimeout() time.Duration {
	if r.EvacuationTimeout > 0 {
		return r.EvacuationTimeout
	}
	return maint.DefaultHMCConfig().EvacuationTimeout
}

func (r *HMCMaintenanceReconciler) unhealthyNoScheduleAfter() time.Duration {
	if r.UnhealthyNoScheduleAfter > 0 {
		return r.UnhealthyNoScheduleAfter
	}
	return maint.DefaultHMCConfig().UnhealthyNoScheduleAfter
}

func (r *HMCMaintenanceReconciler) outOfServiceHostProbeBudgetOrDefault() time.Duration {
	if r.outOfServiceHostProbeBudget > 0 {
		return r.outOfServiceHostProbeBudget
	}
	return maint.OutOfServiceHostProbeBudget
}

// hostReader reads a host's MAAS record.
type hostReader interface {
	GetHost(systemID string) (maint.Machine, error)
}

// hostReader returns the host reader for a namespace, using the test seam when set.
func (r *HMCMaintenanceReconciler) hostReader(namespace string) (hostReader, error) {
	if r.newHostReader != nil {
		return r.newHostReader(namespace)
	}
	maasClient, err := maint.NewMAASClient(r.Client, namespace)
	if err != nil {
		return nil, err
	}
	return maint.NewInventoryService(maasClient), nil
}

// tags returns the tag service for a namespace, using the test seam when set.
func (r *HMCMaintenanceReconciler) tags(namespace string) (maint.TagService, error) {
	if r.newTagService != nil {
		return r.newTagService(namespace)
	}
	maasClient, err := maint.NewMAASClient(r.Client, namespace)
	if err != nil {
		return nil, err
	}
	return maint.NewTagService(maasClient), nil
}

// clearOrHold clears an out-of-service verdict whose evidence no longer holds. With
// publication disabled and verdict state already present, it leaves that state
// untouched and keeps the host pending instead.
func (r *HMCMaintenanceReconciler) clearOrHold(ctx context.Context, maasMachine *infrav1beta1.MaasMachine, hostSystemID string,
	log logr.Logger, reason string, holdExisting bool, eval *outOfServiceHostEvaluation) (bool, bool, string, time.Time, error) {
	if holdExisting {
		eval.Outcome = "held: " + reason + " (publishing disabled; existing verdict kept)"
		log.Info("Out-of-service host verdict kept: publishing disabled", "host", hostSystemID, "reason", reason)
		return false, true, "", time.Time{}, nil
	}
	if err := r.clearOutOfServiceVerdict(ctx, maasMachine, hostSystemID, log, reason); err != nil {
		return false, true, "", time.Time{}, err
	}
	return false, false, "", time.Time{}, nil
}

func (r *HMCMaintenanceReconciler) outOfServiceHostEvalEvery() time.Duration {
	switch {
	case r.outOfServiceHostEvalInterval < 0:
		return 0
	case r.outOfServiceHostEvalInterval > 0:
		return r.outOfServiceHostEvalInterval
	default:
		return maint.OutOfServiceHostCheckInterval
	}
}

func (r *HMCMaintenanceReconciler) outOfServiceHostMinSamples() int {
	if r.OutOfServiceHostMinSamples > 0 {
		return r.OutOfServiceHostMinSamples
	}
	return maint.OutOfServiceHostMinSamples
}

func (r *HMCMaintenanceReconciler) outOfServiceHostOffSamples() int {
	if r.OutOfServiceHostOffSamples > 0 {
		return r.OutOfServiceHostOffSamples
	}
	return maint.OutOfServiceHostBMCOffSamples
}

func (r *HMCMaintenanceReconciler) outOfServiceHostGracePeriod(p maint.OutOfServiceHostPolicy) time.Duration {
	if r.OutOfServiceHostGracePeriod > 0 {
		return r.OutOfServiceHostGracePeriod
	}
	if p.GracePeriod > 0 {
		return p.GracePeriod
	}
	return maint.DefaultHMCConfig().OutOfServiceHostGracePeriod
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
	tags, err := r.tags(namespace)
	if err != nil {
		return err
	}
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
	skipSession bool,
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

	// 2. Compare-and-swap session completion. An out-of-service host has its own opID in
	// tags and annotations and never touches the shared session.
	if !skipSession {
		completed, err := maint.CompleteSession(ctx, r.Client, maasMachine.Namespace, hostSystemID, opID)
		if err != nil {
			return err
		}
		if !completed {
			return fmt.Errorf("session is owned by another host or opID; refusing to complete host %s", hostSystemID)
		}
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

// mapMachineToMaasMachines enqueues host MaasMachines owned by a changed CAPI
// Machine so HMC can add or remove the early unhealthy noschedule tag.
func (r *HMCMaintenanceReconciler) mapMachineToMaasMachines(ctx context.Context, obj client.Object) []reconcile.Request {
	machine, ok := obj.(*clusterv1.Machine)
	if !ok {
		return nil
	}
	list := &infrav1beta1.MaasMachineList{}
	if err := r.List(ctx, list, client.InNamespace(machine.Namespace)); err != nil {
		r.Log.Error(err, "list MaasMachines for Machine watch", "machine", machine.Name)
		return nil
	}
	var requests []reconcile.Request
	for i := range list.Items {
		mm := &list.Items[i]
		for _, ref := range mm.OwnerReferences {
			if ref.Kind == "Machine" && ref.APIVersion == clusterv1.GroupVersion.String() && ref.Name == machine.Name {
				requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: mm.Namespace, Name: mm.Name,
				}})
				break
			}
		}
	}
	return requests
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
			&clusterv1.Machine{},
			handler.EnqueueRequestsFromMapFunc(r.mapMachineToMaasMachines),
		).
		Watches(
			&corev1.ConfigMap{},
			handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
				if obj.GetName() == maint.SessionCMName || obj.GetName() == maint.OutOfServiceHostPolicyConfigMap {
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
