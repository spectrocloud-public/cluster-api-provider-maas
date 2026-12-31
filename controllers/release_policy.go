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
	"fmt"
	"math/rand"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	conditions "sigs.k8s.io/cluster-api/util/conditions/deprecated/v1beta1"
	capipatch "sigs.k8s.io/cluster-api/util/patch"

	"github.com/spectrocloud/maas-client-go/maasclient"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maasmachine "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/machine"
	maint "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
)

const (
	// ReleaseAttemptsAnnotation records the last release error class, count,
	// first-failure time, submit time and parent host as JSON.
	ReleaseAttemptsAnnotation = "maas.lxd.io/release-attempts"
	// SkipEvacuationAnnotation is the audited replacement for removing the
	// evacuation finalizer by hand.
	SkipEvacuationAnnotation = "maas.lxd.io/skip-evacuation"
	// ReleaseStuckEvent is emitted once when the retry budget is exhausted.
	ReleaseStuckEvent = "ReleaseStuck"
	// VMRecordOrphanedEvent marks a VM whose finalizer was released but whose
	// MAAS record was left behind on an out-of-service parent.
	VMRecordOrphanedEvent = "VMRecordOrphaned"
)

const (
	releaseClassNotFound        = "not-found"
	releaseClassVMHostRemoval   = "vm-host-removal"
	releaseClassTimeout         = "timeout"
	releaseClassServerError     = "server-error"
	releaseClassConflict        = "conflict"
	releaseClassVMDelete        = "vm-delete"
	releaseClassParentTags      = "parent-tags"
	releaseClassGuestList       = "guest-list"
	releaseClassGuestDelete     = "guest-delete"
	releaseClassFailedReleasing = "failed-releasing"
	releaseClassConnection      = "connection"
	releaseClassStateRead       = "state-read"
	releaseClassSubmitted       = "submitted"
	releaseClassUnknown         = "unknown"
)

type releaseAttempts struct {
	Class         string `json:"class,omitempty"`
	Count         int    `json:"count"`
	FirstFailure  string `json:"firstFailure,omitempty"`
	EligibleSince string `json:"eligibleSince,omitempty"`
	Submitted     bool   `json:"submitted,omitempty"`
	SubmitOK      bool   `json:"submitOK,omitempty"`
	SubmitTime    string `json:"submitTime,omitempty"`
	ParentHost    string `json:"parentHost,omitempty"`
	NextAttempt   string `json:"nextAttempt,omitempty"`
	StuckNotified bool   `json:"stuckNotified,omitempty"`
}

type guestVM struct {
	SystemID string
	Name     string
}

type releaseService interface {
	ParentHostInfo(ctx context.Context, systemID string, timeout time.Duration) (maasmachine.ParentHostInfo, error)
	GetMachineState(ctx context.Context, systemID string, timeout time.Duration) (infrav1beta1.MachineState, error)
	ReleaseMachine(ctx context.Context, systemID string, opts maasmachine.ReleaseOptions) error
	TagMachine(ctx context.Context, systemID, tag string, timeout time.Duration) error
	DeleteDynamicLXDVM(ctx context.Context, systemID string, timeout time.Duration) error
	ReleaseOrphanStaticIP(ctx context.Context, vmSystemID, parentSystemID, ip string, timeout time.Duration) (bool, string, error)
	QueryHostPower(ctx context.Context, systemID string, timeout time.Duration) (string, error)
}

func (r *MaasMachineReconciler) releaseConfig() maint.ReleaseConfig {
	cfg := maint.DefaultReleaseConfig()
	if r.ReleaseAPITimeout > 0 {
		cfg.APITimeout = r.ReleaseAPITimeout
	}
	if r.ReleaseRetryBudget > 0 {
		cfg.RetryBudget = r.ReleaseRetryBudget
	}
	if r.OutOfServiceParentReleaseGrace > 0 {
		cfg.OutOfServiceParentReleaseGrace = r.OutOfServiceParentReleaseGrace
	}
	cfg.OrphanOnOutOfServiceHost = r.OrphanOnOutOfServiceHost
	return cfg
}

// releaseMachineWithPolicy submits at most one release per reconcile, then
// polls state, applies jittered retries, raises a stuck alert, and orphans a
// VM on an out-of-service parent.
// The bool result reports that the finalizer was released with the MAAS record
// intentionally left behind.
func (r *MaasMachineReconciler) releaseMachineWithPolicy(
	ctx context.Context,
	machineScope *scope.MachineScope,
	clusterScope *scope.ClusterScope,
	machineSvc releaseService,
	m *infrav1beta1.Machine,
	eraseMode infrav1beta1.EraseMode,
) (ctrl.Result, bool, error) {
	mm := machineScope.MaasMachine
	cfg := r.releaseConfig()
	skip := hasAnnotation(mm, SkipEvacuationAnnotation)
	state := r.loadReleaseAttempts(mm)

	// Controller-owned annotation writes wake the MaasMachine watch. Enforce
	// the persisted deadline so a failed attempt cannot start a tight loop.
	if wait, deferred := releaseDeferred(state); deferred {
		return ctrl.Result{RequeueAfter: wait}, false, nil
	}

	// Release already completed; a VMDeleteFailed marker means the caller must
	// retry only the record delete, not release the machine again.
	if state.Class == releaseClassVMDelete {
		return ctrl.Result{}, false, nil
	}

	if state.Submitted {
		return r.pollRelease(ctx, machineSvc, machineScope, m, cfg, state)
	}

	// Always read the live state before submitting. A failed read is retried;
	// it must not fall through to a second release on top of a running one.
	st, serr := machineSvc.GetMachineState(ctx, m.ID, cfg.APITimeout)
	if serr != nil {
		// The read never reached the release API, so it is an observation, not a
		// release failure: it must not start or advance the orphan window.
		state = r.recordObservationAttempt(ctx, mm, releaseClassStateRead)
		res, err := r.retryReleaseWithState(ctx, mm, state, serr)
		return res, false, err
	}
	switch st {
	case infrav1beta1.MachineStateReady:
		r.releaseComplete(ctx, mm, "machine was already released")
		return ctrl.Result{}, false, nil
	case infrav1beta1.MachineStateReleasing, infrav1beta1.MachineStateDiskErasing:
		state = r.markReleaseSubmitted(ctx, mm, releaseClassSubmitted, "")
		r.setReleaseInProgress(ctx, mm, state, fmt.Sprintf("adopted in-flight release (state=%s)", st))
		return ctrl.Result{RequeueAfter: cfg.InitialBackoff}, false, nil
	}

	// The last attempt failed and its orphan window is now open: this is the
	// reconcile retryReleaseBeforeOrphan woke for. Orphan before submitting
	// again. A new submit would delay the check by a poll interval, and an
	// ineligible answer (a 409, say) would reset the window.
	if r.orphanEligible(machineScope, cfg, state) {
		if r.orphanOnOutOfServiceParent(ctx, machineScope, machineSvc, m, state, cfg,
			fmt.Errorf("release did not take (state=%s)", st)) {
			return ctrl.Result{}, true, nil
		}
	}

	releaseErase := eraseMode
	if skip {
		releaseErase = infrav1beta1.EraseModeNone
	}

	err := machineSvc.ReleaseMachine(ctx, m.ID, maasmachine.ReleaseOptions{EraseMode: releaseErase, Timeout: cfg.APITimeout})
	class := classifyReleaseError(err)
	if class == releaseClassVMHostRemoval {
		guests, gerr := r.listGuestVMsForRelease(ctx, clusterScope, m.ID, cfg.APITimeout)
		if gerr != nil {
			res, err := r.retryRelease(ctx, mm, releaseClassGuestList, gerr)
			return res, false, err
		}
		// An empty VM host still blocks release until it is unregistered. Do
		// that and retry; only real guest VMs need the operator's force flag.
		if len(guests) == 0 {
			r.bestEffortUnregisterLXDHost(ctx, clusterScope, machineScope, m, cfg.APITimeout)
			rerr := machineSvc.ReleaseMachine(ctx, m.ID, maasmachine.ReleaseOptions{EraseMode: releaseErase, Timeout: cfg.APITimeout})
			return r.handleReleaseResult(ctx, machineScope, machineSvc, m, cfg,
				rerr, "release submitted after unregistering an empty VM host")
		}
		names := guestNames(guests)
		if !skip {
			state = r.recordReleaseAttempt(ctx, mm, class)
			r.deferRelease(&state, cfg.MaxBackoff)
			r.saveReleaseAttempts(ctx, mm, state)
			r.setReleaseReady(ctx, mm, corev1.ConditionFalse, infrav1beta1.ReleaseBlockedReason,
				clusterv1.ConditionSeverityWarning,
				fmt.Sprintf("release blocked by %d guest VM(s) on host %s: %s; set %s to force",
					len(guests), m.ID, names, SkipEvacuationAnnotation))
			return ctrl.Result{RequeueAfter: cfg.MaxBackoff}, false, nil
		}
		if derr := r.deleteGuestVMsForRelease(ctx, clusterScope, guests, cfg.APITimeout); derr != nil {
			res, err := r.retryRelease(ctx, mm, releaseClassGuestDelete, derr)
			return res, false, err
		}
		r.bestEffortUnregisterLXDHost(ctx, clusterScope, machineScope, m, cfg.APITimeout)
		rerr := machineSvc.ReleaseMachine(ctx, m.ID, maasmachine.ReleaseOptions{EraseMode: infrav1beta1.EraseModeNone, Timeout: cfg.APITimeout})
		return r.handleReleaseResult(ctx, machineScope, machineSvc, m, cfg,
			rerr, "release submitted after skip-evacuation guest cleanup")
	}

	return r.handleReleaseResult(ctx, machineScope, machineSvc, m, cfg,
		err, fmt.Sprintf("release submitted (erase=%s); polling MAAS state", releaseErase))
}

// handleReleaseResult classifies the result of a release call. Both the initial
// submit and the post-guest retry use it, so a 404, timeout, guest block and
// orphan behave the same on either path.
func (r *MaasMachineReconciler) handleReleaseResult(
	ctx context.Context,
	machineScope *scope.MachineScope,
	machineSvc releaseService,
	m *infrav1beta1.Machine,
	cfg maint.ReleaseConfig,
	err error,
	message string,
) (ctrl.Result, bool, error) {
	mm := machineScope.MaasMachine
	if err == nil {
		state := r.markReleaseSubmitted(ctx, mm, releaseClassSubmitted, "")
		if r.reportReleaseStuckIfNeeded(ctx, mm, &state, cfg) {
			return ctrl.Result{RequeueAfter: cfg.MaxBackoff}, false, nil
		}
		r.setReleaseInProgress(ctx, mm, state, message)
		return ctrl.Result{RequeueAfter: cfg.InitialBackoff}, false, nil
	}

	class := classifyReleaseError(err)
	if class == releaseClassNotFound {
		r.releaseComplete(ctx, mm, "MAAS record already gone")
		return ctrl.Result{}, false, nil
	}

	if class == releaseClassTimeout || class == releaseClassServerError || class == releaseClassConnection {
		// The POST may have committed even though the response failed. Poll the
		// live state before submitting again; never orphan from the submit error.
		state := r.markReleaseSubmitted(ctx, mm, class, "")
		r.setReleaseReady(ctx, mm, corev1.ConditionFalse, infrav1beta1.ReleaseFailedReason,
			clusterv1.ConditionSeverityWarning,
			fmt.Sprintf("release submit is ambiguous (%s); polling state: %v", class, err))
		if class == releaseClassServerError {
			r.countReleaseFailureOnParent(ctx, machineScope, machineSvc, m, cfg, err)
		}
		// The next step is a state read, not another submit, so wait the poll
		// interval rather than the submit backoff. With the backoff (up to 10m by
		// the fourth attempt) a release MAAS had already rolled back sat unobserved,
		// and an orphan that was due waited for it: 12m53s late in the T3 lab run.
		// The next submit is still spaced by the backoff once the poll fails.
		res, rerr := r.retryReleaseAfter(ctx, mm, state, err, withJitter(pollInterval(cfg), cfg.Jitter))
		return res, false, rerr
	}

	state := r.recordReleaseAttempt(ctx, mm, class)
	if r.orphanEligible(machineScope, cfg, state) {
		if orphaned := r.orphanOnOutOfServiceParent(ctx, machineScope, machineSvc, m, state, cfg, err); orphaned {
			return ctrl.Result{}, true, nil
		}
	}
	res, rerr := r.retryReleaseWithState(ctx, mm, state, err)
	return res, false, rerr
}

// deferRelease records the earliest time the next release/poll/delete attempt
// may run. The annotation patch itself wakes the controller watch; without this
// deadline a persistent 500 would patch and reconcile in a tight loop.
func (r *MaasMachineReconciler) deferRelease(state *releaseAttempts, d time.Duration) {
	if d <= 0 {
		return
	}
	state.NextAttempt = time.Now().UTC().Add(d).Format(time.RFC3339)
}

func releaseDeferred(state releaseAttempts) (time.Duration, bool) {
	if state.NextAttempt == "" {
		return 0, false
	}
	t, err := time.Parse(time.RFC3339, state.NextAttempt)
	if err != nil {
		return 0, false
	}
	if wait := time.Until(t); wait > 0 {
		return wait, true
	}
	return 0, false
}

func eligibleReleaseClass(class string) bool {
	switch class {
	case releaseClassTimeout, releaseClassServerError, releaseClassConnection, releaseClassFailedReleasing:
		return true
	default:
		return false
	}
}

// orphanEligible reports whether the current failure sequence can orphan a
// dynamic LXD VM. The current class must be an eligible release failure and the
// eligible sequence must have been sustained for the grace period.
func (r *MaasMachineReconciler) orphanEligible(
	machineScope *scope.MachineScope,
	cfg maint.ReleaseConfig,
	state releaseAttempts,
) bool {
	due, ok := orphanWindowOpens(machineScope, cfg, state)
	return ok && !time.Now().Before(due)
}

// orphanWindowOpens is when the current failure sequence becomes old enough to
// orphan the VM. ok is false when the sequence cannot orphan at all.
func orphanWindowOpens(
	machineScope *scope.MachineScope,
	cfg maint.ReleaseConfig,
	state releaseAttempts,
) (time.Time, bool) {
	if !cfg.OrphanOnOutOfServiceHost || state.SubmitOK || !machineScope.GetDynamicLXD() {
		return time.Time{}, false
	}
	if !eligibleReleaseClass(state.Class) || state.EligibleSince == "" {
		return time.Time{}, false
	}
	first, err := time.Parse(time.RFC3339, state.EligibleSince)
	if err != nil {
		return time.Time{}, false
	}
	return first.Add(cfg.OutOfServiceParentReleaseGrace), true
}

// retryReleaseBeforeOrphan backs off a failed release like retryReleaseWithState,
// but wakes when the orphan window opens if that comes first. The orphan check
// runs only on a failed attempt, so with the full backoff (up to 10m) an orphan
// that was due waited for it: 8m32s late in the TC9 upgrade run.
func (r *MaasMachineReconciler) retryReleaseBeforeOrphan(
	ctx context.Context,
	machineScope *scope.MachineScope,
	cfg maint.ReleaseConfig,
	state releaseAttempts,
	cause error,
) (ctrl.Result, error) {
	var untilOrphan time.Duration
	// Only while the window is still closed: once it is open, this attempt
	// already ran the orphan check, so the normal backoff applies.
	if due, ok := orphanWindowOpens(machineScope, cfg, state); ok && time.Now().Before(due) {
		// EligibleSince has second precision; the extra second makes sure the
		// window is open when the attempt runs.
		untilOrphan = time.Until(due) + time.Second
	}
	return r.retryReleaseUntil(ctx, machineScope.MaasMachine, state, cause, releaseBackoff(state, cfg), untilOrphan)
}

// orphanOnOutOfServiceParent releases the finalizer and leaves the MAAS record when
// release has kept failing for the grace period and the parent is out of service:
// it carries the out-of-service verdict tag, or its power controller reports it
// off right now (see parentOutOfService).
func (r *MaasMachineReconciler) orphanOnOutOfServiceParent(
	ctx context.Context,
	machineScope *scope.MachineScope,
	machineSvc releaseService,
	m *infrav1beta1.Machine,
	state releaseAttempts,
	cfg maint.ReleaseConfig,
	cause error,
) bool {
	mm := machineScope.MaasMachine
	if !r.orphanEligible(machineScope, cfg, state) {
		return false
	}
	parent, perr := machineSvc.ParentHostInfo(ctx, m.ID, cfg.APITimeout)
	if perr != nil {
		r.Log.Error(perr, "cannot read parent for orphan decision; keeping finalizer", "maasMachine", mm.Name)
		return false
	}
	if parent.SystemID == "" {
		return false
	}
	signal, ok := r.parentOutOfService(ctx, machineSvc, parent, cfg)
	if !ok {
		r.Log.V(1).Info("parent is not out of service; keeping finalizer and retrying release",
			"maasMachine", mm.Name, "parent", parent.SystemID, "reason", signal)
		return false
	}

	systemID := ""
	if mm.Spec.SystemID != nil {
		systemID = *mm.Spec.SystemID
	}
	hostname := ""
	if mm.Status.Hostname != nil {
		hostname = *mm.Status.Hostname
	}
	tagState := fmt.Sprintf("tagged %s", maint.TagVMOrphaned)
	if err := machineSvc.TagMachine(ctx, systemID, maint.TagVMOrphaned, cfg.APITimeout); err != nil {
		tagState = fmt.Sprintf("orphan tag failed: %v", err)
		r.Log.Error(err, "failed to tag orphaned VM record", "maasMachine", mm.Name)
	}
	ipState := r.releaseOrphanStaticIP(ctx, machineSvc, mm, systemID, parent.SystemID, cfg)
	message := fmt.Sprintf("orphaned VM %s (%s) on parent %s (%s) after %s of failed release; finalizer released and MAAS record left (%s%s, class=%s, attempts=%d): %v",
		systemID, hostname, parent.SystemID, signal, time.Since(mm.DeletionTimestamp.Time).Round(time.Second),
		tagState, ipState, state.Class, state.Count, cause)
	r.setReleaseReady(ctx, mm, corev1.ConditionFalse, infrav1beta1.OrphanedOnOutOfServiceParentReason,
		clusterv1.ConditionSeverityWarning, message)
	if r.Recorder != nil {
		r.Recorder.Eventf(mm, corev1.EventTypeWarning, VMRecordOrphanedEvent,
			"%s", message)
	}
	patch := client.MergeFrom(mm.DeepCopy())
	controllerutil.RemoveFinalizer(mm, infrav1beta1.MachineFinalizer)
	if err := r.Patch(ctx, mm, patch); err != nil && !apierrors.IsNotFound(err) {
		r.Log.Error(err, "failed to remove finalizer after orphaning VM", "maasMachine", mm.Name)
	}
	return true
}

// parentOutOfService reports whether a VM's parent host is out of service, and
// which signal says so. The evacuation gate uses the same test
// (HostMaintenanceService.hostOutOfService), so a VM orphaned here never blocks
// its host's evacuation (PCP-8352):
//   - the out-of-service verdict tag, which the HMC publishes only when it has
//     decided the host is out of service (never in dryRun), or
//   - the host's power controller reporting it off on a live query.
//
// The noschedule tag is not a signal: the HMC adds it to any host whose node is
// unhealthy, for example only because kubelet stopped, while the host and its
// VMs may still be running. The power_state MAAS caches on the record is not
// one either. A host that is on, or whose power cannot be read, is not out of
// service: its VM may still be running, and the release is retried.
func (r *MaasMachineReconciler) parentOutOfService(
	ctx context.Context,
	machineSvc releaseService,
	parent maasmachine.ParentHostInfo,
	cfg maint.ReleaseConfig,
) (string, bool) {
	if hasTag(parent.Tags, maint.TagHostOutOfService) {
		return fmt.Sprintf("declared out of service: %s", maint.TagHostOutOfService), true
	}
	power, err := machineSvc.QueryHostPower(ctx, parent.SystemID, maint.HostPowerQueryTimeout)
	if err != nil {
		return fmt.Sprintf("no out-of-service verdict and power could not be read: %v", err), false
	}
	if power != "off" {
		return fmt.Sprintf("no out-of-service verdict and power is %q", power), false
	}
	return "confirmed powered off", true
}

// releaseOrphanStaticIP frees the orphan's static IP so the replacement Machine,
// which the static IP pool gives the same address, can compose (PCP-8345). The
// service releases it only while the parent's power controller reports the host
// off. The result is a clause for the orphan event; it never blocks the orphan.
func (r *MaasMachineReconciler) releaseOrphanStaticIP(
	ctx context.Context,
	machineSvc releaseService,
	mm *infrav1beta1.MaasMachine,
	systemID, parentSystemID string,
	cfg maint.ReleaseConfig,
) string {
	if mm.Spec.StaticIP == nil || mm.Spec.StaticIP.IP == "" {
		return ""
	}
	ip := mm.Spec.StaticIP.IP
	released, reason, err := machineSvc.ReleaseOrphanStaticIP(ctx, systemID, parentSystemID, ip, cfg.APITimeout)
	switch {
	case err != nil:
		// An error does not prove the address was kept: a release can commit and
		// then fail its confirmation read, and the replacement may already use it.
		r.Log.Error(err, "release of static IP of orphaned VM is unconfirmed", "maasMachine", mm.Name, "ip", ip)
		return fmt.Sprintf("; static IP %s release unconfirmed: %v; keep %s off and delete the VM before powering it back on", ip, err, parentSystemID)
	case released:
		r.Log.Info("Released static IP of orphaned VM", "maasMachine", mm.Name, "ip", ip, "vm", systemID)
		return fmt.Sprintf("; static IP %s released in MAAS, delete the VM before powering %s back on", ip, parentSystemID)
	default:
		r.Log.Info("Kept static IP of orphaned VM", "maasMachine", mm.Name, "ip", ip, "reason", reason)
		return fmt.Sprintf("; static IP %s kept: %s", ip, reason)
	}
}

// pollRelease reads MAAS state; it never submits another release.
func (r *MaasMachineReconciler) pollRelease(
	ctx context.Context,
	machineSvc releaseService,
	machineScope *scope.MachineScope,
	m *infrav1beta1.Machine,
	cfg maint.ReleaseConfig,
	state releaseAttempts,
) (ctrl.Result, bool, error) {
	mm := machineScope.MaasMachine
	st, err := machineSvc.GetMachineState(ctx, m.ID, cfg.APITimeout)
	if err != nil {
		if isNotFoundError(err) {
			r.releaseComplete(ctx, mm, "MAAS record already gone")
			return ctrl.Result{}, false, nil
		}
		// Every state-read failure is an observation, whatever produced it: a
		// timeout, a 5xx or a refused connection. None of them prove the release
		// failed, so none may reset or advance the orphan window. Count it so the
		// retry budget and ReleaseStuck still fire, and keep Submitted set.
		state = r.recordObservationAttempt(ctx, mm, releaseClassStateRead)
		res, rerr := r.retryReleaseWithState(ctx, mm, state, err)
		return res, false, rerr
	}

	switch st {
	case infrav1beta1.MachineStateReady:
		r.releaseComplete(ctx, mm, "machine released")
		return ctrl.Result{}, false, nil
	case infrav1beta1.MachineStateReleasing, infrav1beta1.MachineStateDiskErasing:
		if r.reportReleaseStuckIfNeeded(ctx, mm, &state, cfg) {
			d := cfg.MaxBackoff
			r.deferRelease(&state, d)
			r.saveReleaseAttempts(ctx, mm, state)
			return ctrl.Result{RequeueAfter: d}, false, nil
		}
		r.setReleaseInProgress(ctx, mm, state, fmt.Sprintf("release in progress (state=%s)", st))
		return ctrl.Result{RequeueAfter: cfg.InitialBackoff}, false, nil
	case infrav1beta1.MachineStateFailedReleasing:
		state.Submitted = false
		state.SubmitOK = false
		state.Class = releaseClassFailedReleasing
		if state.FirstFailure == "" {
			state.FirstFailure = time.Now().UTC().Format(time.RFC3339)
		}
		if state.EligibleSince == "" {
			state.EligibleSince = time.Now().UTC().Format(time.RFC3339)
		}
		r.saveReleaseAttempts(ctx, mm, state)
		return r.retryPollFailure(ctx, machineSvc, machineScope, m, cfg, state,
			fmt.Errorf("MAAS reported state %q", st))
	default:
		// Deployed, Allocated or New after a submit means the release did not
		// take (MAAS rolled it back). Poll first, then submit again on a later
		// reconcile; never stack a second release onto one still running.
		state.Submitted = false
		state.SubmitOK = false
		state.Class = releaseClassFailedReleasing
		if state.FirstFailure == "" {
			state.FirstFailure = time.Now().UTC().Format(time.RFC3339)
		}
		if state.EligibleSince == "" {
			state.EligibleSince = time.Now().UTC().Format(time.RFC3339)
		}
		r.saveReleaseAttempts(ctx, mm, state)
		return r.retryPollFailure(ctx, machineSvc, machineScope, m, cfg, state,
			fmt.Errorf("release did not progress (state=%s)", st))
	}
}

// retryPollFailure records no new release attempt: the submit already counted.
// It reads the parent again (orphan eligibility must see the current second
// signal) and orphans when the window is open, otherwise backs off before the
// next submit.
func (r *MaasMachineReconciler) retryPollFailure(
	ctx context.Context,
	machineSvc releaseService,
	machineScope *scope.MachineScope,
	m *infrav1beta1.Machine,
	cfg maint.ReleaseConfig,
	state releaseAttempts,
	cause error,
) (ctrl.Result, bool, error) {
	if r.orphanEligible(machineScope, cfg, state) {
		if r.orphanOnOutOfServiceParent(ctx, machineScope, machineSvc, m, state, cfg, cause) {
			return ctrl.Result{}, true, nil
		}
	}
	res, err := r.retryReleaseBeforeOrphan(ctx, machineScope, cfg, state, cause)
	return res, false, err
}

func (r *MaasMachineReconciler) retryRelease(
	ctx context.Context,
	mm *infrav1beta1.MaasMachine,
	class string,
	cause error,
) (ctrl.Result, error) {
	state := r.recordReleaseAttempt(ctx, mm, class)
	return r.retryReleaseWithState(ctx, mm, state, cause)
}

func (r *MaasMachineReconciler) retryReleaseWithState(
	ctx context.Context,
	mm *infrav1beta1.MaasMachine,
	state releaseAttempts,
	cause error,
) (ctrl.Result, error) {
	return r.retryReleaseAfter(ctx, mm, state, cause, releaseBackoff(state, r.releaseConfig()))
}

// pollInterval is how soon to read the machine state while a release may be in
// flight. It matches the requeue used while MAAS reports Releasing.
func pollInterval(cfg maint.ReleaseConfig) time.Duration {
	if cfg.InitialBackoff > 0 {
		return cfg.InitialBackoff
	}
	return time.Minute
}

// retryReleaseAfter records the failure and defers the next attempt by d (or by
// MaxBackoff once ReleaseStuck has been reported).
func (r *MaasMachineReconciler) retryReleaseAfter(
	ctx context.Context,
	mm *infrav1beta1.MaasMachine,
	state releaseAttempts,
	cause error,
	d time.Duration,
) (ctrl.Result, error) {
	return r.retryReleaseUntil(ctx, mm, state, cause, d, 0)
}

// retryReleaseUntil is retryReleaseAfter with a ceiling: when maxWait > 0 the
// next attempt runs within maxWait, even after ReleaseStuck has stretched the
// wait to MaxBackoff. The retry budget counts from the first failure and the
// orphan window from the first eligible one, so the budget can run out first.
func (r *MaasMachineReconciler) retryReleaseUntil(
	ctx context.Context,
	mm *infrav1beta1.MaasMachine,
	state releaseAttempts,
	cause error,
	d time.Duration,
	maxWait time.Duration,
) (ctrl.Result, error) {
	cfg := r.releaseConfig()
	if r.reportReleaseStuckIfNeeded(ctx, mm, &state, cfg) {
		d = cfg.MaxBackoff
	} else {
		r.setReleaseReady(ctx, mm, corev1.ConditionFalse, infrav1beta1.ReleaseFailedReason,
			clusterv1.ConditionSeverityWarning,
			fmt.Sprintf("release failed (%s, attempt %d, first failure %s): %v",
				state.Class, state.Count, state.FirstFailure, cause))
	}
	if maxWait > 0 && maxWait < d {
		d = maxWait
	}
	r.deferRelease(&state, d)
	r.saveReleaseAttempts(ctx, mm, state)
	return ctrl.Result{RequeueAfter: d}, nil
}

func (r *MaasMachineReconciler) reportReleaseStuckIfNeeded(
	ctx context.Context,
	mm *infrav1beta1.MaasMachine,
	state *releaseAttempts,
	cfg maint.ReleaseConfig,
) bool {
	if !releaseOverBudget(*state, cfg) {
		return false
	}
	if !state.StuckNotified {
		state.StuckNotified = true
		r.saveReleaseAttempts(ctx, mm, *state)
		if r.Recorder != nil {
			r.Recorder.Eventf(mm, corev1.EventTypeWarning, ReleaseStuckEvent,
				"Release stuck after %s (class=%s, attempts=%d)", cfg.RetryBudget, state.Class, state.Count)
		}
	}
	// Report the Error even when the event was already emitted. A later state
	// transition must not hide a release that is still over budget.
	r.setReleaseReady(ctx, mm, corev1.ConditionFalse, infrav1beta1.ReleaseFailedReason,
		clusterv1.ConditionSeverityError,
		fmt.Sprintf("release stuck after %s (class=%s, attempts=%d, first failure %s, submit %s, parent %s)",
			cfg.RetryBudget, state.Class, state.Count, state.FirstFailure, state.SubmitTime, state.ParentHost))
	return true
}

func releaseOverBudget(state releaseAttempts, cfg maint.ReleaseConfig) bool {
	// The budget runs from the first failure, not from the latest resubmit.
	ref := state.FirstFailure
	if ref == "" {
		ref = state.SubmitTime
	}
	if ref == "" || cfg.RetryBudget <= 0 {
		return false
	}
	t, err := time.Parse(time.RFC3339, ref)
	if err != nil {
		return false
	}
	return time.Since(t) >= cfg.RetryBudget
}

func (r *MaasMachineReconciler) releaseComplete(ctx context.Context, mm *infrav1beta1.MaasMachine, message string) {
	r.clearReleaseAttempts(ctx, mm)
	r.setReleaseReady(ctx, mm, corev1.ConditionTrue, infrav1beta1.ReleaseCompleteReason,
		clusterv1.ConditionSeverityNone, message)
}

func (r *MaasMachineReconciler) setReleaseInProgress(ctx context.Context, mm *infrav1beta1.MaasMachine, state releaseAttempts, message string) {
	r.setReleaseReady(ctx, mm, corev1.ConditionFalse, infrav1beta1.ReleaseInProgressReason,
		clusterv1.ConditionSeverityInfo,
		fmt.Sprintf("%s (class=%s, submit %s, parent %s)", message, state.Class, state.SubmitTime, state.ParentHost))
}

// maybeDeleteDynamicLXDVM deletes the MAAS record for a dynamic LXD VM and
// keeps the finalizer when that delete fails.
func (r *MaasMachineReconciler) maybeDeleteDynamicLXDVM(
	ctx context.Context,
	machineSvc releaseService,
	machineScope *scope.MachineScope,
	systemID string,
) (ctrl.Result, error) {
	if !machineScope.GetDynamicLXD() {
		return ctrl.Result{}, nil
	}
	cfg := r.releaseConfig()
	machineScope.Info("Deleting LXD VM after release", "system-id", systemID)
	if err := machineSvc.DeleteDynamicLXDVM(ctx, systemID, cfg.APITimeout); err != nil {
		if isNotFoundError(err) {
			return ctrl.Result{}, nil
		}
		state := r.recordReleaseAttempt(ctx, machineScope.MaasMachine, releaseClassVMDelete)
		d := releaseBackoff(state, cfg)
		r.deferRelease(&state, d)
		r.saveReleaseAttempts(ctx, machineScope.MaasMachine, state)
		r.setReleaseReady(ctx, machineScope.MaasMachine, corev1.ConditionFalse, infrav1beta1.VMDeleteFailedReason,
			clusterv1.ConditionSeverityWarning,
			fmt.Sprintf("VM record delete failed (attempt %d): %v", state.Count, err))
		return ctrl.Result{RequeueAfter: d}, nil
	}
	r.clearReleaseAttempts(ctx, machineScope.MaasMachine)
	r.setReleaseReady(ctx, machineScope.MaasMachine, corev1.ConditionTrue, infrav1beta1.ReleaseCompleteReason,
		clusterv1.ConditionSeverityNone, "MAAS record deleted")
	machineScope.Info("Successfully deleted LXD VM after release", "system-id", systemID)
	return ctrl.Result{}, nil
}

func (r *MaasMachineReconciler) loadReleaseAttempts(mm *infrav1beta1.MaasMachine) releaseAttempts {
	state := releaseAttempts{}
	if mm.Annotations != nil {
		if raw := mm.Annotations[ReleaseAttemptsAnnotation]; raw != "" {
			_ = json.Unmarshal([]byte(raw), &state)
		}
	}
	return state
}

func (r *MaasMachineReconciler) saveReleaseAttempts(ctx context.Context, mm *infrav1beta1.MaasMachine, state releaseAttempts) {
	raw, err := json.Marshal(state)
	if err != nil {
		r.Log.Error(err, "failed to marshal release attempts")
		return
	}
	patch := client.MergeFrom(mm.DeepCopy())
	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	mm.Annotations[ReleaseAttemptsAnnotation] = string(raw)
	if err := r.Patch(ctx, mm, patch); err != nil {
		r.Log.Error(err, "failed to save release attempts", "annotations", ReleaseAttemptsAnnotation)
	}
}

func (r *MaasMachineReconciler) markReleaseSubmitted(ctx context.Context, mm *infrav1beta1.MaasMachine, class, parentID string) releaseAttempts {
	state := r.loadReleaseAttempts(mm)
	if state.FirstFailure == "" && class != releaseClassSubmitted {
		state.FirstFailure = time.Now().UTC().Format(time.RFC3339)
	}
	state.Class = class
	state.Count++
	state.Submitted = true
	state.SubmitOK = class == releaseClassSubmitted
	state.SubmitTime = time.Now().UTC().Format(time.RFC3339)
	switch {
	case class == releaseClassSubmitted:
		// An accepted submit is not a completed release. Keep any window already
		// running so repeated accept-then-fail does not restart the grace period;
		// SubmitOK already prevents orphaning while a submit is in flight, and a
		// confirmed success clears the state.
	case eligibleReleaseClass(class):
		if state.EligibleSince == "" {
			state.EligibleSince = time.Now().UTC().Format(time.RFC3339)
		}
	default:
		state.EligibleSince = ""
	}
	state.ParentHost = parentID
	state.NextAttempt = ""
	r.saveReleaseAttempts(ctx, mm, state)
	return state
}

func (r *MaasMachineReconciler) recordReleaseAttempt(
	ctx context.Context,
	mm *infrav1beta1.MaasMachine,
	class string,
) releaseAttempts {
	state := r.loadReleaseAttempts(mm)
	if state.FirstFailure == "" {
		state.FirstFailure = time.Now().UTC().Format(time.RFC3339)
	}
	state.Class = class
	state.Count++
	if eligibleReleaseClass(class) {
		if state.EligibleSince == "" {
			state.EligibleSince = time.Now().UTC().Format(time.RFC3339)
		}
	} else {
		state.EligibleSince = ""
	}
	r.saveReleaseAttempts(ctx, mm, state)
	return state
}

// recordObservationAttempt records a read-observation failure without changing
// the confirmed-failure window used by orphan eligibility.
func (r *MaasMachineReconciler) recordObservationAttempt(ctx context.Context, mm *infrav1beta1.MaasMachine, class string) releaseAttempts {
	state := r.loadReleaseAttempts(mm)
	if state.FirstFailure == "" {
		state.FirstFailure = time.Now().UTC().Format(time.RFC3339)
	}
	state.Class = class
	state.Count++
	r.saveReleaseAttempts(ctx, mm, state)
	return state
}

func (r *MaasMachineReconciler) clearReleaseAttempts(ctx context.Context, mm *infrav1beta1.MaasMachine) {
	if mm.Annotations == nil || mm.Annotations[ReleaseAttemptsAnnotation] == "" {
		return
	}
	patch := client.MergeFrom(mm.DeepCopy())
	delete(mm.Annotations, ReleaseAttemptsAnnotation)
	if err := r.Patch(ctx, mm, patch); err != nil {
		r.Log.Error(err, "failed to clear release attempts", "annotations", ReleaseAttemptsAnnotation)
	}
}

func (r *MaasMachineReconciler) setReleaseReady(
	ctx context.Context,
	mm *infrav1beta1.MaasMachine,
	status corev1.ConditionStatus,
	reason string,
	severity clusterv1.ConditionSeverity,
	message string,
) {
	if existing := conditions.Get(mm, infrav1beta1.ReleaseReadyCondition); existing != nil &&
		existing.Status == status && existing.Severity == severity &&
		existing.Reason == reason && existing.Message == message {
		return
	}
	// Own only ReleaseReady so a concurrent writer of another condition (for
	// example HostEvacuationReady from HMC) is not reverted.
	helper, err := capipatch.NewHelper(mm, r.Client)
	if err != nil {
		r.Log.Error(err, "failed to prepare ReleaseReady patch")
		return
	}
	conditions.Set(mm, &clusterv1.Condition{
		Type:     infrav1beta1.ReleaseReadyCondition,
		Status:   status,
		Reason:   reason,
		Severity: severity,
		Message:  message,
	})
	if err := helper.Patch(ctx, mm, capipatch.WithOwnedV1Beta1Conditions{
		Conditions: []clusterv1.ConditionType{infrav1beta1.ReleaseReadyCondition},
	}); err != nil {
		r.Log.Error(err, "failed to set ReleaseReady condition", "reason", reason)
	}
}

func classifyReleaseError(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.ToLower(err.Error())
	switch {
	case isNotFoundError(err):
		return releaseClassNotFound
	case isVMHostRemovalRequiredError(err):
		return releaseClassVMHostRemoval
	case strings.Contains(msg, "status: 409") || strings.Contains(msg, "409 conflict"):
		return releaseClassConflict
	case strings.Contains(msg, "status: 5"),
		strings.Contains(msg, " 500"),
		strings.Contains(msg, " 502"),
		strings.Contains(msg, " 503"),
		strings.Contains(msg, " 504"):
		return releaseClassServerError
	case strings.Contains(msg, "connection refused"),
		strings.Contains(msg, "no route to host"),
		strings.Contains(msg, "network is unreachable"):
		return releaseClassConnection
	case strings.Contains(msg, "timeout"),
		strings.Contains(msg, "timed out"),
		strings.Contains(msg, "deadline exceeded"),
		strings.Contains(msg, "connect"):
		return releaseClassTimeout
	default:
		return releaseClassUnknown
	}
}

func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "status: 404") || strings.Contains(msg, "no machine matches")
}

func releaseBackoff(state releaseAttempts, cfg maint.ReleaseConfig) time.Duration {
	initial := cfg.InitialBackoff
	if initial <= 0 {
		initial = time.Minute
	}
	max := cfg.MaxBackoff
	if max <= 0 {
		max = 10 * time.Minute
	}

	backoff := initial
	for i := 1; i < state.Count && backoff < max; i++ {
		backoff *= 2
	}
	if backoff > max {
		backoff = max
	}
	return withJitter(backoff, cfg.Jitter)
}

func withJitter(d time.Duration, pct float64) time.Duration {
	if d <= 0 || pct <= 0 {
		return d
	}
	delta := float64(d) * pct
	return d + time.Duration((rand.Float64()*2-1)*delta)
}

func hasTag(tags []string, want string) bool {
	for _, tag := range tags {
		if tag == want {
			return true
		}
	}
	return false
}

func hasAnnotation(mm *infrav1beta1.MaasMachine, key string) bool {
	return mm != nil && mm.Annotations != nil && mm.Annotations[key] != ""
}

func guestNames(guests []guestVM) string {
	if len(guests) == 0 {
		return "none"
	}
	names := make([]string, 0, len(guests))
	for _, g := range guests {
		name := g.Name
		if name == "" {
			name = g.SystemID
		}
		names = append(names, name)
	}
	return strings.Join(names, ", ")
}

func (r *MaasMachineReconciler) listGuestVMsForRelease(
	ctx context.Context,
	clusterScope *scope.ClusterScope,
	hostSystemID string,
	timeout time.Duration,
) ([]guestVM, error) {
	if r.listGuestVMsFunc != nil {
		return r.listGuestVMsFunc(ctx, clusterScope, hostSystemID, timeout)
	}
	return listGuestVMs(ctx, clusterScope, hostSystemID, timeout)
}

func (r *MaasMachineReconciler) deleteGuestVMsForRelease(
	ctx context.Context,
	clusterScope *scope.ClusterScope,
	guests []guestVM,
	timeout time.Duration,
) error {
	if r.deleteGuestVMsFunc != nil {
		return r.deleteGuestVMsFunc(ctx, clusterScope, guests, timeout)
	}
	return deleteGuestVMs(ctx, clusterScope, guests, timeout)
}

func listGuestVMs(
	ctx context.Context,
	clusterScope *scope.ClusterScope,
	hostSystemID string,
	timeout time.Duration,
) ([]guestVM, error) {
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	api := clusterScope.GetMaasClientIdentity()
	client := maasclient.NewAuthenticatedClientSet(api.URL, api.Token)

	// Parent() is LXD-only, so virsh guests cannot be enumerated reliably
	// here. Fail closed on a virsh host instead of treating it as empty; S5
	// switches this to the pod-filtered ListPopulated call.
	hosts, err := client.VMHosts().List(cctx, nil)
	if err != nil {
		return nil, fmt.Errorf("list vm-hosts to determine guest membership: %w", err)
	}
	for _, host := range hosts {
		if host.HostSystemID() == hostSystemID && host.Type() == "virsh" {
			return nil, fmt.Errorf("cannot enumerate virsh guests on host %s; refusing unsafe release", hostSystemID)
		}
	}

	// Until CAPMAAS picks up maas-client-go PR #54 (ListPopulated with
	// ?pod=<name>), read the populated machine list once and filter by Parent().
	machines, err := client.Machines().List(cctx, nil)
	if err != nil {
		return nil, err
	}
	guests := make([]guestVM, 0)
	for _, m := range machines {
		if m.Parent() != hostSystemID {
			continue
		}
		guests = append(guests, guestVM{SystemID: m.SystemID(), Name: m.Hostname()})
	}
	return guests, nil
}

func deleteGuestVMs(ctx context.Context, clusterScope *scope.ClusterScope, guests []guestVM, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	api := clusterScope.GetMaasClientIdentity()
	client := maasclient.NewAuthenticatedClientSet(api.URL, api.Token)
	var failures []string
	for _, guest := range guests {
		if err := client.Machines().Machine(guest.SystemID).Delete(cctx); err != nil && !isNotFoundError(err) {
			failures = append(failures, fmt.Sprintf("%s: %v", guest.SystemID, err))
		}
	}
	if len(failures) > 0 {
		return fmt.Errorf("failed to delete guest VMs: %s", strings.Join(failures, "; "))
	}
	return nil
}

// countReleaseFailureOnParent counts a MAAS 5xx while releasing a VM toward the
// failure memory of the vm-host it runs on (PCP-8306), so a host whose VMs
// cannot be released is also kept out of placement for the cluster. It is best
// effort: a failure to read the parent only skips the count.
func (r *MaasMachineReconciler) countReleaseFailureOnParent(
	ctx context.Context,
	machineScope *scope.MachineScope,
	machineSvc releaseService,
	m *infrav1beta1.Machine,
	cfg maint.ReleaseConfig,
	cause error,
) {
	if !machineScope.GetDynamicLXD() || machineScope.ClusterScope == nil {
		return
	}
	tracker := r.placementTracker(machineScope, machineScope.ClusterScope)
	if tracker == nil {
		return
	}
	parent, err := machineSvc.ParentHostInfo(ctx, m.ID, cfg.APITimeout)
	if err != nil || parent.SystemID == "" {
		return
	}
	name := parent.Hostname
	if name == "" {
		name = parent.SystemID
	}
	tracker.ReleaseFailed(ctx, parent.SystemID, name, cause)
}
