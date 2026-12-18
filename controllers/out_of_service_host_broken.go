package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maasmachine "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/machine"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// OutOfServiceHostMarkBrokenAnnotation records progress of marking an out-of-service
// host Broken in MAAS, so a controller restart resumes instead of starting over.
const OutOfServiceHostMarkBrokenAnnotation = "maas.lxd.io/out-of-service-host-mark-broken"

const (
	// markBrokenRetryWindow bounds how long a failing MarkBroken call is retried
	// before the host is left allocated with a warning. A MAAS problem must not
	// hold the cluster's replacement back.
	markBrokenRetryWindow = 2 * time.Minute
	// markBrokenPowerWindow bounds how long power-off is awaited after MAAS
	// accepted MarkBroken. In the lab the power was off within seconds.
	markBrokenPowerWindow = 2 * time.Minute
	markBrokenPoll        = 15 * time.Second
)

// hostBrokenMarker is the MAAS surface used to mark an out-of-service host Broken.
type hostBrokenMarker interface {
	MarkBroken(ctx context.Context, systemID, comment string, timeout time.Duration) error
	PowerAndState(ctx context.Context, systemID string, timeout time.Duration) (string, infrav1beta1.MachineState, error)
}

var _ hostBrokenMarker = (*maasmachine.Service)(nil)

// markBrokenState is stored in OutOfServiceHostMarkBrokenAnnotation.
type markBrokenState struct {
	FirstAttempt string `json:"firstAttempt,omitempty"`
	MarkedAt     string `json:"markedAt,omitempty"`
	LastError    string `json:"lastError,omitempty"`
}

// markBrokenOutcome is the final result reported on the MaasMachine.
type markBrokenOutcome struct {
	reason  string
	message string
}

func (r *MaasMachineReconciler) brokenMarkerFor(machineScope *scope.MachineScope) hostBrokenMarker {
	if r.brokenMarker != nil {
		return r.brokenMarker(machineScope)
	}
	return maasmachine.NewService(machineScope)
}

// markOutOfServiceHostBroken marks an out-of-service host Broken in MAAS once its
// evacuation is complete, then waits briefly for MAAS to confirm power-off.
// It returns done=false with a requeue while work remains. With done=true the
// outcome says what to report; the caller then removes the finalizer.
//
// MAAS releases a Deployed machine it marks Broken, which powers it off. That is
// the point: a host that is off cannot rejoin the cluster or restart its orphaned
// VMs. Broken is reported only when MAAS shows the host Broken and powered off.
// If the power-off fails (for example the BMC is unreachable) MAAS puts the
// machine back to its old status, Deployed, so any other end state is reported
// as unconfirmed: the host is not fenced.
func (r *MaasMachineReconciler) markOutOfServiceHostBroken(ctx context.Context, machineScope *scope.MachineScope, systemID, opID string) (time.Duration, bool, markBrokenOutcome) {
	mm := machineScope.MaasMachine
	cfg := r.releaseConfig()
	marker := r.brokenMarkerFor(machineScope)

	var state markBrokenState
	if raw := mm.Annotations[OutOfServiceHostMarkBrokenAnnotation]; raw != "" {
		_ = json.Unmarshal([]byte(raw), &state)
	}
	now := time.Now().UTC()
	if state.FirstAttempt == "" {
		state.FirstAttempt = now.Format(time.RFC3339)
	}

	if state.MarkedAt == "" {
		comment := fmt.Sprintf("CAPMAAS out-of-service verdict opID %s (MaasMachine %s/%s): marked Broken when its evacuation completed. Inspect the host before releasing it.",
			opID, mm.Namespace, mm.Name)
		if err := marker.MarkBroken(ctx, systemID, comment, cfg.APITimeout); err != nil {
			state.LastError = err.Error()
			first, _ := time.Parse(time.RFC3339, state.FirstAttempt)
			if time.Since(first) < markBrokenRetryWindow {
				r.saveMarkBrokenState(ctx, machineScope, state)
				machineScope.Error(err, "failed to mark out-of-service host Broken; retrying", "systemID", systemID, "opID", opID)
				return markBrokenPoll, false, markBrokenOutcome{}
			}
			// The host was never confirmed powered off. MAAS rolls a failed
			// mark_broken back to Deployed, so it may still be running (in the T3 lab
			// run, a dead BMC made every call fail with 500 and the host stayed up).
			// Read MAAS once more: if it does show Broken and off, report that.
			power, status, rerr := marker.PowerAndState(ctx, systemID, cfg.APITimeout)
			if rerr == nil && strings.EqualFold(power, "off") && status == infrav1beta1.MachineStateBroken {
				return 0, true, markBrokenOutcome{
					reason: infrav1beta1.HostMarkedBrokenReason,
					message: fmt.Sprintf("out-of-service host %s marked Broken in MAAS and powered off (opID %s), although MAAS reported errors (%s); inspect it before releasing it through the runbook",
						systemID, opID, truncateError(state.LastError)),
				}
			}
			observed := fmt.Sprintf("MAAS shows status=%s, power=%s", status, power)
			if rerr != nil {
				observed = "MAAS state unreadable: " + truncateError(rerr.Error())
			}
			return 0, true, markBrokenOutcome{
				reason: infrav1beta1.HostLeftAllocatedReason,
				message: fmt.Sprintf("out-of-service host %s left allocated (opID %s): marking it Broken in MAAS failed: %s. %s: the host is not confirmed powered off. "+
					"Power it off out of band before anything else, then mark it Broken or return it through the runbook",
					systemID, opID, truncateError(state.LastError), observed),
			}
		}
		// The power-off window starts when MAAS accepted the request, so a slow
		// MarkBroken call does not use up the time MAAS has to power the host off.
		state.MarkedAt = time.Now().UTC().Format(time.RFC3339)
		state.LastError = ""
		r.saveMarkBrokenState(ctx, machineScope, state)
		machineScope.Info("Marked out-of-service host Broken in MAAS", "systemID", systemID, "opID", opID)
	}

	power, status, err := marker.PowerAndState(ctx, systemID, cfg.APITimeout)
	if err == nil && strings.EqualFold(power, "off") && status == infrav1beta1.MachineStateBroken {
		return 0, true, markBrokenOutcome{
			reason: infrav1beta1.HostMarkedBrokenReason,
			message: fmt.Sprintf("out-of-service host %s marked Broken in MAAS and powered off (opID %s); inspect it before releasing it through the runbook",
				systemID, opID),
		}
	}
	marked, _ := time.Parse(time.RFC3339, state.MarkedAt)
	if time.Since(marked) < markBrokenPowerWindow {
		return markBrokenPoll, false, markBrokenOutcome{}
	}
	observed := fmt.Sprintf("power=%s, status=%s", power, status)
	if err != nil {
		observed = "power state unreadable: " + truncateError(err.Error())
	}
	return 0, true, markBrokenOutcome{
		reason: infrav1beta1.HostMarkBrokenUnconfirmedReason,
		message: fmt.Sprintf("out-of-service host %s is not confirmed fenced (opID %s): MAAS accepted Mark Broken but did not show it Broken and powered off (%s). "+
			"When the power-off fails MAAS returns the machine to Deployed, and the host boots its local OS if it comes back. "+
			"Power it off out of band, then mark it Broken and release it through the runbook",
			systemID, opID, observed),
	}
}

func (r *MaasMachineReconciler) saveMarkBrokenState(ctx context.Context, machineScope *scope.MachineScope, state markBrokenState) {
	raw, err := json.Marshal(state)
	if err != nil {
		return
	}
	mm := machineScope.MaasMachine
	if mm.Annotations[OutOfServiceHostMarkBrokenAnnotation] == string(raw) {
		return
	}
	patch := client.MergeFrom(mm.DeepCopy())
	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	mm.Annotations[OutOfServiceHostMarkBrokenAnnotation] = string(raw)
	if err := r.Patch(ctx, mm, patch); err != nil {
		machineScope.Error(err, "failed to record mark-Broken progress")
	}
}

func truncateError(s string) string {
	const max = 300
	if len(s) > max {
		return s[:max] + "…"
	}
	return s
}
