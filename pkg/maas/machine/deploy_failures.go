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

package machine

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/spectrocloud/maas-client-go/maasclient"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
)

// Bare-metal deploy failures (design 5.6, PCP-8306).
//
// When MAAS accepts a deploy but the deployment then fails, the machine is left
// in "Failed deployment" and the next reconcile reaches it again through the
// stored system ID. Deploying it again is refused, the deploy cleanup releases
// it back to Ready, and MAAS can hand the same bad machine out again, so the
// Machine kept cycling through it. Failures are now counted per system ID: the
// first one releases the machine and allocates another, as before; a second
// failure of the same system ID marks it Broken in MAAS instead of releasing
// it, so it is not allocated again.
const (
	// DeployFailuresAnnotation records deploy failures per MAAS system ID as a
	// JSON map of system ID to count.
	DeployFailuresAnnotation = "maas.lxd.io/deploy-failures"
	// DeployFailuresBeforeBroken is the failure count at which a machine is
	// marked Broken rather than released.
	DeployFailuresBeforeBroken = 2

	machineStateFailedDeployment = "Failed deployment"
)

// DeployFailedError reports a deploy that failed on the machine itself. The
// stored system ID has been cleared, so the next reconcile allocates another
// machine.
type DeployFailedError struct {
	SystemID     string
	Failures     int
	MarkedBroken bool
	// MarkBrokenErr is set when marking the machine Broken was refused (403);
	// the machine was left as it is and not retried.
	MarkBrokenErr error
	Err           error
}

func (e *DeployFailedError) Error() string {
	action := "released it; allocating another machine"
	switch {
	case e.MarkedBroken:
		action = "marked it Broken in MAAS so it is not allocated again; allocating another machine"
	case e.MarkBrokenErr != nil:
		action = fmt.Sprintf("marking it Broken was refused (%v); left it as it is and allocating another machine", e.MarkBrokenErr)
	}
	return fmt.Sprintf("deploy of machine %s failed (failure %d): %v; %s", e.SystemID, e.Failures, e.Err, action)
}

func (e *DeployFailedError) Unwrap() error { return e.Err }

// isMachineDeployFailure reports whether the error or the machine state shows
// that the deployment itself failed, as opposed to an error on our side (a
// static IP conflict, a request that never reached MAAS). Only these count
// toward marking a machine Broken.
func isMachineDeployFailure(state string, err error) bool {
	if strings.EqualFold(strings.TrimSpace(state), machineStateFailedDeployment) {
		return true
	}
	return err != nil && strings.Contains(strings.ToLower(err.Error()), strings.ToLower(machineStateFailedDeployment))
}

// httpStatus extracts a MAAS HTTP status from an error message, or 0.
func httpStatus(err error) int {
	if err == nil {
		return 0
	}
	m := statusRE.FindStringSubmatch(err.Error())
	if m == nil {
		return 0
	}
	code, _ := strconv.Atoi(m[1])
	return code
}

func deployFailures(mm *infrav1beta1.MaasMachine) map[string]int {
	out := map[string]int{}
	if mm == nil || mm.Annotations[DeployFailuresAnnotation] == "" {
		return out
	}
	_ = json.Unmarshal([]byte(mm.Annotations[DeployFailuresAnnotation]), &out)
	return out
}

func setDeployFailures(mm *infrav1beta1.MaasMachine, failures map[string]int) {
	if len(failures) == 0 {
		delete(mm.Annotations, DeployFailuresAnnotation)
		return
	}
	raw, _ := json.Marshal(failures)
	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	mm.Annotations[DeployFailuresAnnotation] = string(raw)
}

// recordDeployFailure increments and returns the failure count for systemID.
func recordDeployFailure(mm *infrav1beta1.MaasMachine, systemID string) int {
	f := deployFailures(mm)
	f[systemID]++
	setDeployFailures(mm, f)
	return f[systemID]
}

// ClearDeployFailures forgets systemID's failures after a successful deploy.
// It reports whether anything was removed.
func ClearDeployFailures(mm *infrav1beta1.MaasMachine, systemID string) bool {
	f := deployFailures(mm)
	if _, ok := f[systemID]; !ok {
		return false
	}
	delete(f, systemID)
	setDeployFailures(mm, f)
	return true
}

// handleMachineDeployFailure counts a deploy failure of m and either releases it
// (first failure) or marks it Broken (second failure of the same system ID). It
// returns a *DeployFailedError when the caller should clear the stored IDs and
// allocate another machine, or a plain error when marking Broken failed
// transiently and should be retried on the same machine.
func (s *Service) handleMachineDeployFailure(ctx context.Context, m maasclient.Machine, cause error) error {
	mm := s.scope.MaasMachine
	id := m.SystemID()
	n := recordDeployFailure(mm, id)
	dfe := &DeployFailedError{SystemID: id, Failures: n, Err: cause}
	if n < DeployFailuresBeforeBroken {
		s.scope.Info("Machine failed to deploy; releasing it and allocating another", "system-id", id, "failures", n)
		if _, err := m.Releaser().Release(ctx); err != nil {
			s.scope.Error(err, "Unable to release machine that failed to deploy", "system-id", id)
		}
		return dfe
	}
	comment := fmt.Sprintf("CAPMAAS: deploy failed %d times for MaasMachine %s/%s (last: %s); marked Broken so it is not allocated again. Inspect it before marking it fixed.",
		n, mm.Namespace, mm.Name, truncate(cause.Error(), 200))
	if _, err := m.MarkBroken(ctx, comment); err != nil {
		if httpStatus(err) == 403 {
			// Not allowed to mark it Broken: leave the machine as it is (not
			// released, so not handed out again) and move on without retrying.
			s.scope.Info("Marking a failed machine Broken was refused; allocating another without retrying", "system-id", id)
			dfe.MarkBrokenErr = err
			return dfe
		}
		s.scope.Error(err, "Unable to mark failed machine Broken; will retry", "system-id", id)
		return fmt.Errorf("mark machine %s Broken after %d deploy failures: %w", id, n, err)
	}
	s.scope.Info("Machine failed to deploy again; marked Broken in MAAS", "system-id", id, "failures", n)
	dfe.MarkedBroken = true
	return dfe
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
