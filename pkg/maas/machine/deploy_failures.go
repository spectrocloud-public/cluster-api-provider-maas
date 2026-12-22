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
	"errors"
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
// Machine kept cycling through it. Consecutive failures of the same machine are
// now counted: the first one releases the machine and allocates another, as
// before; if the same system ID fails again in a row it is marked Broken in MAAS
// instead of being released, so it is not allocated again. A failure of another
// machine in between resets the count (that pattern points to the image,
// userdata or network, not to one machine).
const (
	// DeployFailuresAnnotation records the machine that failed to deploy most
	// recently and how many times in a row: {"systemID": "...", "count": N}.
	DeployFailuresAnnotation = "maas.lxd.io/deploy-failures"
	// DeployFailuresBeforeBroken is the number of consecutive failures of the
	// same machine at which it is marked Broken rather than released.
	DeployFailuresBeforeBroken = 2

	machineStateFailedDeployment = "Failed deployment"
)

// ErrStaleSystemID is returned when the MaasMachine's stored system ID no
// longer exists in MAAS (404). The stored IDs have been cleared, so the next
// reconcile allocates (or composes) a new machine (design 5.6 step 4).
var ErrStaleSystemID = errors.New("stored machine no longer exists in MAAS")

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

// httpStatus returns the MAAS HTTP status carried by err, or 0. It prefers the
// typed status from maas-client-go and falls back to the "status: NNN" text for
// errors that were flattened into a string on the way.
func httpStatus(err error) int {
	if err == nil {
		return 0
	}
	if code, ok := maasclient.HTTPStatus(err); ok {
		return code
	}
	m := statusRE.FindStringSubmatch(err.Error())
	if m == nil {
		return 0
	}
	code, _ := strconv.Atoi(m[1])
	return code
}

// lastDeployFailure is the machine that failed most recently and how many
// times in a row it has failed. A failure of a different machine replaces it,
// so only consecutive failures of the same machine count: a sequence like A, B,
// A points to the image, userdata or network, not to A.
type lastDeployFailure struct {
	SystemID string `json:"systemID"`
	Count    int    `json:"count"`
}

func loadDeployFailure(mm *infrav1beta1.MaasMachine) lastDeployFailure {
	var f lastDeployFailure
	if mm != nil && mm.Annotations[DeployFailuresAnnotation] != "" {
		_ = json.Unmarshal([]byte(mm.Annotations[DeployFailuresAnnotation]), &f)
	}
	return f
}

func saveDeployFailure(mm *infrav1beta1.MaasMachine, f lastDeployFailure) {
	if f.SystemID == "" || f.Count == 0 {
		delete(mm.Annotations, DeployFailuresAnnotation)
		return
	}
	raw, _ := json.Marshal(f)
	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	mm.Annotations[DeployFailuresAnnotation] = string(raw)
}

// recordDeployFailure returns how many times in a row systemID has now failed.
func recordDeployFailure(mm *infrav1beta1.MaasMachine, systemID string) int {
	f := loadDeployFailure(mm)
	if f.SystemID != systemID {
		f = lastDeployFailure{SystemID: systemID}
	}
	f.Count++
	saveDeployFailure(mm, f)
	return f.Count
}

// ClearDeployFailures forgets the failure streak after any machine deploys
// successfully: a success in between means the failures were not in a row.
// It reports whether anything was removed.
func ClearDeployFailures(mm *infrav1beta1.MaasMachine) bool {
	if _, ok := mm.Annotations[DeployFailuresAnnotation]; !ok {
		return false
	}
	delete(mm.Annotations, DeployFailuresAnnotation)
	return true
}

// handleMachineDeployFailure counts a deploy failure of m and either releases it
// or, on its second failure in a row, marks it Broken. It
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
	comment := fmt.Sprintf("CAPMAAS: deploy failed %d times in a row for MaasMachine %s/%s (last: %s); marked Broken so it is not allocated again. Inspect it before marking it fixed.",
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

// clearStaleSystemID handles a read of the stored system ID that MAAS answers
// with 404 (the record was deleted). Before this, every reconcile read the
// same missing record and failed, so the MaasMachine never got a machine. It
// clears the stored IDs so the next reconcile allocates or composes another,
// and returns ErrStaleSystemID. The scope patch at the end of the reconcile
// persists the change.
//
// It only does this while the CAPI Machine has never had a node: changing the
// provider ID of a Machine whose node joined would break the Machine-to-node
// mapping, so that case keeps the error for an operator. It returns nil when
// err is not a 404 or the IDs must be kept.
func (s *Service) clearStaleSystemID(systemID string, err error) error {
	if httpStatus(err) != 404 && !strings.Contains(strings.ToLower(err.Error()), "no machine matches") {
		return nil
	}
	if s.scope.Machine != nil && s.scope.Machine.Status.NodeRef.Name != "" {
		s.scope.Info("Stored machine no longer exists in MAAS, but the node already joined; keeping it for an operator", "system-id", systemID)
		return nil
	}
	s.scope.Info("Stored machine no longer exists in MAAS; clearing it to allocate another", "system-id", systemID)
	s.scope.MaasMachine.Spec.ProviderID = nil
	s.scope.MaasMachine.Spec.SystemID = nil
	// MAAS keeps a deleted VM's static IP reserved; release it before the next
	// compose (PCP-8326).
	s.markStaticIPReleasePending()
	return fmt.Errorf("%w: %s; cleared the stored ID, allocating another machine", ErrStaleSystemID, systemID)
}
