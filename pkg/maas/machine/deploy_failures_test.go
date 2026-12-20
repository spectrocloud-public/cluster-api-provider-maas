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
	"errors"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"github.com/spectrocloud/maas-client-go/maasclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
)

type fakeFailedMachine struct {
	maasclient.Machine
	id         string
	state      string
	markErr    error
	released   int
	marked     int
	markedWith string
}

func (f *fakeFailedMachine) SystemID() string                     { return f.id }
func (f *fakeFailedMachine) State() string                        { return f.state }
func (f *fakeFailedMachine) Releaser() maasclient.MachineReleaser { return fakeReleaser{m: f} }
func (f *fakeFailedMachine) MarkBroken(_ context.Context, comment string) (maasclient.Machine, error) {
	f.marked++
	f.markedWith = comment
	return f, f.markErr
}

type fakeReleaser struct {
	maasclient.MachineReleaser
	m *fakeFailedMachine
}

func (r fakeReleaser) Release(context.Context) (maasclient.Machine, error) {
	r.m.released++
	return r.m, nil
}

func deployFailureService() *Service {
	mm := &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Name: "hcp-worker", Namespace: "ns"}}
	return &Service{scope: &scope.MachineScope{Logger: logr.Discard(), MaasMachine: mm}}
}

var errFailedDeployment = errors.New("Unable to deploy machine: status: 409, message: Can't deploy a machine in Failed deployment state")

func TestIsMachineDeployFailure(t *testing.T) {
	for _, tc := range []struct {
		state string
		err   error
		want  bool
	}{
		{"Failed deployment", nil, true},
		{"Allocated", errFailedDeployment, true},
		{"Allocated", errors.New("failed to configure static IP: 10.0.0.5 is already in use"), false},
		{"Allocated", errors.New("context deadline exceeded"), false},
		{"Deployed", nil, false},
	} {
		if got := isMachineDeployFailure(tc.state, tc.err); got != tc.want {
			t.Errorf("isMachineDeployFailure(%q, %v) = %v, want %v", tc.state, tc.err, got, tc.want)
		}
	}
}

// First failure: release and move on. Second failure in a row of the same system ID:
// mark it Broken (not released) so MAAS does not hand it out again. A success
// resets the count.
func TestDeployFailureReleasesThenMarksBroken(t *testing.T) {
	s := deployFailureService()
	m := &fakeFailedMachine{id: "abc123", state: "Failed deployment"}

	err := s.handleMachineDeployFailure(context.Background(), m, errFailedDeployment)
	var dfe *DeployFailedError
	if !errors.As(err, &dfe) || dfe.Failures != 1 || dfe.MarkedBroken || m.released != 1 || m.marked != 0 {
		t.Fatalf("first failure must release: err=%v released=%d marked=%d", err, m.released, m.marked)
	}

	err = s.handleMachineDeployFailure(context.Background(), m, errFailedDeployment)
	if !errors.As(err, &dfe) || dfe.Failures != 2 || !dfe.MarkedBroken || m.released != 1 || m.marked != 1 {
		t.Fatalf("second failure in a row must mark Broken, not release: err=%v released=%d marked=%d", err, m.released, m.marked)
	}
	for _, want := range []string{"deploy failed 2 times in a row", "ns/hcp-worker", "Failed deployment"} {
		if !strings.Contains(m.markedWith, want) {
			t.Fatalf("Broken comment must contain %q: %q", want, m.markedWith)
		}
	}
	if !strings.Contains(err.Error(), "marked it Broken in MAAS") {
		t.Fatalf("the error must say it was marked Broken: %v", err)
	}

	if !ClearDeployFailures(s.scope.MaasMachine) || loadDeployFailure(s.scope.MaasMachine).Count != 0 {
		t.Fatal("a successful deploy must reset the machine's count")
	}
}

// Review on #474: only failures in a row count. A, B, A points to the image,
// userdata or network, not to A, so A must not be marked Broken.
func TestDeployFailureOnlyConsecutiveFailuresMarkBroken(t *testing.T) {
	s := deployFailureService()
	a := &fakeFailedMachine{id: "aaa"}
	b := &fakeFailedMachine{id: "bbb"}
	for _, m := range []*fakeFailedMachine{a, b, a} {
		_ = s.handleMachineDeployFailure(context.Background(), m, errFailedDeployment)
	}
	if a.marked != 0 || b.marked != 0 || a.released != 2 || b.released != 1 {
		t.Fatalf("A, B, A must release each time and mark nothing Broken: a.marked=%d b.marked=%d a.released=%d b.released=%d",
			a.marked, b.marked, a.released, b.released)
	}
	if got := loadDeployFailure(s.scope.MaasMachine); got.SystemID != "aaa" || got.Count != 1 {
		t.Fatalf("only the last machine and its streak are kept: %+v", got)
	}
	// Now A fails again in a row: that is two consecutive failures of A.
	_ = s.handleMachineDeployFailure(context.Background(), a, errFailedDeployment)
	if a.marked != 1 {
		t.Fatalf("A, A must mark A Broken: marked=%d", a.marked)
	}
}

// Review on #474 (follow-up): a successful deploy of any machine ends the
// streak. A fails, B deploys, B vanishes before its node joins and A comes back:
// A's next failure is its first in a row, so A is released, not marked Broken.
func TestDeployFailureSuccessOfAnotherMachineEndsStreak(t *testing.T) {
	s := deployFailureService()
	a := &fakeFailedMachine{id: "aaa"}
	_ = s.handleMachineDeployFailure(context.Background(), a, errFailedDeployment)
	if !ClearDeployFailures(s.scope.MaasMachine) {
		t.Fatal("B's successful deploy must clear A's streak")
	}
	_ = s.handleMachineDeployFailure(context.Background(), a, errFailedDeployment)
	if a.marked != 0 || a.released != 2 {
		t.Fatalf("A must be released again, not marked Broken: marked=%d released=%d", a.marked, a.released)
	}
	if ClearDeployFailures(&infrav1beta1.MaasMachine{}) {
		t.Fatal("nothing to clear must report false")
	}
}

// A 403 on Mark Broken moves on without retrying and without releasing the
// machine; any other Mark Broken error is retried on the same machine.
func TestDeployFailureMarkBrokenRefused(t *testing.T) {
	s := deployFailureService()
	s.scope.MaasMachine.Annotations = map[string]string{DeployFailuresAnnotation: `{"systemID":"abc123","count":1}`}
	m := &fakeFailedMachine{id: "abc123", markErr: errors.New("status: 403, message: forbidden")}
	err := s.handleMachineDeployFailure(context.Background(), m, errFailedDeployment)
	var dfe *DeployFailedError
	if !errors.As(err, &dfe) || dfe.MarkedBroken || dfe.MarkBrokenErr == nil || m.released != 0 {
		t.Fatalf("403 must move on without release or retry: err=%v released=%d", err, m.released)
	}

	s = deployFailureService()
	s.scope.MaasMachine.Annotations = map[string]string{DeployFailuresAnnotation: `{"systemID":"abc123","count":1}`}
	m = &fakeFailedMachine{id: "abc123", markErr: errors.New("status: 500, message: busy")}
	err = s.handleMachineDeployFailure(context.Background(), m, errFailedDeployment)
	if errors.As(err, &dfe) || err == nil || m.released != 0 {
		t.Fatalf("a transient Mark Broken error must be retried on the same machine: err=%v released=%d", err, m.released)
	}
}
