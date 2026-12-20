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
	"errors"
	"testing"
	"time"

	"github.com/spectrocloud/maas-client-go/maasclient"
)

func TestCountsAsHostFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"maas 500", errors.New("status: 500, message: Failed talking to pod: read-only file system"), true},
		{"maas 503", errors.New("status: 503, message: Unable to connect to LXD"), true},
		{"wrapped 500", errors.New("failed to compose VM on LXD host: status: 500, message: x"), true},
		{"client timeout", errors.New("context deadline exceeded"), false},
		{"connection refused", errors.New("dial tcp 10.0.0.1:5240: connect: connection refused"), false},
		{"409 conflict", errors.New("status: 409, message: Machine is in Failed deployment"), false},
		{"400 network mismatch", errors.New("status: 400, message: pod does not match the specified networks"), false},
		{"ip pool on 503", errors.New("status: 503, message: No more IPs available in subnet"), false},
		{"nil", nil, false},
	} {
		if got := CountsAsHostFailure(tc.err); got != tc.want {
			t.Errorf("%s: CountsAsHostFailure = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestCooldownFor(t *testing.T) {
	for level, want := range map[int]time.Duration{1: 5 * time.Minute, 2: 10 * time.Minute, 3: 20 * time.Minute, 5: time.Hour, 9: time.Hour} {
		if got := CooldownFor(level); got != want {
			t.Errorf("CooldownFor(%d) = %s, want %s", level, got, want)
		}
	}
}

type fakeHost struct {
	maasclient.VMHost
	id string
}

func (f fakeHost) SystemID() string     { return "pod-" + f.id }
func (f fakeHost) HostSystemID() string { return f.id }

// pickFirst stands in for the real selector: it picks the first candidate.
func pickFirst(hosts []maasclient.VMHost) (maasclient.VMHost, error) {
	if len(hosts) == 0 {
		return nil, errors.New("no LXD hosts available")
	}
	return hosts[0], nil
}

func TestSelectAvoiding(t *testing.T) {
	now := time.Now()
	a, b, c := fakeHost{id: "a"}, fakeHost{id: "b"}, fakeHost{id: "c"}
	hosts := []maasclient.VMHost{a, b, c}

	// An avoided host is skipped even when the ranking would pick it first.
	got, fellBack, err := selectAvoiding(hosts, map[string]time.Time{"a": now.Add(time.Minute)}, now, pickFirst)
	if err != nil || fellBack || HostKey(got) != "b" {
		t.Fatalf("got %v fellBack=%v err=%v, want b", got, fellBack, err)
	}

	// An expired avoidance no longer applies.
	got, _, _ = selectAvoiding(hosts, map[string]time.Time{"a": now.Add(-time.Minute)}, now, pickFirst)
	if HostKey(got) != "a" {
		t.Fatalf("expired avoidance must not apply, got %s", HostKey(got))
	}

	// Every host avoided: placement does not stall; it tries the host whose
	// cooldown ends first.
	avoid := map[string]time.Time{"a": now.Add(3 * time.Minute), "b": now.Add(time.Minute), "c": now.Add(2 * time.Minute)}
	got, fellBack, err = selectAvoiding(hosts, avoid, now, pickFirst)
	if err != nil || !fellBack || HostKey(got) != "b" {
		t.Fatalf("got %v fellBack=%v err=%v, want b (earliest expiry)", got, fellBack, err)
	}

	// Nothing to fall back to: the selector's error is returned.
	if _, _, err := selectAvoiding(nil, nil, now, pickFirst); err == nil {
		t.Fatal("no hosts must return the selector error")
	}
}

// Failure memory is keyed by the machine backing the vm-host, so release
// failures seen through a VM's parent machine count against the same host.
func TestHostKeyUsesBackingMachine(t *testing.T) {
	if got := HostKey(fakeHost{id: "dmeten"}); got != "dmeten" {
		t.Fatalf("HostKey = %q, want the backing machine's system ID", got)
	}
	if got := HostKey(fakeHost{}); got != "pod-" {
		t.Fatalf("HostKey must fall back to the vm-host ID, got %q", got)
	}
}
