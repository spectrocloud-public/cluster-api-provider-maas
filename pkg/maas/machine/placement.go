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
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/spectrocloud/maas-client-go/maasclient"
)

// Failure-aware placement (design 5.6, PCP-8306).
//
// Placement only skips vm-hosts that are not Deployed and powered on, or that
// carry a maintenance or noschedule tag. A vm-host whose node stays Ready while
// composing on it keeps failing (read-only filesystem, hung LXD, MAAS 500 for
// that vm-host) passes every filter and usually wins the ranking again, so each
// retry went back to it. The tracker remembers those failures:
//   - per VM: after one counted failure, that VM's next attempts avoid the
//     vm-host for ComposeCooldownBase;
//   - per cluster: ComposeFailureThreshold counted failures from any VM of the
//     cluster put the vm-host in cooldown for every VM of the cluster. A failure
//     after a cooldown ended starts a longer one; a successful compose clears it.
const (
	ComposeFailureThreshold = 3
	ComposeCooldownBase     = 5 * time.Minute
	ComposeCooldownMax      = time.Hour
)

// PlacementTracker is the failure memory consulted around host selection. A
// nil tracker means no memory: placement behaves as before.
type PlacementTracker interface {
	// Avoid returns the vm-hosts to avoid and until when, merged from this VM's
	// avoidance and the cluster's cooldowns.
	Avoid(ctx context.Context) map[string]time.Time
	// ComposeFailed records a failed compose on the vm-host when it counts as a
	// host failure. It reports whether it counted.
	ComposeFailed(ctx context.Context, hostID, hostName string, err error) bool
	// ComposeSucceeded clears the vm-host's failure memory.
	ComposeSucceeded(ctx context.Context, hostID, hostName string)
	// ReleaseFailed counts a MAAS 5xx while releasing a VM of the vm-host
	// toward the cluster cooldown. It reports whether it counted.
	ReleaseFailed(ctx context.Context, hostID, hostName string, err error) bool
	// AllHostsCoolingDown records whether placement had to fall back to a
	// vm-host in cooldown because every candidate was excluded.
	AllHostsCoolingDown(ctx context.Context, cooling bool, chosen string)
}

// ComposeError is returned when composing the VM on the selected vm-host
// failed, so the controller can report ComposeFailed with the host.
type ComposeError struct {
	HostID   string
	HostName string
	// Counted is true when the failure counts against the vm-host.
	Counted bool
	Err     error
}

func (e *ComposeError) Error() string {
	return fmt.Sprintf("compose on vm-host %s (%s) failed: %v", e.HostName, e.HostID, e.Err)
}

func (e *ComposeError) Unwrap() error { return e.Err }

var statusRE = regexp.MustCompile(`status: (\d{3})`)

// CountsAsHostFailure reports whether a compose error is evidence against the
// vm-host. Only MAAS server errors count. Client timeouts and connection errors
// say nothing about the host, a 4xx (including 409) is a request or state
// problem, and IP-pool exhaustion is a network problem.
func CountsAsHostFailure(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	lower := strings.ToLower(msg)
	for _, ipPool := range []string{"no more ip", "no available ip", "ip address is already in use", "ip address already allocated", "no ip addresses available"} {
		if strings.Contains(lower, ipPool) {
			return false
		}
	}
	code := httpStatus(err)
	return code >= 500 && code <= 599
}

// CooldownFor returns the cooldown for the given level (1 = first cooldown):
// ComposeCooldownBase doubled per level, capped at ComposeCooldownMax.
func CooldownFor(level int) time.Duration {
	d := ComposeCooldownBase
	for i := 1; i < level && d < ComposeCooldownMax; i++ {
		d *= 2
	}
	if d > ComposeCooldownMax {
		d = ComposeCooldownMax
	}
	return d
}

// HostKey is the key failure memory uses for a vm-host: the system ID of the
// machine backing it, so compose failures (seen through the vm-host) and VM
// release failures (seen through the VM's parent machine) count against the
// same host. It falls back to the vm-host ID when the host is unknown.
func HostKey(h maasclient.VMHost) string {
	if id := h.HostSystemID(); id != "" {
		return id
	}
	return h.SystemID()
}

// hostSelector picks a vm-host from the candidates.
type hostSelector func(hosts []maasclient.VMHost) (maasclient.VMHost, error)

// selectAvoiding runs the selector on the hosts that are not being avoided.
// When that finds nothing but some hosts were left out, it tries the avoided
// hosts one by one, the earliest-expiring first, so placement never stalls
// because every host is cooling down. fellBack reports that case.
func selectAvoiding(hosts []maasclient.VMHost, avoid map[string]time.Time, now time.Time, sel hostSelector) (host maasclient.VMHost, fellBack bool, err error) {
	var allowed, avoided []maasclient.VMHost
	for _, h := range hosts {
		if until, ok := avoid[HostKey(h)]; ok && until.After(now) {
			avoided = append(avoided, h)
			continue
		}
		allowed = append(allowed, h)
	}
	host, err = sel(allowed)
	if err == nil || len(avoided) == 0 {
		return host, false, err
	}
	sort.SliceStable(avoided, func(i, j int) bool {
		return avoid[HostKey(avoided[i])].Before(avoid[HostKey(avoided[j])])
	})
	for _, h := range avoided {
		if picked, serr := sel([]maasclient.VMHost{h}); serr == nil {
			return picked, true, nil
		}
	}
	return nil, false, err
}
