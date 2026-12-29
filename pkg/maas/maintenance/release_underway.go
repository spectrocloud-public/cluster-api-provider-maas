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

package maintenance

import (
	"fmt"

	"github.com/spectrocloud/maas-client-go/maasclient"
)

// MAAS status names and event types used to tell that a VM's release is
// already under way.
const (
	maasStatusDeployed         = "Deployed"
	maasStatusReleasing        = "Releasing"
	maasStatusDiskErasing      = "Disk erasing"
	maasStatusFailedReleasing  = "Failed releasing"
	maasEventDeployed          = "Deployed"
	maasEventReleasing         = "Releasing"
	ReleaseUnderwayEventsLimit = 100
)

// ReleaseUnderwayFromStatus reports whether a MAAS status alone shows that the
// machine's release has started: Releasing, Disk erasing or Failed releasing.
func ReleaseUnderwayFromStatus(status string) (bool, string) {
	switch status {
	case maasStatusReleasing, maasStatusDiskErasing, maasStatusFailedReleasing:
		return true, fmt.Sprintf("MAAS status is %s", status)
	}
	return false, ""
}

// NeedsReleaseEvents reports whether the event log must be read to decide: only a
// machine MAAS still shows as Deployed can hide a release attempt.
func NeedsReleaseEvents(status string) bool {
	return status == maasStatusDeployed
}

// ReleaseUnderwayFromEvents reports whether a Deployed machine's event log shows
// a release attempted since it was last deployed (PCP-8361). MAAS refuses the
// release of a pod VM whose LXD host is unreachable with a 500 and keeps the
// status Deployed, but it logs a "Releasing" event for each attempt (lab,
// MAAS 3.6: Deployed for 30m across five refused releases). events must be
// newest first, as the MAAS events API returns them. A log with neither event
// in range, or an empty one, is not proof of a release.
func ReleaseUnderwayFromEvents(events []maasclient.Event) (bool, string) {
	for _, ev := range events {
		switch ev.Type {
		case maasEventDeployed:
			return false, ""
		case maasEventReleasing:
			return true, fmt.Sprintf("a release was attempted at %s and MAAS still shows it Deployed", ev.Created)
		}
	}
	return false, ""
}
