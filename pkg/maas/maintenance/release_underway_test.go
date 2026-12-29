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
	"strings"
	"testing"

	"github.com/spectrocloud/maas-client-go/maasclient"
)

func TestReleaseUnderwayFromStatus(t *testing.T) {
	for _, tc := range []struct {
		status string
		want   bool
	}{
		{"Releasing", true},
		{"Disk erasing", true},
		{"Failed releasing", true},
		{"Deployed", false},
		{"Ready", false}, // a newly composed CP VM is tagged while still Ready
		{"Deploying", false},
		{"", false},
	} {
		got, reason := ReleaseUnderwayFromStatus(tc.status)
		if got != tc.want || (got && !strings.Contains(reason, tc.status)) {
			t.Errorf("ReleaseUnderwayFromStatus(%q) = %v, %q; want %v", tc.status, got, reason, tc.want)
		}
	}
	if !NeedsReleaseEvents("Deployed") || NeedsReleaseEvents("Ready") || NeedsReleaseEvents("Releasing") {
		t.Error("only a Deployed machine needs its event log read")
	}
}

func TestReleaseUnderwayFromEvents(t *testing.T) {
	ev := func(types ...string) []maasclient.Event {
		out := make([]maasclient.Event, 0, len(types))
		for i, typ := range types {
			out = append(out, maasclient.Event{ID: 100 - i, Type: typ, Created: "Tue, 29 Dec. 2026 06:26:37"})
		}
		return out
	}
	for _, tc := range []struct {
		name   string
		events []maasclient.Event
		want   bool
	}{
		// Newest first, as the lab VM's log read while its LXD host was down.
		{name: "refused releases after deploy", want: true,
			events: ev("Failed to query node's BMC", "Releasing", "Releasing", "Deployed", "Image Deployed", "Rebooting")},
		{name: "deployed with no release since", want: false,
			events: ev("Failed to query node's BMC", "Deployed", "Image Deployed")},
		{name: "released and redeployed later", want: false,
			events: ev("Deployed", "Image Deployed", "Deploying", "Released", "Releasing", "Deployed")},
		{name: "Image Deployed is not the Deployed event", want: true,
			events: ev("Releasing", "Image Deployed")},
		{name: "neither event in range", want: false,
			events: ev("Failed to query node's BMC", "Failed to query node's BMC")},
		{name: "empty log", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := ReleaseUnderwayFromEvents(tc.events)
			if got != tc.want {
				t.Fatalf("ReleaseUnderwayFromEvents = %v (%q), want %v", got, reason, tc.want)
			}
			if got && !strings.Contains(reason, "still shows it Deployed") {
				t.Fatalf("reason %q", reason)
			}
		})
	}
}
