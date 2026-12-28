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
	"errors"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maasmachine "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/machine"
	maint "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

// PCP-8345: the orphan keeps its static IP in MAAS, and the replacement Machine
// gets the same address from the pool, so the orphan step frees it. Whatever the
// IP step reports, the VM is still orphaned and the event says what happened.
func TestOrphanReleasesStaticIP(t *testing.T) {
	const ip = "10.11.150.232"
	for _, tc := range []struct {
		name      string
		staticIP  string
		svc       fakeReleaseService
		wantCalls int
		wantEvent string
	}{
		{name: "released when the parent is off", staticIP: ip, svc: fakeReleaseService{ipReleased: true},
			wantCalls: 1, wantEvent: "static IP 10.11.150.232 released in MAAS, delete the VM before powering host-1 back on"},
		{name: "kept with the reason the service gives", staticIP: ip,
			svc:       fakeReleaseService{ipReason: `parent host-1 power is "on", not off; the VM may still be running`},
			wantCalls: 1, wantEvent: `static IP 10.11.150.232 kept: parent host-1 power is "on", not off`},
		{name: "a failed release is reported and does not block the orphan", staticIP: ip,
			svc:       fakeReleaseService{ipErr: errors.New("status: 403")},
			wantCalls: 1, wantEvent: "static IP 10.11.150.232 kept: status: 403"},
		{name: "no static IP, no call", wantCalls: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mm := deletingVM("cp", 31*time.Minute)
			if tc.staticIP != "" {
				mm.Spec.StaticIP = &infrav1beta1.StaticIPConfig{IP: tc.staticIP}
			}
			markEligibleSince(mm, 31*time.Minute)
			r, _ := newReleaseTestReconciler(t, mm, true)
			rec := record.NewFakeRecorder(20)
			r.Recorder = rec
			svc := tc.svc
			svc.parent = maasmachine.ParentHostInfo{SystemID: "host-1", Tags: []string{maint.TagHostNoSchedule}, PowerState: "off"}
			svc.releaseErr = errors.New("status: 500 UNHANDLED")
			if _, orphaned, err := runRelease(t, r, mm, &svc); err != nil || orphaned {
				t.Fatalf("submit must poll before orphaning: orphaned=%v err=%v", orphaned, err)
			}
			svc.state = infrav1beta1.MachineStateDeployed
			svc.releaseErr = nil
			got := allowReleaseNow(t, r, "cp")
			_, orphaned, err := runRelease(t, r, got, &svc)
			if err != nil || !orphaned {
				t.Fatalf("the VM must be orphaned whatever the IP step reports: orphaned=%v err=%v", orphaned, err)
			}
			if controllerutil.ContainsFinalizer(got, infrav1beta1.MachineFinalizer) {
				t.Fatal("finalizer was not removed")
			}
			if svc.ipCalls != tc.wantCalls {
				t.Fatalf("IP release calls=%d want %d", svc.ipCalls, tc.wantCalls)
			}
			if tc.wantCalls > 0 && (svc.lastIP != ip || svc.lastIPParent != "host-1") {
				t.Fatalf("released %q on parent %q", svc.lastIP, svc.lastIPParent)
			}
			event := orphanEvent(t, rec)
			if tc.wantEvent != "" && !strings.Contains(event, tc.wantEvent) {
				t.Fatalf("event %q does not contain %q", event, tc.wantEvent)
			}
			if tc.wantCalls == 0 && strings.Contains(event, "static IP") {
				t.Fatalf("event mentions a static IP the machine does not have: %q", event)
			}
		})
	}
}

func orphanEvent(t *testing.T, rec *record.FakeRecorder) string {
	t.Helper()
	for {
		select {
		case e := <-rec.Events:
			if strings.Contains(e, VMRecordOrphanedEvent) {
				return e
			}
		default:
			t.Fatal("no VMRecordOrphaned event")
			return ""
		}
	}
}
