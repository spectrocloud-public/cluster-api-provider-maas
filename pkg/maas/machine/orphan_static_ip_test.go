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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/klog/v2/klogr"

	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
	"github.com/spectrocloud/maas-client-go/maasclient"
)

const orphanIP = "10.11.150.232"

// orphanMAAS serves the MAAS endpoints ReleaseOrphanStaticIP walks through,
// in the shapes MAAS 3.6 returned in the PCP-8345 lab run, so the real
// maas-client-go client is exercised end to end.
type orphanMAAS struct {
	power      string // "" -> the power query fails as MAAS does when the BMC or LXD is unreachable
	vmIPs      []string
	releaseSts int
	released   []string
	refused    int
	requests   []string
}

func (f *orphanMAAS) handler(t *testing.T) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "OAuth ") {
			t.Errorf("%s %s sent without OAuth", r.Method, r.URL)
		}
		f.requests = append(f.requests, r.Method+" "+r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/MAAS/api/2.0/machines/host-1/op-query_power_state":
			if f.power == "" {
				w.WriteHeader(http.StatusServiceUnavailable)
				fmt.Fprint(w, "Failed to query node's BMC - Connection timed out while performing power action.")
				return
			}
			fmt.Fprintf(w, `{"state": %q}`, f.power)
		case r.Method == http.MethodGet && r.URL.Path == "/MAAS/api/2.0/machines/vm-1/":
			ips := "[]"
			if len(f.vmIPs) > 0 && len(f.released) == 0 {
				ips = `["` + strings.Join(f.vmIPs, `","`) + `"]`
			}
			fmt.Fprintf(w, `{"system_id": "vm-1", "hostname": "vm-wlc-cp-z4r6z", "status_name": "Deployed", "power_state": "error", "ip_addresses": %s, "tag_names": ["virtual", "maas-lxd-orphaned"], "parent": {"system_id": "host-1"}}`, ips)
		case r.Method == http.MethodPost && r.URL.Path == "/MAAS/api/2.0/ipaddresses/":
			_ = r.ParseForm()
			if r.Form.Get("op") != "release" || r.Form.Get("ip") != orphanIP || r.Form.Get("force") != "true" {
				t.Errorf("unexpected release request: %v", r.Form)
			}
			if f.releaseSts != 0 {
				f.refused++
				w.WriteHeader(f.releaseSts)
				fmt.Fprint(w, "forbidden")
				return
			}
			f.released = append(f.released, r.Form.Get("ip"))
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected MAAS request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	})
}

// PCP-8345: the orphan's static IP is force-released only while the parent's
// power controller reports the host off and the address is still on the VM.
func TestReleaseOrphanStaticIPWithRealMAASClient(t *testing.T) {
	for _, tc := range []struct {
		name         string
		maas         orphanMAAS
		ip           string
		wantReleased bool
		wantReason   string
		wantErr      string
	}{
		{name: "parent off, IP on the VM: force-released", maas: orphanMAAS{power: "off", vmIPs: []string{orphanIP}}, ip: orphanIP, wantReleased: true},
		{name: "parent on: kept, the VM may be running", maas: orphanMAAS{power: "on", vmIPs: []string{orphanIP}}, ip: orphanIP,
			wantReason: `power is "on", not off`},
		{name: "parent power unreadable (BMC unreachable): kept", maas: orphanMAAS{vmIPs: []string{orphanIP}}, ip: orphanIP,
			wantReason: "power could not be read"},
		{name: "IP not on the VM: never force-released", maas: orphanMAAS{power: "off", vmIPs: []string{"10.11.150.9"}}, ip: orphanIP,
			wantReason: "is not on VM vm-1"},
		// maas-client-go does not surface the HTTP status of a POST, so a refused
		// release (no admin key) is caught by reading the VM back.
		{name: "a refused release is an error", maas: orphanMAAS{power: "off", vmIPs: []string{orphanIP}, releaseSts: http.StatusForbidden}, ip: orphanIP,
			wantErr: "MAAS did not release static IP"},
		{name: "no static IP: nothing asked", ip: "", wantReason: "no static IP"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			maas := tc.maas
			srv := httptest.NewServer(maas.handler(t))
			defer srv.Close()
			svc := &Service{
				scope:      &scope.MachineScope{Logger: klogr.New()},
				maasClient: maasclient.NewAuthenticatedClientSet(srv.URL+"/MAAS", "consumer:token:secret"),
			}

			released, reason, err := svc.ReleaseOrphanStaticIP(context.Background(), "vm-1", "host-1", tc.ip, 10*time.Second)

			switch {
			case tc.wantErr != "":
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || released {
					t.Fatalf("want error %q, got released=%v err=%v", tc.wantErr, released, err)
				}
			case err != nil:
				t.Fatalf("unexpected error: %v (requests %v)", err, maas.requests)
			case released != tc.wantReleased:
				t.Fatalf("released=%v want %v (reason %q, requests %v)", released, tc.wantReleased, reason, maas.requests)
			case !strings.Contains(reason, tc.wantReason):
				t.Fatalf("reason %q does not contain %q", reason, tc.wantReason)
			}
			if got := len(maas.released) == 1; got != tc.wantReleased {
				t.Fatalf("MAAS saw released=%v want %v (requests %v)", maas.released, tc.wantReleased, maas.requests)
			}
		})
	}
}

// PCP-8352: the orphan decision reads the parent's power live from its power
// controller, and an unreachable BMC is an error, never "off".
func TestQueryHostPowerWithRealMAASClient(t *testing.T) {
	for _, tc := range []struct {
		name    string
		power   string
		want    string
		wantErr bool
	}{
		{name: "off", power: "off", want: "off"},
		{name: "on", power: "on", want: "on"},
		{name: "BMC unreachable", power: "", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			maas := orphanMAAS{power: tc.power}
			srv := httptest.NewServer(maas.handler(t))
			defer srv.Close()
			svc := &Service{
				scope:      &scope.MachineScope{Logger: klogr.New()},
				maasClient: maasclient.NewAuthenticatedClientSet(srv.URL+"/MAAS", "consumer:token:secret"),
			}
			got, err := svc.QueryHostPower(context.Background(), "host-1", 10*time.Second)
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("power=%q err=%v, want %q (error %v)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}

// PCP-8345: an address assigned to a machine's interface cannot be released the
// plain way, so the compose error names the orphan case and the force release.
func TestStaticIPConflictErrorNamesTheOrphanCase(t *testing.T) {
	me := fakeUsers{me: fakeUser{name: "capmaas"}}
	assigned := maasclient.SubnetIPAddress{IP: leftIP, AllocType: maasAllocTypeSticky, User: "capmaas"}
	err := leftoverService(t, assigned, me, &fakeIPAddresses{}).validateStaticIPAvailable(context.Background(), leftIP)
	for _, want := range []string{"already allocated", "maas-lxd-orphaned", "ipaddresses release ip=" + leftIP + " force=true", "before its host is powered back on", "first confirm its host is powered off"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error %v does not contain %q", err, want)
		}
	}
	reserved := maasclient.SubnetIPAddress{IP: leftIP, AllocType: maasAllocTypeUserReserved, User: "operator"}
	err = leftoverService(t, reserved, me, &fakeIPAddresses{}).validateStaticIPAvailable(context.Background(), leftIP)
	if err == nil || !strings.Contains(err.Error(), "release the address in MAAS") || strings.Contains(err.Error(), "force=true") {
		t.Fatalf("a reservation keeps the plain advice: %v", err)
	}
}
