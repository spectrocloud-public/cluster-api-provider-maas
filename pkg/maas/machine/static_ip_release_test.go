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
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"k8s.io/klog/v2/klogr"

	mockclientset "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/client/mock"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
	"github.com/spectrocloud/maas-client-go/maasclient"
)

type fakeUser struct{ name, email string }

func (u fakeUser) IsSuperUser() bool { return false }
func (u fakeUser) UserName() string  { return u.name }
func (u fakeUser) IsLocal() bool     { return true }
func (u fakeUser) Email() string     { return u.email }

type fakeUsers struct {
	me  maasclient.User
	err error
}

func (f fakeUsers) List(context.Context) ([]maasclient.User, error) { return nil, nil }
func (f fakeUsers) WhoAmI(context.Context) (maasclient.User, error) { return f.me, f.err }

type fakeIPAddress struct {
	ip     string
	ifaces int
}

func (a fakeIPAddress) IP() net.IP { return net.ParseIP(a.ip) }
func (a fakeIPAddress) InterfaceSet() []maasclient.NetworkInterface {
	return make([]maasclient.NetworkInterface, a.ifaces)
}

type fakeIPAddresses struct {
	addr       maasclient.IPAddress
	getErr     error
	releaseErr error
	released   []string
}

func (f *fakeIPAddresses) List(context.Context, maasclient.Params) ([]maasclient.IPAddress, error) {
	return nil, nil
}
func (f *fakeIPAddresses) Get(context.Context, string) (maasclient.IPAddress, error) {
	return f.addr, f.getErr
}
func (f *fakeIPAddresses) GetAll(context.Context, string) (maasclient.IPAddress, error) {
	return f.addr, f.getErr
}
func (f *fakeIPAddresses) Release(_ context.Context, ip string) error {
	if f.releaseErr != nil {
		return f.releaseErr
	}
	f.released = append(f.released, ip)
	return nil
}
func (f *fakeIPAddresses) ForceRelease(context.Context, string) error {
	return errors.New("force release must never be used")
}

const leftIP = "10.0.0.103"

func leftoverService(t *testing.T, alloc maasclient.SubnetIPAddress, users fakeUsers, ips *fakeIPAddresses) *Service {
	t.Helper()
	ctrl := gomock.NewController(t)
	cs := mockclientset.NewMockClientSetInterface(ctrl)
	sn := freeSubnet()
	sn.allocs = map[int][]maasclient.SubnetIPAddress{7: {alloc}}
	cs.EXPECT().Subnets().Return(sn).AnyTimes()
	cs.EXPECT().IPRanges().Return(testIPRanges{}).AnyTimes()
	cs.EXPECT().Users().Return(users).AnyTimes()
	cs.EXPECT().IPAddresses().Return(ips).AnyTimes()
	return &Service{scope: &scope.MachineScope{Logger: klogr.New()}, maasClient: cs}
}

// PCP-8326: a static-IP VM deleted in MAAS leaves its address user-reserved by
// the CAPMAAS user with nothing attached. The availability check releases that
// leftover and lets the compose through; anything else is still a conflict.
func TestValidateStaticIPAvailableReleasesOwnLeftover(t *testing.T) {
	me := fakeUsers{me: fakeUser{name: "capmaas", email: "capmaas@example.com"}}
	ours := maasclient.SubnetIPAddress{IP: leftIP, AllocType: maasAllocTypeUserReserved, User: "capmaas"}
	unattached := func() *fakeIPAddresses { return &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP}} }
	for _, tc := range []struct {
		name         string
		alloc        maasclient.SubnetIPAddress
		users        fakeUsers
		ips          *fakeIPAddresses
		wantRelease  bool
		wantErr      string
		wantConflict bool
	}{
		{name: "our unattached reservation is released", alloc: ours, users: me, ips: unattached(), wantRelease: true},
		{name: "owner matched case-insensitively", users: me, ips: unattached(), wantRelease: true,
			alloc: maasclient.SubnetIPAddress{IP: leftIP, AllocType: maasAllocTypeUserReserved, User: "CAPMAAS"}},
		{name: "our email is not our username: a conflict", users: me, ips: unattached(), wantConflict: true,
			alloc: maasclient.SubnetIPAddress{IP: leftIP, AllocType: maasAllocTypeUserReserved, User: "capmaas@example.com"}},
		{name: "another owner is a conflict", users: me, ips: unattached(), wantConflict: true,
			alloc: maasclient.SubnetIPAddress{IP: leftIP, AllocType: maasAllocTypeUserReserved, User: "operator"}},
		{name: "a sticky allocation is a conflict", users: me, ips: unattached(), wantConflict: true,
			alloc: maasclient.SubnetIPAddress{IP: leftIP, AllocType: 1, User: "capmaas"}},
		{name: "an attached interface is a conflict", alloc: ours, users: me, wantConflict: true,
			ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP, ifaces: 1}}},
		{name: "whoami failing is retried", alloc: ours, users: fakeUsers{err: errors.New("503")}, ips: unattached(),
			wantErr: "could not read the MAAS user"},
		{name: "unreadable interfaces are retried", alloc: ours, users: me, ips: &fakeIPAddresses{getErr: errors.New("503")},
			wantErr: "could not read the interfaces"},
		{name: "a failed release is retried", alloc: ours, users: me,
			ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP}, releaseErr: errors.New("500")}, wantErr: "could not release"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := leftoverService(t, tc.alloc, tc.users, tc.ips)
			err := svc.validateStaticIPAvailable(context.Background(), leftIP)
			switch {
			case tc.wantRelease:
				if err != nil {
					t.Fatalf("the leftover must be released and the compose allowed: %v", err)
				}
			case tc.wantConflict:
				if err == nil || !strings.Contains(err.Error(), "already allocated") {
					t.Fatalf("want the conflict error, got %v", err)
				}
			default:
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("want %q, got %v", tc.wantErr, err)
				}
			}
			if released := len(tc.ips.released) == 1 && tc.ips.released[0] == leftIP; released != tc.wantRelease {
				t.Fatalf("released=%v want %v (%v)", released, tc.wantRelease, tc.ips.released)
			}
		})
	}
}

// fakeMAAS serves the MAAS API endpoints the static IP release walks through,
// with the request shapes and JSON fields MAAS uses, so the real maas-client-go
// client (whoami included) is exercised end to end.
type fakeMAAS struct {
	whoamiUser string
	owner      string
	attached   bool
	released   []string
	whoamiHits int
	requests   []string
}

func (f *fakeMAAS) handler(t *testing.T) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "OAuth ") {
			t.Errorf("%s %s sent without OAuth", r.Method, r.URL)
		}
		q := r.URL.Query()
		f.requests = append(f.requests, r.Method+" "+r.URL.Path+"?op="+q.Get("op"))
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/MAAS/api/2.0/users/" && q.Get("op") == "whoami":
			f.whoamiHits++
			fmt.Fprintf(w, `{"is_superuser": true, "username": %q, "email": "someone@example.com", "is_local": true, "resource_uri": "/MAAS/api/2.0/users/x/"}`, f.whoamiUser)
		case r.Method == http.MethodGet && r.URL.Path == "/MAAS/api/2.0/subnets/":
			fmt.Fprint(w, `[{"id": 7, "name": "mgmt", "space": "undefined", "cidr": "10.0.0.0/24", "vlan": {"id": 1, "vid": 0, "name": "untagged", "fabric": "fabric-0"}}]`)
		case r.Method == http.MethodGet && r.URL.Path == "/MAAS/api/2.0/subnets/7/" && q.Get("op") == "ip_addresses":
			if q.Get("with_username") != "1" {
				t.Errorf("ip_addresses must ask for usernames, got %q", r.URL.RawQuery)
			}
			if len(f.released) > 0 {
				fmt.Fprint(w, `[]`)
				return
			}
			fmt.Fprintf(w, `[{"ip": %q, "alloc_type": 4, "created": "2026-12-22T16:39:14", "updated": "2026-12-22T16:39:14", "user": %q}]`, leftIP, f.owner)
		case r.Method == http.MethodGet && r.URL.Path == "/MAAS/api/2.0/ipaddresses/" && q.Get("ip") == leftIP:
			ifaces := "[]"
			if f.attached {
				ifaces = `[{"id": 11, "name": "eth1", "type": "physical", "links": []}]`
			}
			fmt.Fprintf(w, `[{"ip": %q, "alloc_type": 4, "alloc_type_name": "User reserved", "interface_set": %s}]`, leftIP, ifaces)
		case r.Method == http.MethodPost && r.URL.Path == "/MAAS/api/2.0/ipaddresses/":
			_ = r.ParseForm()
			if r.Form.Get("op") != "release" || r.Form.Get("ip") != leftIP || r.Form.Get("force") != "" {
				t.Errorf("unexpected release request: %v", r.Form)
			}
			f.released = append(f.released, r.Form.Get("ip"))
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/MAAS/api/2.0/subnets/7/" && q.Get("op") == "unreserved_ip_ranges":
			fmt.Fprint(w, `[{"start": "10.0.0.2", "end": "10.0.0.254", "num_addresses": 253}]`)
		default:
			t.Errorf("unexpected MAAS request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	})
}

// PCP-8326 review: whoami had never been called by CAPMAAS and maas-client-go
// only covers it with a live-MAAS integration test. Run the real client against
// a fake MAAS so the whoami request and its username decoding, and the owner
// compare against the ip_addresses "user" field, are covered by a unit test.
func TestValidateStaticIPAvailableWithRealMAASClient(t *testing.T) {
	for _, tc := range []struct {
		name        string
		whoami      string
		owner       string
		attached    bool
		wantRelease bool
	}{
		{name: "whoami username equals the reservation owner: released", whoami: "capmaas@example.com", owner: "capmaas@example.com", wantRelease: true},
		{name: "another owner: conflict", whoami: "capmaas", owner: "operator"},
		{name: "attached interface: conflict", whoami: "capmaas", owner: "capmaas", attached: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			maas := &fakeMAAS{whoamiUser: tc.whoami, owner: tc.owner, attached: tc.attached}
			srv := httptest.NewServer(maas.handler(t))
			defer srv.Close()
			svc := &Service{
				scope:      &scope.MachineScope{Logger: klogr.New()},
				maasClient: maasclient.NewAuthenticatedClientSet(srv.URL+"/MAAS", "consumer:token:secret"),
			}

			err := svc.validateStaticIPAvailable(context.Background(), leftIP)

			if maas.whoamiHits != 1 {
				t.Fatalf("whoami must be asked exactly once, got %d (requests %v)", maas.whoamiHits, maas.requests)
			}
			if tc.wantRelease {
				if err != nil || len(maas.released) != 1 {
					t.Fatalf("want released and allowed: err=%v released=%v requests=%v", err, maas.released, maas.requests)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "already allocated") || len(maas.released) != 0 {
				t.Fatalf("want a conflict and no release: err=%v released=%v", err, maas.released)
			}
		})
	}
}
