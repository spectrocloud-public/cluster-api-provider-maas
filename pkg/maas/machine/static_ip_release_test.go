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
	"net"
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
