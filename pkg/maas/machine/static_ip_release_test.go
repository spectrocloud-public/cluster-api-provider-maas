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
	"testing"

	"github.com/golang/mock/gomock"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2/klogr"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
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

func leftoverService(t *testing.T, allocs []maasclient.SubnetIPAddress, users fakeUsers, ips *fakeIPAddresses, pending string, listErr error) (*Service, *infrav1beta1.MaasMachine) {
	t.Helper()
	ctrl := gomock.NewController(t)
	cs := mockclientset.NewMockClientSetInterface(ctrl)
	sn := freeSubnet()
	sn.allocs = map[int][]maasclient.SubnetIPAddress{7: allocs}
	sn.listErr = listErr
	cs.EXPECT().Subnets().Return(sn).AnyTimes()
	cs.EXPECT().Users().Return(users).AnyTimes()
	cs.EXPECT().IPAddresses().Return(ips).AnyTimes()
	mm := &infrav1beta1.MaasMachine{
		ObjectMeta: v1.ObjectMeta{Annotations: map[string]string{}},
		Spec:       infrav1beta1.MaasMachineSpec{StaticIP: &infrav1beta1.StaticIPConfig{IP: leftIP}},
	}
	if pending != "" {
		mm.Annotations[StaticIPReleasePendingAnnotation] = pending
	}
	return &Service{scope: &scope.MachineScope{Logger: klogr.New(), MaasMachine: mm}, maasClient: cs}, mm
}

// PCP-8326: a static-IP VM deleted in MAAS leaves its address user-reserved by
// the CAPMAAS user with nothing attached. Only that exact leftover is released;
// anything else is left for the availability check to report.
func TestReleaseStaticIPLeftByDeletedVM(t *testing.T) {
	me := fakeUsers{me: fakeUser{name: "capmaas", email: "capmaas@example.com"}}
	ours := []maasclient.SubnetIPAddress{{IP: leftIP, AllocType: maasAllocTypeUserReserved, User: "capmaas"}}
	for _, tc := range []struct {
		name        string
		pending     string
		allocs      []maasclient.SubnetIPAddress
		users       fakeUsers
		listErr     error
		ips         *fakeIPAddresses
		wantRelease bool
		wantErr     bool
		wantPending bool
	}{
		{name: "our unattached reservation is released", pending: leftIP, allocs: ours, users: me,
			ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP}}, wantRelease: true},
		{name: "owner matched by email", pending: leftIP,
			allocs: []maasclient.SubnetIPAddress{{IP: leftIP, AllocType: maasAllocTypeUserReserved, User: "CAPMAAS@example.com"}},
			users:  me, ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP}}, wantRelease: true},
		{name: "nothing pending: no MAAS calls", allocs: ours, users: me,
			ips: &fakeIPAddresses{getErr: errors.New("must not be called")}},
		{name: "already free", pending: leftIP, users: me, ips: &fakeIPAddresses{}},
		{name: "another owner is left alone", pending: leftIP,
			allocs: []maasclient.SubnetIPAddress{{IP: leftIP, AllocType: maasAllocTypeUserReserved, User: "operator"}},
			users:  me, ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP}}},
		{name: "a sticky allocation is left alone", pending: leftIP,
			allocs: []maasclient.SubnetIPAddress{{IP: leftIP, AllocType: 1, User: "capmaas"}},
			users:  me, ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP}}},
		{name: "an attached interface is left alone", pending: leftIP, allocs: ours, users: me,
			ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP, ifaces: 1}}},
		{name: "unreadable interfaces keep the record for a retry", pending: leftIP, allocs: ours, users: me,
			ips: &fakeIPAddresses{getErr: errors.New("503")}, wantPending: true},
		{name: "subnet lookup failing keeps the record for a retry", pending: leftIP, allocs: ours, users: me,
			listErr: errors.New("503"), ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP}}, wantPending: true},
		{name: "the MaasMachine moved to another address", pending: "10.0.0.99", allocs: ours, users: me,
			ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP}}},
		{name: "whoami failing keeps the record for a retry", pending: leftIP, allocs: ours,
			users: fakeUsers{err: errors.New("503")}, ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP}}, wantPending: true},
		{name: "a failed release is retried", pending: leftIP, allocs: ours, users: me,
			ips: &fakeIPAddresses{addr: fakeIPAddress{ip: leftIP}, releaseErr: errors.New("500")}, wantErr: true, wantPending: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, mm := leftoverService(t, tc.allocs, tc.users, tc.ips, tc.pending, tc.listErr)
			err := svc.releaseStaticIPLeftByDeletedVM(context.Background())
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v wantErr=%v", err, tc.wantErr)
			}
			if released := len(tc.ips.released) == 1 && tc.ips.released[0] == leftIP; released != tc.wantRelease {
				t.Fatalf("released=%v want %v (%v)", released, tc.wantRelease, tc.ips.released)
			}
			if _, pending := mm.Annotations[StaticIPReleasePendingAnnotation]; pending != tc.wantPending {
				t.Fatalf("pending=%v want %v", pending, tc.wantPending)
			}
		})
	}
}

// PCP-8326: the 404 handling records the static IP for release; a MaasMachine
// without one records nothing.
func TestClearStaleSystemIDMarksStaticIPForRelease(t *testing.T) {
	for _, tc := range []struct {
		name     string
		staticIP *infrav1beta1.StaticIPConfig
		want     string
	}{
		{name: "static IP", staticIP: &infrav1beta1.StaticIPConfig{IP: leftIP}, want: leftIP},
		{name: "no static IP"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := "gone01"
			mm := &infrav1beta1.MaasMachine{Spec: infrav1beta1.MaasMachineSpec{SystemID: &id, StaticIP: tc.staticIP}}
			svc := &Service{scope: &scope.MachineScope{Logger: klogr.New(), MaasMachine: mm}}
			err := svc.clearStaleSystemID(id, &maasclient.StatusError{StatusCode: 404, Body: "No Machine matches the given query."})
			if !errors.Is(err, ErrStaleSystemID) {
				t.Fatalf("want ErrStaleSystemID, got %v", err)
			}
			if got := mm.Annotations[StaticIPReleasePendingAnnotation]; got != tc.want {
				t.Fatalf("pending=%q want %q", got, tc.want)
			}
		})
	}
}

// Review on #477: a transient MAAS read failure must not lose the record; the
// next reconcile releases the address once MAAS answers.
func TestReleaseStaticIPLeftByDeletedVMRetriesAfterReadFailure(t *testing.T) {
	me := fakeUsers{me: fakeUser{name: "capmaas"}}
	ours := []maasclient.SubnetIPAddress{{IP: leftIP, AllocType: maasAllocTypeUserReserved, User: "capmaas"}}
	ips := &fakeIPAddresses{getErr: errors.New("503")}
	svc, mm := leftoverService(t, ours, me, ips, leftIP, nil)

	if err := svc.releaseStaticIPLeftByDeletedVM(context.Background()); err != nil {
		t.Fatalf("a read failure is retried, not returned: %v", err)
	}
	if mm.Annotations[StaticIPReleasePendingAnnotation] != leftIP || len(ips.released) != 0 {
		t.Fatalf("first pass must keep the record and release nothing: %v %v", mm.Annotations, ips.released)
	}

	ips.getErr, ips.addr = nil, fakeIPAddress{ip: leftIP}
	if err := svc.releaseStaticIPLeftByDeletedVM(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(ips.released) != 1 || mm.Annotations[StaticIPReleasePendingAnnotation] != "" {
		t.Fatalf("the retry must release and clear the record: %v %v", ips.released, mm.Annotations)
	}
}
