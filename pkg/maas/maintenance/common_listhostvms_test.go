package maintenance

import (
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/spectrocloud/maas-client-go/maasclient"

	mock_clientset "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/client/mock"
)

// ListHostVMs must resolve the vm-host backing the host machine and use its
// numeric pod id: the vm-host API path is not keyed by the machine system id.
func TestListHostVMsResolvesPodByHostMachine(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cs := mock_clientset.NewMockClientSetInterface(ctrl)
	hosts := mock_clientset.NewMockVMHosts(ctrl)
	host := mock_clientset.NewMockVMHost(ctrl)
	hostMachines := mock_clientset.NewMockVMHostMachines(ctrl)
	m := mock_clientset.NewMockMachine(ctrl)

	cs.EXPECT().VMHosts().Return(hosts)
	hosts.EXPECT().List(gomock.Any(), gomock.Any()).Return([]maasclient.VMHost{host}, nil)
	host.EXPECT().HostSystemID().Return("dmeten")
	host.EXPECT().Machines().Return(hostMachines)
	hostMachines.EXPECT().ListPopulated(gomock.Any()).Return([]maasclient.Machine{m}, nil)

	m.EXPECT().SystemID().Return("abc123")
	m.EXPECT().Parent().Return("dmeten")
	m.EXPECT().Tags().Return([]string{"virtual"})
	m.EXPECT().ZoneName().Return("az2")
	m.EXPECT().ResourcePoolName().Return("jayesh-hcp")
	m.EXPECT().FQDN().Return("vm.example.sc")
	m.EXPECT().PowerState().Return("on")
	m.EXPECT().State().Return("Deployed")
	m.EXPECT().PowerType().Return("lxd")
	m.EXPECT().Hostname().Return("vm-1")
	m.EXPECT().IPAddresses().Return(nil)

	got, err := NewInventoryService(cs).ListHostVMs("dmeten")
	if err != nil {
		t.Fatalf("ListHostVMs: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 VM, got %d", len(got))
	}
	if got[0].SystemID != "abc123" || got[0].HostSystemID != "dmeten" || got[0].PowerState != "on" || got[0].Status != "Deployed" {
		t.Fatalf("unexpected conversion: %+v", got[0])
	}
}

// A host that is not a VM host (bare metal without LXD) has no VMs; callers
// rely on an empty list and must not see the vm-host lookup at all.
func TestListHostVMsReturnsEmptyWhenHostIsNotAVMHost(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cs := mock_clientset.NewMockClientSetInterface(ctrl)
	hosts := mock_clientset.NewMockVMHosts(ctrl)
	other := mock_clientset.NewMockVMHost(ctrl)

	cs.EXPECT().VMHosts().Return(hosts)
	hosts.EXPECT().List(gomock.Any(), gomock.Any()).Return([]maasclient.VMHost{other}, nil)
	other.EXPECT().HostSystemID().Return("someoneelse")

	got, err := NewInventoryService(cs).ListHostVMs("6hybb6")
	if err != nil {
		t.Fatalf("a non-VM host should not be an error: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("expected no VMs, got %d", len(got))
	}
}

// Failing to read the vm-host list is a real error, not an empty host.
func TestListHostVMsPropagatesHostListError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cs := mock_clientset.NewMockClientSetInterface(ctrl)
	hosts := mock_clientset.NewMockVMHosts(ctrl)

	cs.EXPECT().VMHosts().Return(hosts)
	hosts.EXPECT().List(gomock.Any(), gomock.Any()).
		Return(nil, errors.New("unexpected status: 500 (Internal Server Error)"))

	if _, err := NewInventoryService(cs).ListHostVMs("dmeten"); err == nil {
		t.Fatal("expected the vm-host list error to be propagated")
	}
}

// A pod that disappeared between the two calls has no VMs left.
func TestListHostVMsTreatsNotFoundAsNoVMs(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cs := mock_clientset.NewMockClientSetInterface(ctrl)
	hosts := mock_clientset.NewMockVMHosts(ctrl)
	host := mock_clientset.NewMockVMHost(ctrl)
	hostMachines := mock_clientset.NewMockVMHostMachines(ctrl)

	cs.EXPECT().VMHosts().Return(hosts)
	hosts.EXPECT().List(gomock.Any(), gomock.Any()).Return([]maasclient.VMHost{host}, nil)
	host.EXPECT().HostSystemID().Return("ynarpk")
	host.EXPECT().Machines().Return(hostMachines)
	hostMachines.EXPECT().ListPopulated(gomock.Any()).
		Return(nil, errors.New("unexpected status: 404 (Not Found)"))

	got, err := NewInventoryService(cs).ListHostVMs("ynarpk")
	if err != nil {
		t.Fatalf("404 should not be an error: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("expected no VMs, got %d", len(got))
	}
}

// The client includes the response body in errors, so a 500 whose body contains
// "not found" must not be mistaken for a 404 and reported as an empty host.
func TestListHostVMsTreats500WithNotFoundBodyAsError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cs := mock_clientset.NewMockClientSetInterface(ctrl)
	hosts := mock_clientset.NewMockVMHosts(ctrl)
	host := mock_clientset.NewMockVMHost(ctrl)
	hostMachines := mock_clientset.NewMockVMHostMachines(ctrl)

	cs.EXPECT().VMHosts().Return(hosts)
	hosts.EXPECT().List(gomock.Any(), gomock.Any()).Return([]maasclient.VMHost{host}, nil)
	host.EXPECT().HostSystemID().Return("dmeten")
	host.EXPECT().Machines().Return(hostMachines)
	hostMachines.EXPECT().ListPopulated(gomock.Any()).
		Return(nil, errors.New("status: 500, message: required resource not found"))

	if _, err := NewInventoryService(cs).ListHostVMs("dmeten"); err == nil {
		t.Fatal("a 500 containing 'not found' must be propagated as an error")
	}
}

// Any other failure must surface, so the gate reports a check failure instead of
// silently treating an unreadable host as empty.
func TestListHostVMsPropagatesOtherErrors(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cs := mock_clientset.NewMockClientSetInterface(ctrl)
	hosts := mock_clientset.NewMockVMHosts(ctrl)
	host := mock_clientset.NewMockVMHost(ctrl)
	hostMachines := mock_clientset.NewMockVMHostMachines(ctrl)

	cs.EXPECT().VMHosts().Return(hosts)
	hosts.EXPECT().List(gomock.Any(), gomock.Any()).Return([]maasclient.VMHost{host}, nil)
	host.EXPECT().HostSystemID().Return("dmeten")
	host.EXPECT().Machines().Return(hostMachines)
	hostMachines.EXPECT().ListPopulated(gomock.Any()).
		Return(nil, errors.New("unexpected status: 500 (Internal Server Error)"))

	if _, err := NewInventoryService(cs).ListHostVMs("dmeten"); err == nil {
		t.Fatal("expected an error to be propagated")
	}
}
