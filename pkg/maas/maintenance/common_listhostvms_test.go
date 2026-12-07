package maintenance

import (
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/spectrocloud/maas-client-go/maasclient"

	mock_clientset "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/client/mock"
)

// ListHostVMs must ask the vm-host for its machines rather than listing every
// machine in the region and filtering client-side.
func TestListHostVMsUsesVMHostPopulatedList(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cs := mock_clientset.NewMockClientSetInterface(ctrl)
	hosts := mock_clientset.NewMockVMHosts(ctrl)
	host := mock_clientset.NewMockVMHost(ctrl)
	hostMachines := mock_clientset.NewMockVMHostMachines(ctrl)
	m := mock_clientset.NewMockMachine(ctrl)

	cs.EXPECT().VMHosts().Return(hosts)
	hosts.EXPECT().VMHost("dmeten").Return(host)
	host.EXPECT().Machines().Return(hostMachines)
	hostMachines.EXPECT().ListPopulated(gomock.Any()).Return([]maasclient.Machine{m}, nil)

	m.EXPECT().SystemID().Return("abc123")
	m.EXPECT().Parent().Return("dmeten")
	m.EXPECT().Tags().Return([]string{"virtual"})
	m.EXPECT().ZoneName().Return("az2")
	m.EXPECT().ResourcePoolName().Return("jayesh-hcp")
	m.EXPECT().FQDN().Return("vm.example.sc")
	m.EXPECT().PowerState().Return("on")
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
	if got[0].SystemID != "abc123" || got[0].HostSystemID != "dmeten" || got[0].PowerState != "on" {
		t.Fatalf("unexpected conversion: %+v", got[0])
	}
}

// A host with no vm-host record (not running LXD, or already gone) has no VMs.
// Callers rely on an empty list here, not an error.
func TestListHostVMsTreatsNotFoundAsNoVMs(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cs := mock_clientset.NewMockClientSetInterface(ctrl)
	hosts := mock_clientset.NewMockVMHosts(ctrl)
	host := mock_clientset.NewMockVMHost(ctrl)
	hostMachines := mock_clientset.NewMockVMHostMachines(ctrl)

	cs.EXPECT().VMHosts().Return(hosts)
	hosts.EXPECT().VMHost("ynarpk").Return(host)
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
	hosts.EXPECT().VMHost("dmeten").Return(host)
	host.EXPECT().Machines().Return(hostMachines)
	hostMachines.EXPECT().ListPopulated(gomock.Any()).
		Return(nil, errors.New("unexpected status: 500 (Internal Server Error)"))

	if _, err := NewInventoryService(cs).ListHostVMs("dmeten"); err == nil {
		t.Fatal("expected an error to be propagated")
	}
}
