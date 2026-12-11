package machine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	. "github.com/onsi/gomega"
	"github.com/spectrocloud/maas-client-go/maasclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2/textlogger"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	mockclientset "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/client/mock"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/scope"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/virsh"
)

// Hand-rolled fakes: the generated mocks do not cover VM hosts or resource pools, and the
// flow under test makes many incidental property calls. Embedded interfaces are left nil so
// any call the test did not anticipate panics instead of passing silently.

type fakeZone struct {
	id   int
	name string
}

func (z *fakeZone) ID() int             { return z.id }
func (z *fakeZone) Name() string        { return z.name }
func (z *fakeZone) Description() string { return "" }

type fakePool struct {
	id   int
	name string
}

func (p *fakePool) ID() int             { return p.id }
func (p *fakePool) Name() string        { return p.name }
func (p *fakePool) Description() string { return "" }

type fakeDeployer struct {
	maasclient.MachineDeployer
	m         *fakeMachine
	ephemeral bool
	deployed  bool
}

func (d *fakeDeployer) SetOSSystem(string) maasclient.MachineDeployer     { return d }
func (d *fakeDeployer) SetUserData(string) maasclient.MachineDeployer     { return d }
func (d *fakeDeployer) SetDistroSeries(string) maasclient.MachineDeployer { return d }
func (d *fakeDeployer) SetEphemeralDeploy(v bool) maasclient.MachineDeployer {
	d.ephemeral = v
	return d
}
func (d *fakeDeployer) Deploy(context.Context) (maasclient.Machine, error) {
	d.deployed = true
	d.m.record("deploy")
	d.m.state = "Deploying"
	return d.m, nil
}

type fakeMachine struct {
	maasclient.Machine
	systemID  string
	hostname  string
	state     string
	powerType string
	// zone is a pointer so a test can reproduce the SDK's typed-nil Zone() on an unfetched
	// machine handle.
	zone      *fakeZone
	deployer  *fakeDeployer
	deleted   bool
	deleteErr error
	tags      []string
	// ops, when set, records storage, link and deploy calls in order.
	ops        *[]string
	storageErr error
	updateErr  error
}

func (m *fakeMachine) record(op string) {
	if m.ops != nil {
		*m.ops = append(*m.ops, op)
	}
}

func (m *fakeMachine) Modifier() maasclient.MachineModifier { return &fakeModifier{m: m} }

type fakeModifier struct {
	maasclient.MachineModifier
	m    *fakeMachine
	swap *int
}

func (f *fakeModifier) SetSwapSize(size int) maasclient.MachineModifier { f.swap = &size; return f }
func (f *fakeModifier) Update(context.Context) (maasclient.Machine, error) {
	if f.swap != nil {
		f.m.record(fmt.Sprintf("swap:%d", *f.swap))
	}
	return f.m, f.m.updateErr
}

func (m *fakeMachine) SetStorageLayout(_ context.Context, layout string) error {
	m.record("storage:" + layout)
	return m.storageErr
}

func (m *fakeMachine) Get(context.Context) (maasclient.Machine, error) { return m, nil }
func (m *fakeMachine) Delete(context.Context) error {
	if m.deleteErr != nil {
		return m.deleteErr
	}
	m.deleted = true
	return nil
}
func (m *fakeMachine) Deployer() maasclient.MachineDeployer {
	if m.deployer == nil {
		m.deployer = &fakeDeployer{m: m}
	}
	return m.deployer
}
func (m *fakeMachine) SystemID() string         { return m.systemID }
func (m *fakeMachine) Hostname() string         { return m.hostname }
func (m *fakeMachine) State() string            { return m.state }
func (m *fakeMachine) PowerState() string       { return "off" }
func (m *fakeMachine) PowerType() string        { return m.powerType }
func (m *fakeMachine) DeployedInMemory() bool   { return false }
func (m *fakeMachine) FQDN() string             { return "" }
func (m *fakeMachine) IPAddresses() []net.IP    { return nil }
func (m *fakeMachine) Zone() maasclient.Zone    { return m.zone }
func (m *fakeMachine) ZoneName() string         { return "" }
func (m *fakeMachine) ResourcePoolName() string { return "" }
func (m *fakeMachine) Tags() []string           { return m.tags }

// fakeTags applies assignments to the machines the client set knows, including VMs its hosts
// compose, so a later Get sees them.
type fakeTags struct {
	maasclient.Tags
	c *fakeClientSet
}

func (f *fakeTags) Create(context.Context, string) error { return nil }
func (f *fakeTags) Assign(_ context.Context, tag, systemID string) error {
	if m, ok := f.c.machines.byID[systemID]; ok {
		m.tags = append(m.tags, tag)
		return nil
	}
	for _, h := range f.c.vmHosts.hosts {
		if r := h.(*fakeVMHost).composer.result; r != nil && r.systemID == systemID {
			r.tags = append(r.tags, tag)
			return nil
		}
	}
	return errors.New("404 no such machine " + systemID)
}

type fakeMachines struct {
	maasclient.Machines
	byID map[string]*fakeMachine
}

func (f *fakeMachines) List(context.Context, maasclient.Params) ([]maasclient.Machine, error) {
	var out []maasclient.Machine
	for _, m := range f.byID {
		out = append(out, m)
	}
	return out, nil
}

func (f *fakeMachines) Machine(id string) maasclient.Machine {
	if m, ok := f.byID[id]; ok {
		return m
	}
	return &fakeMachine{systemID: id}
}

type fakeComposer struct {
	params maasclient.Params
	result *fakeMachine
	calls  int
	err    error
	// onCompose runs before Compose returns, to model a VM appearing in MAAS meanwhile.
	onCompose func()
}

func (c *fakeComposer) Compose(_ context.Context, p maasclient.Params) (maasclient.Machine, error) {
	c.calls++
	c.params = p
	if c.onCompose != nil {
		c.onCompose()
	}
	if c.err != nil {
		return nil, c.err
	}
	return c.result, nil
}

type fakeVMHost struct {
	maasclient.VMHost
	name     string
	zone     *fakeZone
	pool     *fakePool
	cores    int
	memory   int
	storage  []maasclient.StoragePool
	composer *fakeComposer
}

func (h *fakeVMHost) SystemID() string { return "host-" + h.name }
func (h *fakeVMHost) Name() string     { return h.name }
func (h *fakeVMHost) Type() string     { return "virsh" }
func (h *fakeVMHost) Zone() maasclient.Zone {
	if h.zone == nil {
		return nil
	}
	return h.zone
}
func (h *fakeVMHost) ResourcePool() maasclient.ResourcePool {
	if h.pool == nil {
		return nil
	}
	return h.pool
}
func (h *fakeVMHost) AvailableCores() int                    { return h.cores }
func (h *fakeVMHost) AvailableMemory() int                   { return h.memory }
func (h *fakeVMHost) Tags() []string                         { return nil }
func (h *fakeVMHost) StoragePools() []maasclient.StoragePool { return h.storage }
func (h *fakeVMHost) Composer() maasclient.VMComposer        { return h.composer }

type fakeVMHosts struct {
	maasclient.VMHosts
	hosts []maasclient.VMHost
}

func (f *fakeVMHosts) List(context.Context, maasclient.Params) ([]maasclient.VMHost, error) {
	return f.hosts, nil
}

type fakeResourcePools struct {
	maasclient.ResourcePools
	pools []maasclient.ResourcePool
}

func (f *fakeResourcePools) List(context.Context, maasclient.Params) ([]maasclient.ResourcePool, error) {
	return f.pools, nil
}

type fakeClientSet struct {
	maasclient.ClientSetInterface
	machines *fakeMachines
	vmHosts  *fakeVMHosts
	pools    *fakeResourcePools
	tags     *fakeTags
	nics     *fakeNICs
	subnets  *fakeSubnets
}

func (c *fakeClientSet) NetworkInterfaces() maasclient.NetworkInterfaces { return c.nics }
func (c *fakeClientSet) Subnets() maasclient.Subnets                     { return c.subnets }

// fakeNICs serves one machine's interfaces by name and records link_subnet calls on its ops.
type fakeNICs struct {
	maasclient.NetworkInterfaces
	names   map[string]string // interface name -> id
	ops     *[]string
	linkErr error
}

func (f *fakeNICs) Get(context.Context, string) ([]maasclient.NetworkInterface, error) {
	out := []maasclient.NetworkInterface{}
	for name, id := range f.names {
		out = append(out, &fakeNIC{id: id, name: name, ops: f.ops, err: f.linkErr})
	}
	return out, nil
}

func (f *fakeNICs) Interface(_, id string) maasclient.NetworkInterface {
	for name, nid := range f.names {
		if nid == id {
			return &fakeNIC{id: id, name: name, ops: f.ops, err: f.linkErr}
		}
	}
	return &fakeNIC{id: id, ops: f.ops, err: f.linkErr}
}

type fakeNIC struct {
	maasclient.NetworkInterface
	id, name string
	ops      *[]string
	err      error
}

func (n *fakeNIC) ID() string   { return n.id }
func (n *fakeNIC) Name() string { return n.name }
func (n *fakeNIC) LinkSubnetWithOptions(_ context.Context, o maasclient.LinkSubnetOptions) error {
	*n.ops = append(*n.ops, fmt.Sprintf("link:%s subnet=%s mode=%s force=%t gw=%t ip=%q", n.name, o.SubnetID, o.Mode, o.Force, o.DefaultGateway, o.IPAddress))
	return n.err
}

type fakeSubnets struct {
	maasclient.Subnets
	ids map[string]int // cidr -> id
}

func (f *fakeSubnets) GetIDByCIDR(_ context.Context, cidr string) (int, error) {
	if id, ok := f.ids[cidr]; ok {
		return id, nil
	}
	return 0, fmt.Errorf("subnet %s not found", cidr)
}

func (c *fakeClientSet) Tags() maasclient.Tags                   { return c.tags }
func (c *fakeClientSet) Machines() maasclient.Machines           { return c.machines }
func (c *fakeClientSet) VMHosts() maasclient.VMHosts             { return c.vmHosts }
func (c *fakeClientSet) ResourcePools() maasclient.ResourcePools { return c.pools }

func newFakeClientSet(machines ...*fakeMachine) *fakeClientSet {
	byID := map[string]*fakeMachine{}
	for _, m := range machines {
		byID[m.systemID] = m
	}
	c := &fakeClientSet{
		machines: &fakeMachines{byID: byID},
		vmHosts:  &fakeVMHosts{},
		pools:    &fakeResourcePools{},
	}
	c.tags = &fakeTags{c: c}
	return c
}

// own tags vm as composed by the cluster s belongs to.
func own(s *Service, vm *fakeMachine) *fakeMachine {
	vm.tags = append(vm.tags, s.virshOwnerTag())
	return vm
}

func newVirshService(t *testing.T, c maasclient.ClientSetInterface, mutate func(*infrav1beta1.MaasMachine)) *Service {
	t.Helper()
	return newVirshServiceWithInterceptor(t, c, mutate, interceptor.Funcs{})
}

func newVirshServiceWithInterceptor(t *testing.T, c maasclient.ClientSetInterface, mutate func(*infrav1beta1.MaasMachine), funcs interceptor.Funcs) *Service {
	t.Helper()
	g := NewWithT(t)

	mm := &infrav1beta1.MaasMachine{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "default"},
		Spec: infrav1beta1.MaasMachineSpec{
			MinCPU:        ptr.To(2),
			MinMemoryInMB: ptr.To(4096),
			Image:         "custom-image",
			Virsh:         &infrav1beta1.MachineVirshConfig{Enabled: ptr.To(true)},
		},
	}
	if mutate != nil {
		mutate(mm)
	}

	s := runtime.NewScheme()
	g.Expect(infrav1beta1.AddToScheme(s)).To(Succeed())
	k8s := fake.NewClientBuilder().WithScheme(s).WithObjects(mm).WithStatusSubresource(mm).WithInterceptorFuncs(funcs).Build()

	ms, err := scope.NewMachineScope(scope.MachineScopeParams{
		Client:  k8s,
		Logger:  textlogger.NewLogger(textlogger.NewConfig()),
		Cluster: &clusterv1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "default"}},
		ClusterScope: &scope.ClusterScope{
			MaasCluster: &infrav1beta1.MaasCluster{Spec: infrav1beta1.MaasClusterSpec{
				Virsh: &infrav1beta1.VirshConfig{Enabled: ptr.To(true)},
			}},
		},
		Machine: &clusterv1.Machine{ObjectMeta: metav1.ObjectMeta{
			Name: "worker-0", Namespace: "default", UID: types.UID("abcdef12-3456"),
		}},
		MaasMachine: mm,
	})
	g.Expect(err).ToNot(HaveOccurred())

	return &Service{scope: ms, maasClient: c}
}

func TestVirshComposeRecordsVMWhoseZoneIsNotFetched(t *testing.T) {
	g := NewWithT(t)

	// Compose returns a handle without fetched details: its Zone() is a typed nil.
	composed := &fakeMachine{systemID: "vm1", zone: nil}
	host := &fakeVMHost{
		name: "kvm1", zone: &fakeZone{id: 3, name: "zone-a"}, pool: &fakePool{id: 1, name: "pool-a"},
		cores: 32, memory: 65536, composer: &fakeComposer{result: composed},
	}
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{host}
	s := newVirshService(t, c, nil)

	var err error
	g.Expect(func() { _, err = s.DeployMachine("userdata") }).ToNot(Panic())
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(host.composer.calls).To(Equal(1))
	g.Expect(s.scope.MaasMachine.Spec.SystemID).To(Equal(ptr.To("vm1")))
	g.Expect(s.scope.MaasMachine.Spec.ProviderID).To(Equal(ptr.To("maas:///zone-a/vm1")))
	g.Expect(composed.tags).To(ContainElement(s.virshOwnerTag()))
}

func TestVirshAdoptsAnOrphanedVMByHostname(t *testing.T) {
	g := NewWithT(t)

	orphan := &fakeMachine{systemID: "vm9", powerType: "virsh", hostname: "vm-worker-0-abcde", state: "Commissioning", zone: &fakeZone{id: 3, name: "zone-a"}}
	host := &fakeVMHost{name: "kvm1", cores: 32, memory: 65536, composer: &fakeComposer{}}
	c := newFakeClientSet(orphan)
	c.vmHosts.hosts = []maasclient.VMHost{host}
	s := newVirshService(t, c, nil)

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(host.composer.calls).To(BeZero(), "an existing VM must be adopted, not composed again")
	g.Expect(s.scope.MaasMachine.Spec.ProviderID).To(Equal(ptr.To("maas:///zone-a/vm9")))
	g.Expect(orphan.tags).To(ContainElement(s.virshOwnerTag()), "an adopted orphan must be tagged before it is recorded")
}

// Tags, unlike spec.systemID, spec.providerID and the vm-name annotation, are not writable by
// a tenant, so a VM another cluster composed must be left alone even when those fields name it.
func TestVirshRefusesVMsOwnedByAnotherCluster(t *testing.T) {
	victim := func() *fakeMachine {
		return &fakeMachine{
			systemID: "vm7", hostname: "vm-victim-0-99999", state: "Ready", powerType: "virsh",
			zone: &fakeZone{id: 3, name: "zone-a"}, tags: []string{virshOwnerTagPrefix + "other"},
		}
	}

	t.Run("deploy by provider ID", func(t *testing.T) {
		g := NewWithT(t)
		vm := victim()
		s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
			mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm7")
		})

		_, err := s.DeployMachine("userdata")
		g.Expect(err).To(MatchError(ContainSubstring("not owned by this cluster")))
		g.Expect(vm.deployer).To(BeNil())
	})

	t.Run("prepare by system ID", func(t *testing.T) {
		g := NewWithT(t)
		s := newVirshService(t, newFakeClientSet(victim()), func(mm *infrav1beta1.MaasMachine) {
			mm.Spec.SystemID = ptr.To("vm7")
		})

		_, err := s.PrepareVirshVM(context.Background())
		g.Expect(err).To(MatchError(ContainSubstring("not owned by this cluster")))
	})

	t.Run("adopt by hostname", func(t *testing.T) {
		g := NewWithT(t)
		vm := victim()
		c := newFakeClientSet(vm)
		s := newVirshService(t, c, func(mm *infrav1beta1.MaasMachine) {
			mm.Annotations = map[string]string{vmNameAnnotation: "vm-victim-0-99999"}
		})

		_, err := s.PrepareVirshVM(context.Background())
		g.Expect(err).To(MatchError(ContainSubstring("not owned by this cluster")))
		g.Expect(s.scope.MaasMachine.Spec.SystemID).To(BeNil())
		g.Expect(vm.tags).ToNot(ContainElement(s.virshOwnerTag()))
	})

	t.Run("adopt an untagged VM under a hostname this Machine did not generate", func(t *testing.T) {
		g := NewWithT(t)
		vm := victim()
		vm.tags = nil
		s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
			mm.Annotations = map[string]string{vmNameAnnotation: "vm-victim-0-99999"}
		})

		_, err := s.PrepareVirshVM(context.Background())
		g.Expect(err).To(MatchError(ContainSubstring("not owned by this cluster")))
		g.Expect(vm.tags).To(BeEmpty())
	})

	t.Run("delete", func(t *testing.T) {
		g := NewWithT(t)
		vm := victim()
		s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
			mm.Annotations = map[string]string{vmNameAnnotation: "vm-victim-0-99999"}
			mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm7")
		})

		g.Expect(s.ReleaseMachine("vm7")).To(MatchError(ContainSubstring("not owned by this cluster")))
		g.Expect(vm.deleted).To(BeFalse())
	})

	// Two clusters' Machines can share a name and UID prefix, so the generated hostname alone
	// does not make a VM this Machine's.
	t.Run("adopt a VM under the generated hostname that another cluster tagged", func(t *testing.T) {
		g := NewWithT(t)
		vm := victim()
		vm.hostname = "vm-worker-0-abcde"
		s := newVirshService(t, newFakeClientSet(vm), nil)

		_, err := s.PrepareVirshVM(context.Background())
		g.Expect(err).To(MatchError(ContainSubstring("not owned by this cluster")))
		g.Expect(s.scope.MaasMachine.Spec.SystemID).To(BeNil())
		g.Expect(vm.tags).ToNot(ContainElement(s.virshOwnerTag()))
	})

	t.Run("adopt after a compose race finds another cluster's VM", func(t *testing.T) {
		g := NewWithT(t)
		vm := victim()
		vm.hostname = "vm-worker-0-abcde"
		c := newFakeClientSet()
		host := &fakeVMHost{name: "kvm1", cores: 32, memory: 65536, composer: &fakeComposer{
			err:       errors.New(`{"hostname": ["Node with this Hostname already exists."]}`),
			onCompose: func() { c.machines.byID[vm.systemID] = vm },
		}}
		c.vmHosts.hosts = []maasclient.VMHost{host}
		s := newVirshService(t, c, nil)

		_, err := s.PrepareVirshVM(context.Background())
		g.Expect(err).To(MatchError(ContainSubstring("not owned by this cluster")))
		g.Expect(host.composer.calls).To(Equal(1))
		g.Expect(s.scope.MaasMachine.Spec.SystemID).To(BeNil())
		g.Expect(vm.tags).ToNot(ContainElement(s.virshOwnerTag()))
	})
}

func TestVirshOwnerTagIsDistinctPerCluster(t *testing.T) {
	hashed := sha256.Sum256([]byte("victim"))

	for _, tc := range []struct {
		name string
		a, b [2]string // namespace, cluster name
	}{
		{"prefixed namespace vs hash of an unprefixed one", [2]string{"victim", "c"}, [2]string{"cluster-" + hex.EncodeToString(hashed[:])[:8], "c"}},
		{"namespaces differing only in repeated dashes", [2]string{"cluster-a-b", "c"}, [2]string{"cluster-a--b", "c"}},
		{"two clusters in one namespace", [2]string{"ns", "c1"}, [2]string{"ns", "c2"}},
		{"namespace and name splitting the same string", [2]string{"a", "bc"}, [2]string{"ab", "c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			tag := func(ns, name string) string {
				s := newVirshService(t, newFakeClientSet(), nil)
				s.scope.Cluster.Namespace, s.scope.Cluster.Name = ns, name
				return s.virshOwnerTag()
			}
			g.Expect(tag(tc.a[0], tc.a[1])).ToNot(Equal(tag(tc.b[0], tc.b[1])))
		})
	}
}

func TestVirshDeployWaitsForCommissioning(t *testing.T) {
	for _, state := range []string{"New", "Commissioning", "Testing"} {
		t.Run(state, func(t *testing.T) {
			g := NewWithT(t)

			vm := &fakeMachine{systemID: "vm1", powerType: "virsh", hostname: "vm-worker-0-abcde", state: state, zone: &fakeZone{name: "zone-a"}}
			s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
				mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm1")
				mm.Spec.SystemID = ptr.To("vm1")
			})
			own(s, vm)

			_, err := s.DeployMachine("userdata")
			g.Expect(err).To(MatchError(ErrVMComposing))
			g.Expect(vm.deployer).To(BeNil(), "deploy must not be requested while MAAS is commissioning")
		})
	}
}

func TestVirshDeployGivesUpOnFailedCommissioning(t *testing.T) {
	g := NewWithT(t)

	vm := &fakeMachine{systemID: "vm1", powerType: "virsh", state: "Failed commissioning", zone: &fakeZone{name: "zone-a"}}
	s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
		mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm1")
	})
	own(s, vm)

	_, err := s.DeployMachine("userdata")
	var stuck *VMNotProgressingError
	g.Expect(errors.As(err, &stuck)).To(BeTrue(), "got %v", err)
	g.Expect(vm.deployer).To(BeNil())
}

func TestVirshDeployForwardsDeployInMemory(t *testing.T) {
	for _, inMemory := range []bool{true, false} {
		g := NewWithT(t)

		vm := &fakeMachine{systemID: "vm1", powerType: "virsh", state: "Ready", zone: &fakeZone{name: "zone-a"}}
		s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
			mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm1")
			mm.Spec.DeployInMemory = inMemory
		})
		own(s, vm)

		m, err := s.DeployMachine("userdata")
		g.Expect(err).ToNot(HaveOccurred())
		g.Expect(m.ID).To(Equal("vm1"))
		g.Expect(vm.deployer.deployed).To(BeTrue())
		g.Expect(vm.deployer.ephemeral).To(Equal(inMemory), "deployInMemory=%v", inMemory)
	}
}

func TestVirshComposeSkipsHostWithoutTheStoragePool(t *testing.T) {
	g := NewWithT(t)

	const gb = int64(1000 * 1000 * 1000)
	roomy := &fakeVMHost{
		name: "kvm1", zone: &fakeZone{id: 1, name: "zone-a"}, cores: 64, memory: 262144,
		storage:  []maasclient.StoragePool{{Name: "default", Available: 1000 * gb}},
		composer: &fakeComposer{result: &fakeMachine{systemID: "vm1"}},
	}
	withPool := &fakeVMHost{
		name: "kvm2", zone: &fakeZone{id: 2, name: "zone-b"}, cores: 16, memory: 65536,
		storage:  []maasclient.StoragePool{{Name: "fast", Available: 200 * gb}},
		composer: &fakeComposer{result: &fakeMachine{systemID: "vm2"}},
	}
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{roomy, withPool}
	s := newVirshService(t, c, func(mm *infrav1beta1.MaasMachine) {
		mm.Spec.MinDiskSizeInGB = ptr.To(60)
	})
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.StoragePool = "fast"

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(roomy.composer.calls).To(BeZero())
	g.Expect(withPool.composer.calls).To(Equal(1))
	g.Expect(withPool.composer.params.Values().Get("storage")).To(Equal("root:60(fast)"))
}

func TestVirshComposeOnHostInTheDefaultResourcePool(t *testing.T) {
	g := NewWithT(t)

	// The client reports no ResourcePool for MAAS's default pool (ID 0).
	host := &fakeVMHost{
		name: "kvm1", zone: &fakeZone{id: 1, name: "zone-a"}, pool: nil, cores: 64, memory: 262144,
		composer: &fakeComposer{result: &fakeMachine{systemID: "vm1"}},
	}
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{host}
	c.pools.pools = []maasclient.ResourcePool{&fakePool{id: 0, name: "default"}, &fakePool{id: 1, name: "pool-a"}}
	s := newVirshService(t, c, nil)
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.ResourcePool = "default"

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(host.composer.calls).To(Equal(1))
}

// With virsh enabled, MAAS holds composed VMs in Ready while they wait to be deployed. The
// bare-metal allocator must not take one: the backstop would then force-release it.
func TestBareMetalAllocationExcludesVMsWhenVirshIsEnabled(t *testing.T) {
	g := NewWithT(t)
	ctrl := gomock.NewController(t)

	clientSet := mockclientset.NewMockClientSetInterface(ctrl)
	machines := mockclientset.NewMockMachines(ctrl)
	allocator := mockclientset.NewMockMachineAllocator(ctrl)
	clientSet.EXPECT().Machines().Return(machines)
	machines.EXPECT().Allocator().Return(allocator)
	allocator.EXPECT().WithCPUCount(2).Return(allocator)
	allocator.EXPECT().WithMemory(4096).Return(allocator)
	allocator.EXPECT().WithNotPod(true).Return(allocator)
	allocator.EXPECT().Allocate(gomock.Any()).Return(nil, errors.New("no machine available"))

	s := newVirshService(t, clientSet, func(mm *infrav1beta1.MaasMachine) { mm.Spec.Virsh = nil })

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ContainSubstring("no machine available")))
}

// Deleting a composed VM in MAAS removes it and its disks from the hypervisor. Releasing it
// instead leaves the VM holding host capacity after the Machine is gone.
func TestVirshTeardownDeletesTheVM(t *testing.T) {
	notFound := errors.New("ServerError: 404 Not Found (No Machine matches the given query.)")

	for _, tc := range []struct {
		name       string
		hostname   string
		getErr     error
		deleteErr  error
		otherOwner bool
		wantErr    bool
		wantDel    bool
	}{
		{name: "deletes this machine's VM", hostname: "vm-worker-0-abcde", wantDel: true},
		{name: "hostname matches case-insensitively", hostname: "VM-Worker-0-abcde", wantDel: true},
		{name: "already gone", getErr: notFound},
		{name: "deleted concurrently", hostname: "vm-worker-0-abcde", deleteErr: notFound, wantDel: true},
		{name: "delete failure keeps the finalizer", hostname: "vm-worker-0-abcde", deleteErr: errors.New("500"), wantErr: true, wantDel: true},
		{name: "refuses a machine that is not this VM", hostname: "someone-else", wantErr: true},
		{name: "refuses a VM another cluster owns", hostname: "vm-worker-0-abcde", otherOwner: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			ctrl := gomock.NewController(t)

			clientSet := mockclientset.NewMockClientSetInterface(ctrl)
			machines := mockclientset.NewMockMachines(ctrl)
			vm := mockclientset.NewMockMachine(ctrl)
			s := newVirshService(t, clientSet, func(mm *infrav1beta1.MaasMachine) {
				mm.Annotations = map[string]string{vmNameAnnotation: "vm-worker-0-abcde"}
				mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm1")
			})
			owner := s.virshOwnerTag()
			if tc.otherOwner {
				owner = virshOwnerTagPrefix + "other"
			}

			clientSet.EXPECT().Machines().Return(machines).AnyTimes()
			machines.EXPECT().Machine("vm1").Return(vm).AnyTimes()
			if tc.getErr != nil {
				vm.EXPECT().Get(gomock.Any()).Return(nil, tc.getErr)
			} else {
				vm.EXPECT().Get(gomock.Any()).Return(vm, nil)
				vm.EXPECT().Hostname().Return(tc.hostname).AnyTimes()
				vm.EXPECT().PowerType().Return("virsh").AnyTimes()
				vm.EXPECT().SystemID().Return("vm1").AnyTimes()
				vm.EXPECT().Tags().Return([]string{owner}).AnyTimes()
			}
			if tc.wantDel {
				vm.EXPECT().Delete(gomock.Any()).Return(tc.deleteErr)
			}

			err := s.ReleaseMachine("vm1")
			if tc.wantErr {
				g.Expect(err).To(HaveOccurred())
			} else {
				g.Expect(err).ToNot(HaveOccurred())
			}
		})
	}
}

// spec.systemID, spec.providerID and the vm-name annotation are all user-writable, so none of
// them proves the machine is a VM this provider composed.
func TestVirshRefusesMachinesThatAreNotVirshVMs(t *testing.T) {
	bareMetal := func() *fakeMachine {
		return &fakeMachine{systemID: "bm1", hostname: "vm-worker-0-abcde", state: "Ready", powerType: "ipmi", zone: &fakeZone{id: 3, name: "zone-a"}}
	}

	t.Run("deploy by provider ID", func(t *testing.T) {
		g := NewWithT(t)
		bm := bareMetal()
		s := newVirshService(t, newFakeClientSet(bm), func(mm *infrav1beta1.MaasMachine) {
			mm.Spec.ProviderID = ptr.To("maas:///zone-a/bm1")
		})

		_, err := s.DeployMachine("userdata")
		g.Expect(err).To(HaveOccurred())
		g.Expect(bm.deployer).To(BeNil())
	})

	t.Run("prepare by system ID", func(t *testing.T) {
		g := NewWithT(t)
		s := newVirshService(t, newFakeClientSet(bareMetal()), func(mm *infrav1beta1.MaasMachine) {
			mm.Spec.SystemID = ptr.To("bm1")
		})

		_, err := s.DeployMachine("userdata")
		g.Expect(err).To(HaveOccurred())
		g.Expect(errors.Is(err, ErrVMComposing)).To(BeFalse())
	})

	t.Run("prepare by provider ID", func(t *testing.T) {
		g := NewWithT(t)
		s := newVirshService(t, newFakeClientSet(bareMetal()), func(mm *infrav1beta1.MaasMachine) {
			mm.Spec.ProviderID = ptr.To("maas:///zone-a/bm1")
		})

		_, err := s.PrepareVirshVM(context.Background())
		g.Expect(err).To(HaveOccurred())
	})

	t.Run("adopt by hostname", func(t *testing.T) {
		g := NewWithT(t)
		host := &fakeVMHost{name: "kvm1", cores: 32, memory: 65536, composer: &fakeComposer{result: &fakeMachine{systemID: "vm1", powerType: "virsh"}}}
		c := newFakeClientSet(bareMetal())
		c.vmHosts.hosts = []maasclient.VMHost{host}
		s := newVirshService(t, c, nil)

		_, _ = s.DeployMachine("userdata")
		g.Expect(s.scope.MaasMachine.Spec.SystemID).ToNot(Equal(ptr.To("bm1")))
	})

	t.Run("delete", func(t *testing.T) {
		g := NewWithT(t)
		bm := bareMetal()
		s := newVirshService(t, newFakeClientSet(bm), func(mm *infrav1beta1.MaasMachine) {
			mm.Annotations = map[string]string{vmNameAnnotation: "vm-worker-0-abcde"}
			mm.Spec.ProviderID = ptr.To("maas:///zone-a/bm1")
		})

		g.Expect(s.ReleaseMachine("bm1")).To(HaveOccurred())
		g.Expect(bm.deleted).To(BeFalse())
	})
}

// A missing vm-name annotation must not hold the finalizer forever.
func TestVirshTeardownWithoutAnnotationUsesTheGeneratedName(t *testing.T) {
	g := NewWithT(t)

	vm := &fakeMachine{systemID: "vm1", powerType: "virsh", hostname: "vm-worker-0-abcde"}
	s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
		mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm1")
	})
	own(s, vm)

	g.Expect(s.ReleaseMachine("vm1")).To(Succeed())
	g.Expect(vm.deleted).To(BeTrue())
}

func TestVirshDeployGivesUpOnFailedTesting(t *testing.T) {
	g := NewWithT(t)

	vm := &fakeMachine{systemID: "vm1", powerType: "virsh", state: "Failed testing", zone: &fakeZone{name: "zone-a"}}
	s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
		mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm1")
	})
	own(s, vm)

	_, err := s.DeployMachine("userdata")
	var stuck *VMNotProgressingError
	g.Expect(errors.As(err, &stuck)).To(BeTrue(), "got %v", err)
}

func stubNow(t *testing.T, at time.Time) {
	t.Helper()
	prev := now
	now = func() time.Time { return at }
	t.Cleanup(func() { now = prev })
}

func newComposingHost(result *fakeMachine) *fakeVMHost {
	return &fakeVMHost{
		name: "kvm1", zone: &fakeZone{id: 3, name: "zone-a"}, pool: &fakePool{id: 1, name: "pool-a"},
		cores: 32, memory: 65536, composer: &fakeComposer{result: result},
	}
}

func TestVirshComposeSendsClusterNetworkInterfaces(t *testing.T) {
	g := NewWithT(t)

	host := newComposingHost(&fakeMachine{systemID: "vm1"})
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{host}
	s := newVirshService(t, c, nil)
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = []infrav1beta1.VirshNetworkInterface{
		{Name: "eth0", SubnetCIDR: "192.0.2.0/24"},
		{Name: "eth1", SubnetCIDR: "198.51.100.0/28"},
	}

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(host.composer.params.Values().Get("interfaces")).To(Equal("eth0:subnet_cidr=192.0.2.0/24;eth1:subnet_cidr=198.51.100.0/28"))
}

func TestVirshMachineNetworkInterfacesReplaceTheClusterList(t *testing.T) {
	g := NewWithT(t)

	host := newComposingHost(&fakeMachine{systemID: "vm1"})
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{host}
	s := newVirshService(t, c, func(mm *infrav1beta1.MaasMachine) {
		mm.Spec.Virsh.NetworkInterfaces = []infrav1beta1.VirshNetworkInterface{{Name: "eth0", VLAN: "900"}}
	})
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = []infrav1beta1.VirshNetworkInterface{
		{Name: "eth0", SubnetCIDR: "192.0.2.0/24"},
	}

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(host.composer.params.Values().Get("interfaces")).To(Equal("eth0:vlan=900"))
}

func TestVirshComposeRecordsWhenTheVMWasComposed(t *testing.T) {
	g := NewWithT(t)
	at := time.Date(2026, 12, 4, 13, 15, 6, 0, time.UTC)
	stubNow(t, at)

	host := newComposingHost(&fakeMachine{systemID: "vm1"})
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{host}
	s := newVirshService(t, c, nil)

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(s.scope.MaasMachine.Annotations).To(HaveKeyWithValue(vmComposedAtAnnotation, at.Format(time.RFC3339)))
}

// MAAS moves a composed VM to Commissioning within seconds and never times out New, so a VM
// still New well after compose was aborted and would otherwise be waited on forever.
func TestVirshDeployGivesUpOnAVMStuckInNew(t *testing.T) {
	composedAt := time.Date(2026, 12, 4, 13, 15, 6, 0, time.UTC)

	for name, tc := range map[string]struct {
		elapsed time.Duration
		stuck   bool
	}{
		"within the grace period": {elapsed: virshNewGrace - time.Second, stuck: false},
		"past the grace period":   {elapsed: virshNewGrace + time.Second, stuck: true},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			stubNow(t, composedAt.Add(tc.elapsed))

			vm := &fakeMachine{systemID: "vm1", powerType: "virsh", hostname: "vm-worker-0-abcde", state: "New", zone: &fakeZone{name: "zone-a"}}
			s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
				mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm1")
				mm.Annotations = map[string]string{vmComposedAtAnnotation: composedAt.Format(time.RFC3339)}
			})
			own(s, vm)

			_, err := s.DeployMachine("userdata")
			var stuck *VMNotProgressingError
			g.Expect(errors.As(err, &stuck)).To(Equal(tc.stuck), "got %v", err)
			if !tc.stuck {
				g.Expect(err).To(MatchError(ErrVMComposing))
			}
			g.Expect(vm.deployer).To(BeNil())
		})
	}
}

// A VM recorded by an older build has no compose time; the grace period starts now instead of
// failing it on the spot.
func TestVirshDeployStartsTheClockForAVMWithoutComposeTime(t *testing.T) {
	g := NewWithT(t)
	at := time.Date(2026, 12, 4, 14, 0, 0, 0, time.UTC)
	stubNow(t, at)

	vm := &fakeMachine{systemID: "vm1", powerType: "virsh", hostname: "vm-worker-0-abcde", state: "New", zone: &fakeZone{name: "zone-a"}}
	s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
		mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm1")
	})
	own(s, vm)

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(s.scope.MaasMachine.Annotations).To(HaveKeyWithValue(vmComposedAtAnnotation, at.Format(time.RFC3339)))
}

func TestVirshComposeForwardsTheNICFabric(t *testing.T) {
	g := NewWithT(t)

	host := newComposingHost(&fakeMachine{systemID: "vm1"})
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{host}
	s := newVirshService(t, c, nil)
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = []infrav1beta1.VirshNetworkInterface{
		{Name: "eth1", Fabric: "fabric-a", VLAN: "809"},
	}

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(host.composer.params.Values().Get("interfaces")).To(Equal("eth1:fabric=fabric-a,vlan=809"))
}

// MAAS matches the interfaces constraint only against the chosen host's own networks, so a
// host without them must not be retried forever while another host has them.
func TestVirshComposeMovesOnFromAHostWithoutTheRequestedNetworks(t *testing.T) {
	g := NewWithT(t)

	noNet := &fakeVMHost{
		name: "kvm1", zone: &fakeZone{id: 3, name: "zone-a"}, cores: 64, memory: 262144,
		composer: &fakeComposer{err: errors.New("ServerError: 400 Bad Request ({\"__all__\": [\"This pod does not match the specified networks.\"]})")},
	}
	withNet := &fakeVMHost{
		name: "kvm2", zone: &fakeZone{id: 3, name: "zone-a"}, cores: 16, memory: 65536,
		composer: &fakeComposer{result: &fakeMachine{systemID: "vm2"}},
	}
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{noNet, withNet}
	s := newVirshService(t, c, nil)
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = []infrav1beta1.VirshNetworkInterface{
		{Name: "eth0", SubnetCIDR: "192.0.2.0/24"},
	}

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(noNet.composer.calls).To(Equal(1))
	g.Expect(withNet.composer.calls).To(Equal(1))
	g.Expect(s.scope.MaasMachine.Spec.SystemID).To(Equal(ptr.To("vm2")))
}

func TestVirshComposeWaitsWhenNoHostHasTheRequestedNetworks(t *testing.T) {
	g := NewWithT(t)

	noNet := &fakeVMHost{
		name: "kvm1", zone: &fakeZone{id: 3, name: "zone-a"}, cores: 64, memory: 262144,
		composer: &fakeComposer{err: errors.New("ServerError: 400 Bad Request ({\"__all__\": [\"MAAS DHCP must be enabled on at least one VLAN attached to the specified interfaces.\"]})")},
	}
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{noNet}
	s := newVirshService(t, c, nil)
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = []infrav1beta1.VirshNetworkInterface{
		{Name: "eth0", SubnetCIDR: "192.0.2.0/24"},
	}

	_, err := s.DeployMachine("userdata")
	var noHost *virsh.NoEligibleHostError
	g.Expect(errors.As(err, &noHost)).To(BeTrue(), "got %v", err)
}

// MAAS rejects an interfaces constraint on a pod with no known host before composing anything,
// so the next host must still be tried.
func TestVirshComposeMovesOnFromAPodWithoutAKnownHost(t *testing.T) {
	g := NewWithT(t)

	unknown := &fakeVMHost{
		name: "kvm1", zone: &fakeZone{id: 3, name: "zone-a"}, cores: 64, memory: 262144,
		composer: &fakeComposer{err: errors.New("ServerError: 400 Bad Request ({\"__all__\": [\"Pod must be on a known host if interfaces are specified.\"]})")},
	}
	known := &fakeVMHost{
		name: "kvm2", zone: &fakeZone{id: 3, name: "zone-a"}, cores: 16, memory: 65536,
		composer: &fakeComposer{result: &fakeMachine{systemID: "vm2"}},
	}
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{unknown, known}
	s := newVirshService(t, c, nil)
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = []infrav1beta1.VirshNetworkInterface{
		{Name: "eth0", SubnetCIDR: "192.0.2.0/24"},
	}

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(known.composer.calls).To(Equal(1))
	g.Expect(s.scope.MaasMachine.Spec.SystemID).To(Equal(ptr.To("vm2")))
}

// A VM given up on can still be commissioned by hand; while it is, the condition must not keep
// saying it will not be deployed.
func TestVirshCommissioningReplacesTheNotProgressingCondition(t *testing.T) {
	g := NewWithT(t)

	vm := &fakeMachine{systemID: "vm1", powerType: "virsh", hostname: "vm-worker-0-abcde", state: "Commissioning", zone: &fakeZone{name: "zone-a"}}
	s := newVirshService(t, newFakeClientSet(vm), func(mm *infrav1beta1.MaasMachine) {
		mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm1")
	})
	own(s, vm)
	conditions.Set(s.scope.MaasMachine, metav1.Condition{
		Type: infrav1beta1.MachineDeployedCondition, Status: metav1.ConditionFalse,
		Reason: infrav1beta1.VirshVMNotProgressingReason, Message: "stuck",
	})

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	// The controller resets to DeployStarted before each attempt; matching it keeps the
	// condition stable instead of rewriting it every reconcile.
	g.Expect(conditions.GetReason(s.scope.MaasMachine, infrav1beta1.MachineDeployedCondition)).To(Equal(infrav1beta1.MachineDeployStartedReason))
}

// newReadyVirshVM returns a service whose MaasMachine already records an owned, commissioned VM.
func newReadyVirshVM(t *testing.T, mutate func(*infrav1beta1.MaasMachine)) (*Service, *fakeMachine, *[]string) {
	t.Helper()
	ops := &[]string{}
	vm := &fakeMachine{systemID: "vm1", powerType: "virsh", hostname: "vm-worker-0-abcde", state: "Ready", zone: &fakeZone{name: "zone-a"}, ops: ops}
	c := newFakeClientSet(vm)
	c.nics = &fakeNICs{names: map[string]string{"eth0": "11", "eth1": "12"}, ops: ops}
	c.subnets = &fakeSubnets{ids: map[string]int{"192.0.2.0/24": 3, "198.51.100.0/28": 7}}
	s := newVirshService(t, c, func(mm *infrav1beta1.MaasMachine) {
		mm.Spec.ProviderID = ptr.To("maas:///zone-a/vm1")
		if mutate != nil {
			mutate(mm)
		}
	})
	own(s, vm)
	return s, vm, ops
}

func pxeAndNodeNICs() []infrav1beta1.VirshNetworkInterface {
	return []infrav1beta1.VirshNetworkInterface{
		{Name: "eth0", SubnetCIDR: "192.0.2.0/24", Mode: "auto"},
		{Name: "eth1", SubnetCIDR: "198.51.100.0/28", Mode: "static", DefaultGateway: true},
	}
}

func TestVirshConfiguresStorageAndNICsBeforeDeploy(t *testing.T) {
	g := NewWithT(t)

	s, vm, ops := newReadyVirshVM(t, nil)
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.StorageLayout = "flat"
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = pxeAndNodeNICs()

	_, err := s.DeployMachine("userdata")
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(*ops).To(Equal([]string{
		"storage:flat",
		`link:eth0 subnet=3 mode=auto force=true gw=false ip=""`,
		`link:eth1 subnet=7 mode=static force=true gw=true ip=""`,
		"swap:0",
		"deploy",
	}))
	g.Expect(vm.deployer.deployed).To(BeTrue())
	g.Expect(s.scope.MaasMachine.Annotations).To(HaveKey(vmConfiguredAnnotation))
}

// A retried deploy (for example after MAAS rejected the first one) must not relink NICs, which
// would release and re-pick the static address.
func TestVirshDoesNotReconfigureAConfiguredVM(t *testing.T) {
	g := NewWithT(t)

	s, _, ops := newReadyVirshVM(t, func(mm *infrav1beta1.MaasMachine) {
		mm.Annotations = map[string]string{vmConfiguredAnnotation: "true"}
	})
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.StorageLayout = "flat"
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = pxeAndNodeNICs()

	_, err := s.DeployMachine("userdata")
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(*ops).To(Equal([]string{"swap:0", "deploy"}))
}

func TestVirshWithoutPostComposeSettingsDeploysDirectly(t *testing.T) {
	g := NewWithT(t)

	s, _, ops := newReadyVirshVM(t, nil)
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = []infrav1beta1.VirshNetworkInterface{{Name: "eth0", SubnetCIDR: "192.0.2.0/24"}}

	_, err := s.DeployMachine("userdata")
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(*ops).To(Equal([]string{"swap:0", "deploy"}))
}

func TestVirshMachineStorageLayoutOverridesTheCluster(t *testing.T) {
	g := NewWithT(t)

	s, _, ops := newReadyVirshVM(t, func(mm *infrav1beta1.MaasMachine) {
		mm.Spec.Virsh.StorageLayout = "lvm"
	})
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.StorageLayout = "flat"

	_, err := s.DeployMachine("userdata")
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(*ops).To(Equal([]string{"storage:lvm", "swap:0", "deploy"}))
}

func TestVirshDoesNotDeployWhenANamedInterfaceIsMissing(t *testing.T) {
	g := NewWithT(t)

	s, vm, ops := newReadyVirshVM(t, nil)
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = []infrav1beta1.VirshNetworkInterface{
		{Name: "eth9", SubnetCIDR: "198.51.100.0/28", Mode: "static"},
	}

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ContainSubstring("eth9")))
	g.Expect(*ops).ToNot(ContainElement("deploy"))
	g.Expect(vm.deployer).To(BeNil())
	g.Expect(s.scope.MaasMachine.Annotations).ToNot(HaveKey(vmConfiguredAnnotation))
}

func TestVirshDoesNotDeployWhenStorageLayoutFails(t *testing.T) {
	g := NewWithT(t)

	s, vm, ops := newReadyVirshVM(t, nil)
	vm.storageErr = errors.New("409 not Ready")
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.StorageLayout = "flat"
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = pxeAndNodeNICs()

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ContainSubstring("storage layout")))
	g.Expect(*ops).To(Equal([]string{"storage:flat"}))
	g.Expect(s.scope.MaasMachine.Annotations).ToNot(HaveKey(vmConfiguredAnnotation))
}

func TestVirshDoesNotDeployWhenALinkFails(t *testing.T) {
	g := NewWithT(t)

	s, _, ops := newReadyVirshVM(t, nil)
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.NetworkInterfaces = pxeAndNodeNICs()
	s.maasClient.(*fakeClientSet).nics.linkErr = errors.New("no free IP")

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ContainSubstring("eth0")))
	g.Expect(*ops).ToNot(ContainElement("deploy"))
	g.Expect(s.scope.MaasMachine.Annotations).ToNot(HaveKey(vmConfiguredAnnotation))
}

// Commissioning drops the storage layout and NIC links, so a VM someone re-commissions must be
// configured again once it is Ready.
func TestVirshRecommissionForgetsTheConfiguration(t *testing.T) {
	g := NewWithT(t)

	s, vm, _ := newReadyVirshVM(t, func(mm *infrav1beta1.MaasMachine) {
		mm.Annotations = map[string]string{vmConfiguredAnnotation: "true"}
	})
	vm.state = "Commissioning"

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(s.scope.MaasMachine.Annotations).ToNot(HaveKey(vmConfiguredAnnotation))
}

// MAAS only changes the storage layout of a Ready machine; an unconfigured VM someone allocated
// would otherwise fail SetStorageLayout on every reconcile.
func TestVirshUnconfiguredAllocatedVMIsNotConfiguredOrDeployed(t *testing.T) {
	g := NewWithT(t)

	s, vm, ops := newReadyVirshVM(t, nil)
	vm.state = "Allocated"
	s.scope.ClusterScope.MaasCluster.Spec.Virsh.StorageLayout = "flat"

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ContainSubstring("release it")))
	g.Expect(*ops).To(BeEmpty())
}

func orphanDefineError(hostname string) error {
	return errors.New("Unable to compose machine because: Failed talking to pod: Virsh command ['define', '/tmp/tmp7c3zsxjs'] failed: Failed to define domain from /tmp/tmp7c3zsxjs\nerror: operation failed: domain '" + hostname + "' already exists with uuid 0ab29560-7b10-4e4e-9849-5de66131b524")
}

// Each compose of a name libvirt already has leaks a volume and fails, so after the first such
// failure the VM must not be composed again.
func TestVirshStopsComposingOverAnOrphanDomain(t *testing.T) {
	g := NewWithT(t)

	host := &fakeVMHost{name: "kvm1", cores: 32, memory: 65536, composer: &fakeComposer{}}
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{host}
	s := newVirshService(t, c, nil)
	host.composer.err = orphanDefineError(s.virshVMName())

	_, err := s.DeployMachine("userdata")
	var orphan *virsh.OrphanDomainError
	g.Expect(errors.As(err, &orphan)).To(BeTrue(), "got %v", err)
	g.Expect(s.scope.MaasMachine.Annotations).To(HaveKeyWithValue(vmOrphanDomainAnnotation, "kvm1"))

	_, err = s.DeployMachine("userdata")
	g.Expect(errors.As(err, &orphan)).To(BeTrue(), "got %v", err)
	g.Expect(host.composer.calls).To(Equal(1), "a recorded orphan domain must stop further composes")
}

// Once MAAS knows the domain (someone refreshed the VM host), it is adopted as usual.
func TestVirshAdoptsAnOrphanDomainOnceMAASHasIt(t *testing.T) {
	g := NewWithT(t)

	orphan := &fakeMachine{systemID: "vm9", powerType: "virsh", hostname: "vm-worker-0-abcde", state: "Commissioning", zone: &fakeZone{id: 3, name: "zone-a"}}
	host := &fakeVMHost{name: "kvm1", cores: 32, memory: 65536, composer: &fakeComposer{}}
	c := newFakeClientSet(orphan)
	c.vmHosts.hosts = []maasclient.VMHost{host}
	s := newVirshService(t, c, func(mm *infrav1beta1.MaasMachine) {
		mm.Annotations = map[string]string{vmOrphanDomainAnnotation: "kvm1"}
	})

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ErrVMComposing))
	g.Expect(host.composer.calls).To(BeZero())
	g.Expect(s.scope.MaasMachine.Spec.ProviderID).To(Equal(ptr.To("maas:///zone-a/vm9")))
	g.Expect(s.scope.MaasMachine.Annotations).ToNot(HaveKey(vmOrphanDomainAnnotation))
}

func TestVirshMarksOtherComposeFailures(t *testing.T) {
	g := NewWithT(t)

	host := &fakeVMHost{name: "kvm1", cores: 32, memory: 65536, composer: &fakeComposer{err: errors.New("Connection was closed cleanly.")}}
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{host}
	s := newVirshService(t, c, nil)

	_, err := s.DeployMachine("userdata")
	var failed *ComposeError
	g.Expect(errors.As(err, &failed)).To(BeTrue(), "got %T: %v", err, err)
	g.Expect(s.scope.MaasMachine.Annotations).ToNot(HaveKey(vmOrphanDomainAnnotation))
}

// If the annotation cannot be written, the next reconcile reads the MaasMachine without it and
// composes again, so the error must still slow the retry down.
func TestVirshKeepsTheOrphanErrorWhenTheAnnotationCannotBeSaved(t *testing.T) {
	g := NewWithT(t)

	host := &fakeVMHost{name: "kvm1", cores: 32, memory: 65536, composer: &fakeComposer{}}
	c := newFakeClientSet()
	c.vmHosts.hosts = []maasclient.VMHost{host}
	s := newVirshServiceWithInterceptor(t, c, nil, interceptor.Funcs{
		Patch: func(context.Context, client.WithWatch, client.Object, client.Patch, ...client.PatchOption) error {
			return errors.New("apiserver unavailable")
		},
	})
	host.composer.err = orphanDefineError(s.virshVMName())

	_, err := s.DeployMachine("userdata")
	var orphan *virsh.OrphanDomainError
	g.Expect(errors.As(err, &orphan)).To(BeTrue(), "got %T: %v", err, err)
	g.Expect(err.Error()).To(ContainSubstring("apiserver unavailable"))
}

// With swap_size unset MAAS lets curtin create /swap.img, and kubelet refuses to start with
// swap on, so the VM deploys but never joins.
func TestVirshDoesNotDeployWhenSwapCannotBeDisabled(t *testing.T) {
	g := NewWithT(t)

	s, vm, ops := newReadyVirshVM(t, nil)
	vm.updateErr = errors.New("409 conflict")

	_, err := s.DeployMachine("userdata")
	g.Expect(err).To(MatchError(ContainSubstring("swap")))
	g.Expect(*ops).ToNot(ContainElement("deploy"))
}

func TestVirshDisablesSwapWhenDeployingFromAllocated(t *testing.T) {
	g := NewWithT(t)

	s, vm, ops := newReadyVirshVM(t, func(mm *infrav1beta1.MaasMachine) {
		mm.Annotations = map[string]string{vmConfiguredAnnotation: "true"}
	})
	vm.state = "Allocated"

	_, err := s.DeployMachine("userdata")
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(*ops).To(Equal([]string{"swap:0", "deploy"}))
}
