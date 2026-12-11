package virsh

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/spectrocloud/maas-client-go/maasclient"
)

// --- test doubles ---------------------------------------------------------------------------

type recordingComposer struct {
	gotParams maasclient.Params
	returnErr error
	machine   maasclient.Machine
	calls     int
}

func (c *recordingComposer) Compose(ctx context.Context, p maasclient.Params) (maasclient.Machine, error) {
	c.calls++
	c.gotParams = p
	if c.returnErr != nil {
		return nil, c.returnErr
	}
	return c.machine, nil
}

type composableHost struct {
	*fakeHost
	composer *recordingComposer
}

func (h *composableHost) Composer() maasclient.VMComposer { return h.composer }

func newComposableHost(name, zone, pool string, composer *recordingComposer) *composableHost {
	return &composableHost{fakeHost: virshHost(name, zone, pool, 64, 262144), composer: composer}
}

// --- tests ----------------------------------------------------------------------------------

func TestComposeSendsTheVMShape(t *testing.T) {
	c := &recordingComposer{machine: nil}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	_, err := Compose(context.Background(), host, ComposeRequest{
		Hostname: "vm-c1-01-abcde", Cores: 4, MemoryMB: 8192, DiskGB: 100,
	})
	if err != nil {
		t.Fatalf("Compose() error = %v", err)
	}
	if c.calls != 1 {
		t.Fatalf("composer called %d times, want 1", c.calls)
	}

	got := c.gotParams.Values()
	for k, want := range map[string]string{
		"hostname": "vm-c1-01-abcde",
		"cores":    "4",
		"memory":   "8192",
		"storage":  "100",
	} {
		if got.Get(k) != want {
			t.Errorf("param %q = %q, want %q", k, got.Get(k), want)
		}
	}
}

// TestComposeUsesTheHostsZoneNotTheRequests pins a correctness property that is easy to get
// wrong and silent when wrong: a VM cannot be in a different zone from its hypervisor, so the
// zone must come from the selected host. Sending a desired zone instead would let MAAS record
// a failure domain that is a lie, corrupting every rack-spreading decision downstream.
func TestComposeUsesTheHostsZoneNotTheRequests(t *testing.T) {
	c := &recordingComposer{}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	if _, err := Compose(context.Background(), host, ComposeRequest{
		Hostname: "vm-x", Cores: 2, MemoryMB: 4096,
	}); err != nil {
		t.Fatalf("Compose() error = %v", err)
	}
	// fakeZone/fakePool report ID 0; the point is that the keys are sent from the host at all.
	if _, ok := c.gotParams.Values()["zone"]; !ok {
		t.Error("compose params must carry the selected host's zone")
	}
	if _, ok := c.gotParams.Values()["pool"]; !ok {
		t.Error("compose params must carry the selected host's resource pool")
	}
}

func TestComposeStoragePoolQualifiesTheDisk(t *testing.T) {
	c := &recordingComposer{}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	if _, err := Compose(context.Background(), host, ComposeRequest{
		Hostname: "vm-x", Cores: 2, MemoryMB: 4096, DiskGB: 60, StoragePool: "fast",
	}); err != nil {
		t.Fatalf("Compose() error = %v", err)
	}
	// MAAS parses storage as label:size(tags); the pool is selected by naming it in the tags.
	if got := c.gotParams.Values().Get("storage"); got != "root:60(fast)" {
		t.Fatalf("storage = %q, want %q", got, "root:60(fast)")
	}
}

func TestComposeRejectsStoragePoolThatBreaksTheConstraint(t *testing.T) {
	for _, pool := range []string{"a,b", "a(b", "a)b"} {
		c := &recordingComposer{}
		host := newComposableHost("kvm1", "zone-a", "pool-a", c)

		_, err := Compose(context.Background(), host, ComposeRequest{
			Hostname: "vm-x", Cores: 2, MemoryMB: 4096, DiskGB: 60, StoragePool: pool,
		})
		if err == nil {
			t.Errorf("storage pool %q must be rejected", pool)
		}
		if c.calls != 0 {
			t.Errorf("storage pool %q reached MAAS", pool)
		}
	}
}

// TestComposeOmitsZeroDisk: sending "storage=0" would ask MAAS for a zero-sized disk rather
// than for the host default.
func TestComposeOmitsZeroDisk(t *testing.T) {
	c := &recordingComposer{}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	if _, err := Compose(context.Background(), host, ComposeRequest{
		Hostname: "vm-x", Cores: 2, MemoryMB: 4096, DiskGB: 0,
	}); err != nil {
		t.Fatalf("Compose() error = %v", err)
	}
	if _, present := c.gotParams.Values()["storage"]; present {
		t.Fatal("storage must be omitted entirely when no disk size is requested")
	}
}

// TestComposeSurfacesHostnameTakenAsTypedError is the VM-leak guard.
//
// Composition is not idempotent at the MAAS API: a retried compose creates a SECOND VM. The
// controller composes before it records the system ID, so any interruption in that window
// produces this error with a real VM already on the hypervisor. If it is not distinguishable,
// the caller retries, MAAS refuses, and the orphan is never adopted or deleted -- it just holds
// capacity until a human finds it.
func TestComposeSurfacesHostnameTakenAsTypedError(t *testing.T) {
	c := &recordingComposer{returnErr: errors.New("Failed to compose machine: hostname already exists")}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	_, err := Compose(context.Background(), host, ComposeRequest{Hostname: "vm-x", Cores: 2, MemoryMB: 4096})

	var taken *HostnameTakenError
	if !errors.As(err, &taken) {
		t.Fatalf("expected *HostnameTakenError so the caller can adopt the orphan, got %T: %v", err, err)
	}
	if taken.Hostname != "vm-x" {
		t.Fatalf("HostnameTakenError.Hostname = %q, want %q", taken.Hostname, "vm-x")
	}
}

// TestComposeDoesNotMisreadUnrelatedErrors is the other half. Misclassifying a generic failure
// as a duplicate would make the caller adopt some unrelated machine.
func TestComposeDoesNotMisreadUnrelatedErrors(t *testing.T) {
	for _, msg := range []string{
		"invalid hostname supplied", // mentions hostname, not a duplicate
		"resource already exists",   // mentions already exists, not a hostname
		"500 internal server error",
	} {
		c := &recordingComposer{returnErr: errors.New(msg)}
		host := newComposableHost("kvm1", "zone-a", "pool-a", c)
		_, err := Compose(context.Background(), host, ComposeRequest{Hostname: "vm-x", Cores: 2, MemoryMB: 4096})

		var taken *HostnameTakenError
		if errors.As(err, &taken) {
			t.Fatalf("error %q must NOT be classified as a duplicate hostname", msg)
		}
		if err == nil {
			t.Fatalf("error %q should still surface as an error", msg)
		}
	}
}

func TestComposeRejectsMissingInputs(t *testing.T) {
	c := &recordingComposer{}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	if _, err := Compose(context.Background(), nil, ComposeRequest{Hostname: "vm-x"}); err == nil {
		t.Error("compose with no host must fail")
	}
	if _, err := Compose(context.Background(), host, ComposeRequest{Hostname: ""}); err == nil {
		t.Error("compose with no hostname must fail")
	}
	if c.calls != 0 {
		t.Fatalf("invalid requests must not reach MAAS, but composer was called %d times", c.calls)
	}
}

func TestComposeSendsNetworkInterfacesInOrder(t *testing.T) {
	c := &recordingComposer{}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	_, err := Compose(context.Background(), host, ComposeRequest{
		Hostname: "vm-cluster-a-abcde", Cores: 4, MemoryMB: 16384,
		Interfaces: []NetworkInterface{
			{Name: "eth0", SubnetCIDR: "192.0.2.0/24"},
			{Name: "eth1", Fabric: "fabric-a", VLAN: "809", SubnetCIDR: "198.51.100.0/28"},
		},
	})
	if err != nil {
		t.Fatalf("Compose() error = %v", err)
	}
	want := "eth0:subnet_cidr=192.0.2.0/24;eth1:fabric=fabric-a,vlan=809,subnet_cidr=198.51.100.0/28"
	if got := c.gotParams.Values().Get("interfaces"); got != want {
		t.Fatalf("interfaces = %q, want %q", got, want)
	}
}

func TestComposeOmitsInterfacesWhenNoneRequested(t *testing.T) {
	c := &recordingComposer{}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	if _, err := Compose(context.Background(), host, ComposeRequest{Hostname: "vm-a", Cores: 1, MemoryMB: 1024}); err != nil {
		t.Fatalf("Compose() error = %v", err)
	}
	if _, present := c.gotParams.Values()["interfaces"]; present {
		t.Fatal("no interfaces were requested, so MAAS must be left to choose the NIC")
	}
}

func TestComposeRejectsInterfacesMAASWouldMisparse(t *testing.T) {
	for name, nic := range map[string]NetworkInterface{
		"no subnet or vlan":    {Name: "eth0", Fabric: "fabric-a"},
		"separator in a value": {Name: "eth0", SubnetCIDR: "10.0.0.0/8;eth9:vlan=1"},
		"separator in a name":  {Name: "eth0:x", SubnetCIDR: "10.0.0.0/8"},
		"empty name":           {SubnetCIDR: "10.0.0.0/8"},
	} {
		t.Run(name, func(t *testing.T) {
			c := &recordingComposer{}
			host := newComposableHost("kvm1", "zone-a", "pool-a", c)
			_, err := Compose(context.Background(), host, ComposeRequest{
				Hostname: "vm-a", Cores: 1, MemoryMB: 1024, Interfaces: []NetworkInterface{nic},
			})
			if err == nil {
				t.Fatal("Compose() accepted an interface MAAS would misparse")
			}
			if c.calls != 0 {
				t.Fatal("nothing must be composed when the request is invalid")
			}
		})
	}
}

// MAAS splits the constraint only on ; and , (and the first : and =), so IPv6 is valid.
func TestComposeAcceptsIPv6SubnetCIDR(t *testing.T) {
	c := &recordingComposer{}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	_, err := Compose(context.Background(), host, ComposeRequest{
		Hostname: "vm-a", Cores: 1, MemoryMB: 1024,
		Interfaces: []NetworkInterface{{Name: "eth0", SubnetCIDR: "2001:db8:10::/64"}},
	})
	if err != nil {
		t.Fatalf("Compose() error = %v", err)
	}
	if got, want := c.gotParams.Values().Get("interfaces"), "eth0:subnet_cidr=2001:db8:10::/64"; got != want {
		t.Fatalf("interfaces = %q, want %q", got, want)
	}
}

// The define error libvirt returns through MAAS when a domain from an earlier, half-finished
// compose is still on the host.
const orphanDefineError = "Unable to compose machine because: Failed talking to pod: Virsh command ['define', '/tmp/tmp7c3zsxjs'] failed: Failed to define domain from /tmp/tmp7c3zsxjs\nerror: operation failed: domain 'vm-x' already exists with uuid 0ab29560-7b10-4e4e-9849-5de66131b524"

func TestComposeSurfacesOrphanDomainAsTypedError(t *testing.T) {
	c := &recordingComposer{returnErr: errors.New(orphanDefineError)}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	_, err := Compose(context.Background(), host, ComposeRequest{Hostname: "vm-x", Cores: 2, MemoryMB: 4096})

	var orphan *OrphanDomainError
	if !errors.As(err, &orphan) {
		t.Fatalf("expected *OrphanDomainError so the caller stops composing, got %T: %v", err, err)
	}
	if orphan.Host != "kvm1" || orphan.Hostname != "vm-x" {
		t.Fatalf("OrphanDomainError = %+v, want host kvm1 and hostname vm-x", orphan)
	}
	// MAAS creates the volume before define fails, so undefine alone does not free it.
	for _, want := range []string{"virsh undefine vm-x --remove-all-storage", "unattached volume"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not tell the operator %q", err, want)
		}
	}
}

func TestComposeOnlyClaimsItsOwnOrphanDomain(t *testing.T) {
	c := &recordingComposer{returnErr: errors.New(strings.ReplaceAll(orphanDefineError, "'vm-x'", "'vm-other'"))}
	host := newComposableHost("kvm1", "zone-a", "pool-a", c)

	_, err := Compose(context.Background(), host, ComposeRequest{Hostname: "vm-x", Cores: 2, MemoryMB: 4096})

	var orphan *OrphanDomainError
	if errors.As(err, &orphan) || err == nil {
		t.Fatalf("another VM's domain must not be claimed as ours, got %T: %v", err, err)
	}
}
