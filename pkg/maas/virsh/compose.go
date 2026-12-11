package virsh

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/pkg/errors"
	"github.com/spectrocloud/maas-client-go/maasclient"
)

// ComposeRequest describes the VM to compose on a selected virsh host.
type ComposeRequest struct {
	// Hostname must be stable across reconciles -- see HostnameTakenError.
	Hostname string
	Cores    int
	MemoryMB int
	DiskGB   int
	// StoragePool is the libvirt storage pool for the disk; empty uses the host default.
	StoragePool string
	// Interfaces are the VM's NICs in attach order; the first is the PXE NIC. Empty lets MAAS
	// choose a single NIC.
	Interfaces []NetworkInterface
}

// NetworkInterface is one VM NIC, matched by MAAS against the VM host's interfaces.
type NetworkInterface struct {
	Name       string
	SubnetCIDR string
	VLAN       string
	Fabric     string
	// Mode and DefaultGateway configure the NIC's link after commissioning; they are not part
	// of the compose request.
	Mode           string
	DefaultGateway bool
}

// HostnameTakenError signals that MAAS already has a machine with the requested hostname.
//
// Compose is not idempotent -- a retry creates a second VM -- and the controller composes
// before it can record the system ID. Any interruption in that window produces this error with
// a real VM already on the hypervisor, so callers must adopt it rather than retry. Treating it
// as a generic failure leaks the VM: nothing references it, so nothing deletes it.
type HostnameTakenError struct {
	Hostname string
	Cause    error
}

func (e *HostnameTakenError) Error() string {
	return fmt.Sprintf("a machine named %q already exists in MAAS: %v", e.Hostname, e.Cause)
}

func (e *HostnameTakenError) Unwrap() error { return e.Cause }

// HostNetworksError signals that the selected host has none of the requested networks, or no
// DHCP on them. MAAS matches the interfaces constraint only against that host, so another
// host may still fit.
type HostNetworksError struct {
	Host  string
	Cause error
}

func (e *HostNetworksError) Error() string {
	return fmt.Sprintf("host %q lacks the requested networks: %v", e.Host, e.Cause)
}

func (e *HostNetworksError) Unwrap() error { return e.Cause }

func isHostNetworksMismatch(err error) bool {
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "does not match the specified networks") ||
		strings.Contains(s, "dhcp must be enabled on at least one vlan") ||
		strings.Contains(s, "must be on a known host if interfaces are specified")
}

// OrphanDomainError is libvirt refusing to define the VM because a domain with its hostname
// already exists on the host while MAAS has no machine for it. MAAS leaves one when the region
// loses the rack mid-compose, and every further compose of that name leaks a volume before its
// define fails.
type OrphanDomainError struct {
	Host     string
	Hostname string
	Cause    error
}

func (e *OrphanDomainError) Error() string {
	return fmt.Sprintf("virsh: host %q already has libvirt domain %q, which MAAS has no machine for; not composing it again. Remove it on the host with: virsh undefine %s --remove-all-storage. The compose that found it also left an unattached volume in the host's storage pool",
		e.Host, e.Hostname, e.Hostname)
}

func (e *OrphanDomainError) Unwrap() error { return e.Cause }

// isOrphanDomain matches libvirt's define error for this exact domain name only.
func isOrphanDomain(err error, hostname string) bool {
	return strings.Contains(strings.ToLower(err.Error()), "domain '"+strings.ToLower(hostname)+"' already exists")
}

// isHostnameTaken recognises MAAS's duplicate-hostname rejection, which arrives as a 400 with
// a validation message rather than a typed error. Both words must match: misreading an
// unrelated failure as a duplicate would make the caller adopt some other machine.
func isHostnameTaken(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "hostname") && strings.Contains(s, "already exists")
}

// Compose creates a VM on the given virsh host.
//
// Zone and pool come from the selected host, not the request: a VM cannot be in a different
// zone from the hypervisor running it, and a VM whose recorded failure domain is wrong
// corrupts every rack-spreading decision downstream.
func Compose(ctx context.Context, host maasclient.VMHost, req ComposeRequest) (maasclient.Machine, error) {
	if host == nil {
		return nil, errors.New("virsh: no host selected")
	}
	if req.Hostname == "" {
		return nil, errors.New("virsh: compose requires a stable hostname")
	}

	params := maasclient.ParamsBuilder().
		Set("hostname", req.Hostname).
		Set("cores", fmt.Sprintf("%d", req.Cores)).
		Set("memory", fmt.Sprintf("%d", req.MemoryMB))

	// MAAS parses storage as "label:size(tag,...)" and picks the pool named in the tags.
	// Omit it entirely when no size was asked for, so that a zero does not become a request
	// for a 0 GB disk.
	if req.DiskGB > 0 {
		if req.StoragePool != "" {
			if strings.ContainsAny(req.StoragePool, ",()") {
				return nil, errors.Errorf("virsh: storage pool name %q cannot be used in a MAAS storage constraint", req.StoragePool)
			}
			params.Set("storage", fmt.Sprintf("root:%d(%s)", req.DiskGB, req.StoragePool))
		} else {
			params.Set("storage", fmt.Sprintf("%d", req.DiskGB))
		}
	}

	if len(req.Interfaces) > 0 {
		ifaces, err := renderInterfaces(req.Interfaces)
		if err != nil {
			return nil, err
		}
		params.Set("interfaces", ifaces)
	}

	if z := host.Zone(); z != nil {
		params.Set("zone", fmt.Sprintf("%d", z.ID()))
	}
	if p := host.ResourcePool(); p != nil {
		params.Set("pool", fmt.Sprintf("%d", p.ID()))
	}

	m, err := host.Composer().Compose(ctx, params)
	if err != nil {
		if isOrphanDomain(err, req.Hostname) {
			return nil, &OrphanDomainError{Host: host.Name(), Hostname: req.Hostname, Cause: err}
		}
		if isHostnameTaken(err) {
			return nil, &HostnameTakenError{Hostname: req.Hostname, Cause: err}
		}
		if isHostNetworksMismatch(err) {
			return nil, &HostNetworksError{Host: host.Name(), Cause: err}
		}
		return nil, errors.Wrapf(err, "virsh: compose on host %q failed", host.Name())
	}
	return m, nil
}

// IsVirshVM reports whether m is a VM on a virsh VM host.
func IsVirshVM(m maasclient.Machine) bool {
	return strings.EqualFold(m.PowerType(), "virsh")
}

// FindByHostname locates a virsh VM by hostname, for adopting a VM that an earlier compose
// created but never recorded. Returns nil, nil when there is no such VM.
func FindByHostname(ctx context.Context, client maasclient.ClientSetInterface, hostname string) (maasclient.Machine, error) {
	machines, err := client.Machines().List(ctx, nil)
	if err != nil {
		return nil, errors.Wrap(err, "virsh: unable to list machines to adopt by hostname")
	}
	for _, m := range machines {
		if IsVirshVM(m) && strings.EqualFold(m.Hostname(), hostname) {
			return m, nil
		}
	}
	return nil, nil
}

// DefaultPoolName returns the name of MAAS's default resource pool, which has ID 0.
func DefaultPoolName(ctx context.Context, client maasclient.ClientSetInterface) (string, error) {
	pools, err := client.ResourcePools().List(ctx, nil)
	if err != nil {
		return "", errors.Wrap(err, "virsh: unable to list resource pools")
	}
	for _, p := range pools {
		if p.ID() == 0 {
			return p.Name(), nil
		}
	}
	return "", nil
}

// interfaceLabel is MAAS's label rule for the interfaces constraint.
var interfaceLabel = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]*$`)

// renderInterfaces builds MAAS's labeled interfaces constraint, "eth0:subnet_cidr=...;eth1:...".
// MAAS splits it on ; and , (and only the first : and =), so a value containing ; or , would
// silently become a different constraint; those are rejected here instead.
func renderInterfaces(nics []NetworkInterface) (string, error) {
	parts := make([]string, 0, len(nics))
	for _, n := range nics {
		if !interfaceLabel.MatchString(n.Name) {
			return "", errors.Errorf("virsh: network interface name %q is not a valid MAAS label", n.Name)
		}
		if n.SubnetCIDR == "" && n.VLAN == "" {
			return "", errors.Errorf("virsh: network interface %q needs a subnetCIDR or vlan", n.Name)
		}
		var kv []string
		for _, f := range []struct{ key, val string }{
			{"fabric", n.Fabric}, {"vlan", n.VLAN}, {"subnet_cidr", n.SubnetCIDR},
		} {
			if f.val != "" {
				kv = append(kv, f.key+"="+f.val)
			}
		}
		for _, v := range []string{n.Fabric, n.VLAN, n.SubnetCIDR} {
			if strings.ContainsAny(v, ",;") {
				return "", errors.Errorf("virsh: network interface %q: %q cannot be used in a MAAS interfaces constraint", n.Name, v)
			}
		}
		parts = append(parts, n.Name+":"+strings.Join(kv, ","))
	}
	return strings.Join(parts, ";"), nil
}
