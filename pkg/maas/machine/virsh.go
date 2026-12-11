package machine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pkg/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/virsh"
	"github.com/spectrocloud/maas-client-go/maasclient"
	"sigs.k8s.io/cluster-api/util/conditions"
)

// vmNameAnnotation records the composed VM's MAAS hostname, so a reconcile interrupted between
// compose and the status write can adopt the orphan instead of composing a second VM.
// See virsh.HostnameTakenError.
const vmNameAnnotation = "maas.spectrocloud.com/vm-name"

// virshOwnerTagPrefix marks a composed VM with the cluster that owns it. Not maas-lxd-wlc-:
// host maintenance treats that prefix as an LXD workload VM.
const virshOwnerTagPrefix = "maas-virsh-wlc-"

const (
	vmStateCommissioning       = infrav1beta1.MachineState("Commissioning")
	vmStateTesting             = infrav1beta1.MachineState("Testing")
	vmStateFailedCommissioning = infrav1beta1.MachineState("Failed commissioning")
	vmStateFailedTesting       = infrav1beta1.MachineState("Failed testing")
)

// vmOrphanDomainAnnotation records the host holding a libvirt domain named after this
// machine's VM that MAAS does not know; while set, the VM is not composed again.
const vmOrphanDomainAnnotation = "maas.spectrocloud.com/vm-orphan-domain-host"

// ComposeError is a compose that failed for a reason not handled elsewhere. MAAS can leak a
// volume on each failed compose, so the controller retries it slowly rather than backing off
// from milliseconds.
type ComposeError struct{ Cause error }

func (e *ComposeError) Error() string { return e.Cause.Error() }
func (e *ComposeError) Unwrap() error { return e.Cause }

// vmComposedAtAnnotation records when the VM was composed or adopted (RFC 3339).
const vmComposedAtAnnotation = "maas.spectrocloud.com/vm-composed-at"

// vmConfiguredAnnotation records that the VM's storage layout and NIC links were applied, so a
// retried deploy does not apply them again.
const vmConfiguredAnnotation = "maas.spectrocloud.com/vm-configured"

// virshNewGrace bounds how long a composed VM may stay New. MAAS moves a composed VM to
// Commissioning within seconds and never times out New itself; a VM still New after this was
// aborted (for example its power-on failed) and will not progress.
const virshNewGrace = 5 * time.Minute

var now = time.Now

// VMNotProgressingError reports a composed VM that MAAS will not take to Ready on its own.
type VMNotProgressingError struct {
	SystemID string
	State    infrav1beta1.MachineState
}

func (e *VMNotProgressingError) Error() string {
	return fmt.Sprintf("virsh: composed VM %s is stuck in %q; it will not be deployed", e.SystemID, e.State)
}

// virshVMName returns a stable MAAS hostname for this machine's VM, persisting it on first
// use. It is the only handle on a VM that was composed but not yet recorded, so it is derived
// from the Machine name and UID, both fixed for the life of the Machine.
func (s *Service) virshVMName() string {
	mm := s.scope.MaasMachine
	if n := mm.Annotations[vmNameAnnotation]; n != "" {
		return n
	}

	name := s.generatedVirshVMName()
	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	mm.Annotations[vmNameAnnotation] = name
	return name
}

func (s *Service) generatedVirshVMName() string {
	uid := string(s.scope.Machine.UID)
	short := uid
	if len(uid) > 5 {
		short = uid[:5]
	}
	// Lowercase so adopt-by-hostname cannot miss on case alone.
	return strings.ToLower(fmt.Sprintf("vm-%s-%s", s.scope.Machine.Name, short))
}

// virshOwnerTag hashes the cluster's namespace and name, which, unlike the annotations and
// spec fields that name a VM, a tenant cannot set for another cluster. deriveClusterID is not
// used: its "cluster-<id>" shortcut and hash fallback share one value space, so two
// namespaces can derive the same ID.
func (s *Service) virshOwnerTag() string {
	sum := sha256.Sum256([]byte(s.scope.Cluster.Namespace + "/" + s.scope.Cluster.Name))
	return virshOwnerTagPrefix + hex.EncodeToString(sum[:16])
}

// requireVirshVM guards every action taken on a machine named by spec.systemID,
// spec.providerID or the vm-name annotation: all three are user-writable.
func requireVirshVM(m maasclient.Machine, action string) error {
	if !virsh.IsVirshVM(m) {
		return errors.Errorf("virsh: refusing to %s machine %s: power type %q is not virsh", action, m.SystemID(), m.PowerType())
	}
	return nil
}

func (s *Service) requireOwnedVirshVM(m maasclient.Machine, action string) error {
	if err := requireVirshVM(m, action); err != nil {
		return err
	}
	if !slices.Contains(m.Tags(), s.virshOwnerTag()) {
		return errors.Errorf("virsh: refusing to %s machine %s: not owned by this cluster (no %q tag)", action, m.SystemID(), s.virshOwnerTag())
	}
	return nil
}

// requireAdoptableVirshVM also accepts an untagged VM, which a compose interrupted before
// tagging leaves behind, but only under the hostname generated from the Machine UID: the
// vm-name annotation is user-writable.
func (s *Service) requireAdoptableVirshVM(m maasclient.Machine) error {
	if !slices.ContainsFunc(m.Tags(), func(t string) bool { return strings.HasPrefix(t, virshOwnerTagPrefix) }) &&
		strings.EqualFold(m.Hostname(), s.generatedVirshVMName()) {
		return requireVirshVM(m, "adopt")
	}
	return s.requireOwnedVirshVM(m, "adopt")
}

// virshSelectOptions builds host constraints from the cluster and machine specs.
//
// The precedence rules themselves live in virsh.MergeSelectOptions, where they are unit
// tested; this function only adapts the CRD shapes to that call.
func (s *Service) virshSelectOptions() virsh.SelectOptions {
	mm := s.scope.MaasMachine

	defaults := virsh.ClusterDefaults{}
	if cfg := s.scope.ClusterScope.GetVirshConfig(); cfg != nil {
		defaults.Zone = cfg.Zone
		defaults.ResourcePool = cfg.ResourcePool
		defaults.HostTags = cfg.HostTags
		defaults.StoragePool = cfg.StoragePool
		defaults.NetworkInterfaces = toVirshNICs(cfg.NetworkInterfaces)
		defaults.StorageLayout = cfg.StorageLayout
	}

	p := virsh.Placement{HostTags: s.scope.VirshHostTags(), StoragePool: s.scope.VirshStoragePool()}
	if v := mm.Spec.Virsh; v != nil {
		p.NetworkInterfaces = toVirshNICs(v.NetworkInterfaces)
		p.StorageLayout = v.StorageLayout
	}

	if mm.Spec.FailureDomain != nil && *mm.Spec.FailureDomain != "" {
		p.FailureDomain = *mm.Spec.FailureDomain
	} else if s.scope.Machine.Spec.FailureDomain != "" {
		p.FailureDomain = s.scope.Machine.Spec.FailureDomain
	}
	if mm.Spec.ResourcePool != nil && *mm.Spec.ResourcePool != "" {
		p.ResourcePool = *mm.Spec.ResourcePool
	}
	if mm.Spec.MinCPU != nil {
		p.Cores = *mm.Spec.MinCPU
	}
	if mm.Spec.MinMemoryInMB != nil {
		p.MemoryMB = *mm.Spec.MinMemoryInMB
	}
	if mm.Spec.MinDiskSizeInGB != nil {
		p.DiskGB = *mm.Spec.MinDiskSizeInGB
	}

	return virsh.MergeSelectOptions(defaults, p)
}

func toVirshNICs(in []infrav1beta1.VirshNetworkInterface) []virsh.NetworkInterface {
	out := make([]virsh.NetworkInterface, 0, len(in))
	for _, n := range in {
		out = append(out, virsh.NetworkInterface{
			Name: n.Name, SubnetCIDR: n.SubnetCIDR, VLAN: n.VLAN, Fabric: n.Fabric,
			Mode: n.Mode, DefaultGateway: n.DefaultGateway,
		})
	}
	return out
}

// PrepareVirshVM composes a VM on a virsh host and records its system ID; it does not deploy.
// Adopts an existing VM when one is found, so repeated calls are safe.
func (s *Service) PrepareVirshVM(ctx context.Context) (*infrav1beta1.Machine, error) {
	mm := s.scope.MaasMachine

	if mm.Spec.SystemID != nil && *mm.Spec.SystemID != "" {
		m, err := s.maasClient.Machines().Machine(*mm.Spec.SystemID).Get(ctx)
		if err != nil {
			return nil, errors.Wrap(err, "virsh: failed to get composed VM by system-id")
		}
		if err := s.requireOwnedVirshVM(m, "use"); err != nil {
			return nil, err
		}
		return fromSDKTypeToMachine(m), nil
	}
	if id := s.scope.GetInstanceID(); id != nil && *id != "" {
		m, err := s.maasClient.Machines().Machine(*id).Get(ctx)
		if err != nil {
			return nil, errors.Wrap(err, "virsh: failed to get composed VM by provider id")
		}
		if err := s.requireOwnedVirshVM(m, "use"); err != nil {
			return nil, err
		}
		return fromSDKTypeToMachine(m), nil
	}

	vmName := s.virshVMName()
	// Persist the name BEFORE composing: it is the only way back to an orphaned VM.
	_ = s.scope.PatchObject()
	if existing, err := virsh.FindByHostname(ctx, s.maasClient, vmName); err != nil {
		return nil, err
	} else if existing != nil {
		if err := s.requireAdoptableVirshVM(existing); err != nil {
			return nil, err
		}
		s.scope.Info("Adopting a previously composed virsh VM", "hostname", vmName, "system-id", existing.SystemID())
		delete(mm.Annotations, vmOrphanDomainAnnotation)
		return s.recordComposedVM(ctx, existing, "")
	}
	if host := mm.Annotations[vmOrphanDomainAnnotation]; host != "" {
		return nil, &virsh.OrphanDomainError{Host: host, Hostname: vmName}
	}

	hosts, err := s.maasClient.VMHosts().List(ctx, nil)
	if err != nil {
		return nil, errors.Wrap(err, "virsh: unable to list MAAS VM hosts")
	}

	opts := s.virshSelectOptions()
	if opts.ResourcePool != "" {
		if opts.DefaultPoolName, err = virsh.DefaultPoolName(ctx, s.maasClient); err != nil {
			return nil, err
		}
	}
	candidates, err := virsh.SelectHosts(hosts, opts)
	if err != nil {
		return nil, s.waitForVirshHost(err)
	}

	req := virsh.ComposeRequest{
		Hostname:    vmName,
		Cores:       opts.MinCores,
		MemoryMB:    opts.MinMemoryMB,
		DiskGB:      opts.MinDiskGB,
		StoragePool: opts.StoragePool,
		Interfaces:  opts.NetworkInterfaces,
	}

	var lastNetErr error
	for _, host := range candidates {
		s.scope.Info("Composing virsh VM",
			"host", host.Name(), "host-id", host.SystemID(), "hostname", vmName,
			"cores", req.Cores, "memoryMB", req.MemoryMB, "diskGB", req.DiskGB)

		composed, err := virsh.Compose(ctx, host, req)
		if err == nil {
			return s.recordComposedVM(ctx, composed, zoneName(host))
		}
		var netErr *virsh.HostNetworksError
		if errors.As(err, &netErr) {
			lastNetErr = err
			continue
		}
		// A racing reconcile composed it first. Adopt: the VM is real, and failing strands it.
		var taken *virsh.HostnameTakenError
		if errors.As(err, &taken) {
			if existing, ferr := virsh.FindByHostname(ctx, s.maasClient, vmName); ferr == nil && existing != nil {
				if aerr := s.requireAdoptableVirshVM(existing); aerr != nil {
					return nil, aerr
				}
				s.scope.Info("Compose raced; adopting the existing VM", "hostname", vmName)
				return s.recordComposedVM(ctx, existing, zoneName(host))
			}
		}
		var orphan *virsh.OrphanDomainError
		if errors.As(err, &orphan) {
			if mm.Annotations == nil {
				mm.Annotations = map[string]string{}
			}
			mm.Annotations[vmOrphanDomainAnnotation] = orphan.Host
			if perr := s.scope.PatchObject(); perr != nil {
				return nil, errors.Wrapf(err, "virsh: failed to record orphan domain: %v", perr)
			}
			return nil, err
		}
		return nil, &ComposeError{Cause: err}
	}

	return nil, s.waitForVirshHost(&virsh.NoEligibleHostError{
		Considered: len(candidates),
		Reason:     fmt.Sprintf("no eligible host has the requested networks: %v", lastNetErr),
	})
}

// waitForVirshHost records that the machine is waiting for a suitable host. A condition rather
// than a hard failure: usually every hypervisor is momentarily full, which resolves itself.
func (s *Service) waitForVirshHost(err error) error {
	conditions.Set(s.scope.MaasMachine, metav1.Condition{
		Type:    infrav1beta1.MachineDeployedCondition,
		Status:  metav1.ConditionFalse,
		Reason:  infrav1beta1.MachineDeployingReason,
		Message: fmt.Sprintf("waiting for a virsh VM host: %v", err),
	})
	return err
}

func zoneName(h maasclient.VMHost) string {
	if z := h.Zone(); z != nil && !hasNilValue(z) {
		return z.Name()
	}
	return ""
}

// recordComposedVM persists the composed VM's identity onto the MaasMachine. fallbackZone is
// used when m carries no zone: Compose returns a handle without fetched details, whose Zone()
// is a typed nil. The owner tag goes on before the system ID is recorded, so every recorded VM
// passes requireOwnedVirshVM.
func (s *Service) recordComposedVM(ctx context.Context, m maasclient.Machine, fallbackZone string) (*infrav1beta1.Machine, error) {
	tag := s.virshOwnerTag()
	// Create fails when the tag already exists; Assign below reports anything real.
	_ = s.maasClient.Tags().Create(ctx, tag)
	if err := s.maasClient.Tags().Assign(ctx, tag, m.SystemID()); err != nil {
		return nil, errors.Wrapf(err, "virsh: failed to tag VM %s as owned by this cluster", m.SystemID())
	}

	zone := fallbackZone
	if z := m.Zone(); z != nil && !hasNilValue(z) {
		zone = z.Name()
	}
	s.markComposedNow()
	s.scope.SetSystemID(m.SystemID())
	s.scope.SetProviderID(m.SystemID(), zone)
	if zone != "" {
		s.scope.SetFailureDomain(zone)
	}
	if err := s.scope.PatchObject(); err != nil {
		// The VM exists but is unrecorded; the vm-name annotation is what lets the next
		// reconcile adopt it.
		return nil, errors.Wrapf(err, "virsh: composed VM %s but failed to record it", m.SystemID())
	}
	return fromSDKTypeToMachine(m), nil
}

// markComposedNow records the compose time unless one is already recorded.
func (s *Service) markComposedNow() {
	mm := s.scope.MaasMachine
	if mm.Annotations[vmComposedAtAnnotation] != "" {
		return
	}
	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	mm.Annotations[vmComposedAtAnnotation] = now().UTC().Format(time.RFC3339)
}

// newForTooLong reports whether the VM has been New for longer than virshNewGrace. A VM
// recorded without a compose time starts its grace period now.
func (s *Service) newForTooLong() bool {
	at, err := time.Parse(time.RFC3339, s.scope.MaasMachine.Annotations[vmComposedAtAnnotation])
	if err != nil {
		delete(s.scope.MaasMachine.Annotations, vmComposedAtAnnotation)
		s.markComposedNow()
		_ = s.scope.PatchObject()
		return false
	}
	return now().Sub(at) > virshNewGrace
}

// clearNotProgressing drops a VirshVMNotProgressing condition once the VM progresses again, for
// example after it was commissioned by hand. It sets exactly what the controller sets before a
// deploy attempt, so the condition does not change on every reconcile.
func (s *Service) clearNotProgressing() {
	mm := s.scope.MaasMachine
	if conditions.GetReason(mm, infrav1beta1.MachineDeployedCondition) != infrav1beta1.VirshVMNotProgressingReason {
		return
	}
	conditions.Set(mm, metav1.Condition{
		Type:   infrav1beta1.MachineDeployedCondition,
		Status: metav1.ConditionFalse,
		Reason: infrav1beta1.MachineDeployStartedReason,
	})
}

// configureComposedVM applies the storage layout and NIC links MAAS needs to deploy a composed
// VM, after commissioning has reset them. MAAS changes a storage layout only in Ready.
func (s *Service) configureComposedVM(ctx context.Context, m maasclient.Machine, st infrav1beta1.MachineState) error {
	mm := s.scope.MaasMachine
	if mm.Annotations[vmConfiguredAnnotation] != "" {
		return nil
	}
	opts := s.virshSelectOptions()

	var links []virsh.NetworkInterface
	for _, n := range opts.NetworkInterfaces {
		if n.Mode != "" {
			links = append(links, n)
		}
	}
	if opts.StorageLayout == "" && len(links) == 0 {
		return nil
	}
	if st != infrav1beta1.MachineStateReady {
		return errors.Errorf("virsh: VM %s is %s before capmaas configured it; release it in MAAS so it can be configured", m.SystemID(), st)
	}

	if opts.StorageLayout != "" {
		if err := m.SetStorageLayout(ctx, opts.StorageLayout); err != nil {
			return errors.Wrapf(err, "virsh: failed to set storage layout %q on VM %s", opts.StorageLayout, m.SystemID())
		}
	}

	if len(links) > 0 {
		ifaces, err := s.maasClient.NetworkInterfaces().Get(ctx, m.SystemID())
		if err != nil {
			return errors.Wrapf(err, "virsh: failed to list interfaces of VM %s", m.SystemID())
		}
		ids := map[string]string{}
		for _, i := range ifaces {
			ids[i.Name()] = i.ID()
		}
		for _, n := range links {
			id, ok := ids[n.Name]
			if !ok {
				return errors.Errorf("virsh: VM %s has no interface %q", m.SystemID(), n.Name)
			}
			subnetID, err := s.maasClient.Subnets().GetIDByCIDR(ctx, n.SubnetCIDR)
			if err != nil {
				return errors.Wrapf(err, "virsh: failed to find subnet %s", n.SubnetCIDR)
			}
			// force drops the link commissioning made, which lands on the VLAN's first subnet.
			err = s.maasClient.NetworkInterfaces().Interface(m.SystemID(), id).LinkSubnetWithOptions(ctx, maasclient.LinkSubnetOptions{
				SubnetID:       strconv.Itoa(subnetID),
				Mode:           n.Mode,
				Force:          true,
				DefaultGateway: n.DefaultGateway,
			})
			if err != nil {
				return errors.Wrapf(err, "virsh: failed to link %s of VM %s to %s", n.Name, m.SystemID(), n.SubnetCIDR)
			}
		}
	}

	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	mm.Annotations[vmConfiguredAnnotation] = "true"
	if err := s.scope.PatchObject(); err != nil {
		return errors.Wrapf(err, "virsh: configured VM %s but failed to record it", m.SystemID())
	}
	return nil
}

// createVirshVM composes on the first pass and deploys once the VM exists.
func (s *Service) createVirshVM(ctx context.Context, userDataB64 string) (*infrav1beta1.Machine, error) {
	mm := s.scope.MaasMachine

	if id := s.scope.GetInstanceID(); id != nil && *id != "" {
		m, err := s.maasClient.Machines().Machine(*id).Get(ctx)
		if err != nil {
			return nil, errors.Wrap(err, "virsh: failed to get composed VM for deploy")
		}
		if err := s.requireOwnedVirshVM(m, "deploy"); err != nil {
			return nil, err
		}

		// MAAS commissions a composed VM before it can be deployed, and rejects a deploy
		// request in the meantime.
		switch st := infrav1beta1.MachineState(m.State()); st {
		case infrav1beta1.MachineStateReady, infrav1beta1.MachineStateAllocated:
			if err := s.configureComposedVM(ctx, m, st); err != nil {
				return nil, err
			}
		case infrav1beta1.MachineStateNew:
			if s.newForTooLong() {
				return nil, &VMNotProgressingError{SystemID: m.SystemID(), State: st}
			}
			s.clearNotProgressing()
			return nil, ErrVMComposing
		case vmStateCommissioning, vmStateTesting:
			s.clearNotProgressing()
			// Commissioning resets the storage layout and NIC links.
			delete(mm.Annotations, vmConfiguredAnnotation)
			return nil, ErrVMComposing
		case vmStateFailedCommissioning, vmStateFailedTesting:
			return nil, &VMNotProgressingError{SystemID: m.SystemID(), State: st}
		default:
			return nil, errors.Errorf("virsh: composed VM %s is %q, not ready to deploy", m.SystemID(), st)
		}

		// As for bare metal: with swap_size unset curtin creates /swap.img, and kubelet will
		// not start with swap on.
		if _, err := m.Modifier().SetSwapSize(0).Update(ctx); err != nil {
			return nil, errors.Wrapf(err, "virsh: failed to disable swap on VM %s", m.SystemID())
		}

		osystem, distroSeries := splitImage(mm.Spec.Image)
		deploying, err := m.Deployer().
			SetUserData(userDataB64).
			SetOSSystem(osystem).
			SetEphemeralDeploy(mm.Spec.DeployInMemory).
			SetDistroSeries(distroSeries).Deploy(ctx)
		if err != nil {
			return nil, errors.Wrap(err, "virsh: failed to deploy composed VM")
		}

		zone := ""
		if z := deploying.Zone(); z != nil && !hasNilValue(z) {
			zone = z.Name()
		}
		s.scope.SetSystemID(deploying.SystemID())
		s.scope.SetProviderID(deploying.SystemID(), zone)
		if zone != "" {
			s.scope.SetFailureDomain(zone)
		}
		_ = s.scope.PatchObject()

		res := fromSDKTypeToMachine(deploying)
		if res.AvailabilityZone == "" {
			res.AvailabilityZone = zone
		}
		return res, nil
	}

	if _, err := s.PrepareVirshVM(ctx); err != nil {
		return nil, errors.Wrap(err, "virsh: compose failed prior to deploy")
	}
	conditions.Set(mm, metav1.Condition{
		Type:    infrav1beta1.MachineDeployedCondition,
		Status:  metav1.ConditionFalse,
		Reason:  infrav1beta1.MachineDeployingReason,
		Message: "virsh VM composed; commissioning",
	})
	_ = s.scope.PatchObject()
	return nil, ErrVMComposing
}

// deleteVirshVM deletes a composed VM from MAAS, which removes it and its disks from the
// hypervisor. It is not released first: release fails for a VM that never left Ready, and an
// erase is wasted on disks about to be destroyed.
func (s *Service) deleteVirshVM(ctx context.Context, systemID string) error {
	vm := s.maasClient.Machines().Machine(systemID)
	m, err := vm.Get(ctx)
	if err != nil {
		if isNotFound(err) {
			return nil
		}
		return errors.Wrapf(err, "virsh: failed to get VM %s for deletion", systemID)
	}

	if err := s.requireOwnedVirshVM(m, "delete"); err != nil {
		return err
	}
	want := s.scope.MaasMachine.Annotations[vmNameAnnotation]
	if want == "" {
		want = s.generatedVirshVMName()
	}
	if !strings.EqualFold(m.Hostname(), want) {
		return errors.Errorf("virsh: refusing to delete machine %s: hostname %q is not this machine's VM %q", systemID, m.Hostname(), want)
	}

	s.scope.Info("Deleting virsh VM", "system-id", systemID, "hostname", want)
	if err := vm.Delete(ctx); err != nil && !isNotFound(err) {
		return errors.Wrapf(err, "virsh: failed to delete VM %s", systemID)
	}
	return nil
}
