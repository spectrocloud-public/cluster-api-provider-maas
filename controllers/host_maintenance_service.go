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

package controllers

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/go-logr/logr"
	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maint "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
	"github.com/spectrocloud/maas-client-go/maasclient"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// HostEvacuationFinalizer is the finalizer that blocks deletion until evacuation criteria are met
	HostEvacuationFinalizer = "maas.lxd.io/host-evacuation"
)

// EvacuationCheckInterval is the HMC requeue interval. Read it from the shared
// HMC config instead of defining a second hardcoded value.
var EvacuationCheckInterval = maint.DefaultHMCConfig().EvacuationCheckInterval

// HostMaintenanceService provides evacuation logic for MaasMachine controller
type HostMaintenanceService struct {
	client           client.Client
	namespace        string
	tagService       maint.TagService
	inventoryService maint.InventoryService
	// hostPower queries a host's power controller live. Nil means it cannot be
	// read, so a host without the verdict tag is treated as in service.
	hostPower func(ctx context.Context, systemID string) (string, error)
	// vmEvents reads a VM's most recent MAAS events, newest first. Nil means
	// they cannot be read, so a Deployed VM is treated as not being released.
	vmEvents func(ctx context.Context, systemID string) ([]maasclient.Event, error)
}

// NewHostMaintenanceService creates a new host maintenance service.
func NewHostMaintenanceService(k8sClient client.Client, namespace string) (*HostMaintenanceService, error) {
	maasClient, err := maint.NewMAASClient(k8sClient, namespace)
	if err != nil {
		return nil, fmt.Errorf("failed to create MAAS client: %w", err)
	}
	return &HostMaintenanceService{
		client:           k8sClient,
		namespace:        namespace,
		tagService:       maint.NewTagService(maasClient),
		inventoryService: maint.NewInventoryService(maasClient),
		hostPower: func(ctx context.Context, systemID string) (string, error) {
			return queryHostPowerWithin(ctx, func(qctx context.Context) (string, error) {
				return maasClient.Machines().Machine(systemID).QueryPowerState(qctx)
			})
		},
		vmEvents: func(ctx context.Context, systemID string) ([]maasclient.Event, error) {
			ectx, cancel := context.WithTimeout(ctx, vmEventsTimeout)
			defer cancel()
			return maasClient.Machines().Machine(systemID).Events(ectx, maint.ReleaseUnderwayEventsLimit)
		},
	}, nil
}

// AddEvacuationFinalizer adds the evacuation finalizer to a host machine
func (s *HostMaintenanceService) AddEvacuationFinalizer(ctx context.Context, maasMachine *infrav1beta1.MaasMachine, log logr.Logger) error {
	// Only add finalizer to host machines (not VMs)
	if !s.isHostMachine(maasMachine) {
		return nil
	}

	if !containsString(maasMachine.Finalizers, HostEvacuationFinalizer) {
		log.Info("Adding host evacuation finalizer")
		maasMachine.Finalizers = append(maasMachine.Finalizers, HostEvacuationFinalizer)
		return s.client.Update(ctx, maasMachine)
	}
	return nil
}

// CheckEvacuationGates checks if evacuation criteria are met for host deletion.
// The replacement gate runs first; the empty gate follows. It returns the VM
// inventory it listed so callers can report the same snapshot without a second
// MAAS list.
func (s *HostMaintenanceService) CheckEvacuationGates(ctx context.Context, maasMachine *infrav1beta1.MaasMachine, log logr.Logger) (bool, []maint.Machine, string, error) {
	if maasMachine.Spec.SystemID == nil {
		return false, nil, "", fmt.Errorf("maasMachine has no systemID")
	}
	hostSystemID := *maasMachine.Spec.SystemID

	vms, err := s.inventoryService.ListHostVMs(hostSystemID)
	if err != nil {
		return false, nil, "", fmt.Errorf("failed to list host VMs: %w", err)
	}
	host, err := s.inventoryService.GetHost(hostSystemID)
	if err != nil {
		return false, nil, "", fmt.Errorf("failed to get host details: %w", err)
	}
	outOfServiceHost := containsTag(host.Tags, maint.TagHostOutOfService)

	// Gate 1: replacement acknowledgement. An out-of-service host skips this gate; its
	// VM records are handled by the orphan exemption below.
	if !outOfServiceHost {
		ready, err := s.checkWLCReadyTags(ctx, hostSystemID, vms, host, log)
		if err != nil {
			return false, vms, "replacement", fmt.Errorf("failed to check WLC ready tags: %w", err)
		}
		if !ready {
			log.V(1).Info("WLC replacements not ready, evacuation blocked", "host", hostSystemID)
			return false, vms, "replacement", nil
		}
	}

	// Gate 2: no VM records left. On an out-of-service host, records tagged
	// maas-lxd-orphaned do not block; an untagged record still does. On a live
	// host the tag is not an exemption. "Out of service" here is the test the
	// release path used to orphan those records (parentOutOfService): the verdict
	// tag, or the host's power controller reporting it off. Without the second
	// half, a VM orphaned on a powered-off host with no verdict (dryRun) lost its
	// owner and still blocked this gate until the evacuation timeout (PCP-8352).
	orphansExempt := outOfServiceHost
	if !orphansExempt && hasOrphanedRecord(vms) {
		orphansExempt = s.hostConfirmedOff(ctx, hostSystemID, log)
	}
	remaining := emptyGateRemaining(vms, orphansExempt)
	if len(remaining) > 0 {
		log.V(1).Info("Host not empty, evacuation blocked",
			"host", hostSystemID, "vmCount", len(remaining), "outOfServiceHost", outOfServiceHost, "orphansExempt", orphansExempt)
		return false, remaining, "empty", nil
	}

	log.V(1).Info("All evacuation gates met", "host", hostSystemID, "outOfServiceHost", outOfServiceHost)
	return true, vms, "", nil
}

// vmEventsTimeout bounds the MAAS event-log read for one VM at snapshot time.
const vmEventsTimeout = 30 * time.Second

// cpReleaseUnderway reports whether MAAS shows that a CP VM's release has already
// started. A releasing status is enough. A VM MAAS still shows as Deployed is
// checked against its event log: MAAS keeps the status Deployed when it refuses
// a release (a pod VM whose LXD host is unreachable) but logs a "Releasing"
// event. When the log cannot be read the VM is recorded, which keeps today's
// behaviour.
func (s *HostMaintenanceService) cpReleaseUnderway(ctx context.Context, vm maint.Machine, log logr.Logger) (bool, string) {
	if underway, reason := maint.ReleaseUnderwayFromStatus(vm.Status); underway {
		return true, reason
	}
	if !maint.NeedsReleaseEvents(vm.Status) || s.vmEvents == nil {
		return false, ""
	}
	events, err := s.vmEvents(ctx, vm.SystemID)
	if err != nil {
		log.Info("Could not read a CP VM's MAAS events; recording it in the evacuation snapshot",
			"vm", vm.SystemID, "error", err.Error())
		return false, ""
	}
	return maint.ReleaseUnderwayFromEvents(events)
}

// queryHostPowerWithin runs a live power query bounded by
// maint.HostPowerQueryTimeout, the bound the release path uses for the same
// question, so the gate does not time out on an answer the release path accepted.
func queryHostPowerWithin(ctx context.Context, query func(context.Context) (string, error)) (string, error) {
	qctx, cancel := context.WithTimeout(ctx, maint.HostPowerQueryTimeout)
	defer cancel()
	return query(qctx)
}

// hasOrphanedRecord reports whether any VM record carries the orphan tag, so the
// host's power is queried only when the answer can change the empty gate.
func hasOrphanedRecord(vms []maint.Machine) bool {
	for _, vm := range vms {
		if containsTag(vm.Tags, maint.TagVMOrphaned) {
			return true
		}
	}
	return false
}

// hostConfirmedOff reports whether the host's power controller reports it off
// on a live query. An error or any other state is not off: the host may still
// be running its VMs.
func (s *HostMaintenanceService) hostConfirmedOff(ctx context.Context, hostSystemID string, log logr.Logger) bool {
	if s.hostPower == nil {
		return false
	}
	power, err := s.hostPower(ctx, hostSystemID)
	if err != nil {
		log.V(1).Info("Host power could not be read; orphaned VM records still block evacuation",
			"host", hostSystemID, "error", err.Error())
		return false
	}
	if power != "off" {
		log.V(1).Info("Host is not powered off and has no out-of-service verdict; orphaned VM records still block evacuation",
			"host", hostSystemID, "power", power)
		return false
	}
	log.Info("Host has no out-of-service verdict but is powered off; orphaned VM records do not block evacuation",
		"host", hostSystemID)
	return true
}

// emptyGateRemaining applies the D26 orphan exemption: only on an out-of-service host
// (verdict tag or confirmed powered off) do records tagged maas-lxd-orphaned stop
// blocking evacuation.
func emptyGateRemaining(vms []maint.Machine, orphansExempt bool) []maint.Machine {
	remaining := make([]maint.Machine, 0, len(vms))
	for _, vm := range vms {
		if orphansExempt && containsTag(vm.Tags, maint.TagVMOrphaned) {
			continue
		}
		remaining = append(remaining, vm)
	}
	return remaining
}

func containsTag(tags []string, want string) bool {
	for _, tag := range tags {
		if tag == want {
			return true
		}
	}
	return false
}

// ListHostVMs exposes the host inventory for the out-of-service host verdict.
func (s *HostMaintenanceService) ListHostVMs(hostSystemID string) ([]maint.Machine, error) {
	return s.inventoryService.ListHostVMs(hostSystemID)
}

// HostDetails returns the host's MAAS details, including its power driver.
func (s *HostMaintenanceService) HostDetails(systemID string) (maint.Machine, error) {
	return s.inventoryService.GetHost(systemID)
}

// GuardOptions is the peer set a guard compares a host against.
type GuardOptions struct {
	Scope    string // "any", "zone" or "pool"
	MinPeers int    // peers that must answer; 0 means the guard is not required
	MaxPeers int    // stop after inspecting this many peers
	Zone     string // the current host's zone, for scope=zone
	Pool     string // the current host's pool, for scope=pool
}

// RackGuardOK reports whether enough VMs on other HCP hosts report a definite
// on/off power state in the same check. If too few do, the rack or power monitor is
// failing, not this host, and the LXD signal is not trusted.
// PeerLXDProbe asks a peer's LXD, through one of its VMs, whether it answers.
// It reports true when the VM's power state came back on or off.
type PeerLXDProbe func(ctx context.Context, vmSystemID string) (bool, error)

func (s *HostMaintenanceService) RackGuardOK(ctx context.Context, currentHost string, opts GuardOptions, probe PeerLXDProbe) (bool, error) {
	if opts.MinPeers <= 0 {
		return true, nil
	}
	list := &infrav1beta1.MaasMachineList{}
	if err := s.client.List(ctx, list, client.InNamespace(s.namespace)); err != nil {
		return false, err
	}
	peers := guardPeers(list.Items, currentHost, opts)
	var firstErr error
	answered := 0
	for _, mm := range peers {
		vms, err := s.inventoryService.ListHostVMs(*mm.Spec.SystemID)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		// One live answer per peer is enough; a peer without VMs cannot answer.
		for _, vm := range vms {
			if vm.SystemID == "" {
				continue
			}
			ok, perr := probe(ctx, vm.SystemID)
			if perr != nil {
				if firstErr == nil {
					firstErr = perr
				}
				break
			}
			if ok {
				answered++
			}
			break
		}
		if answered >= opts.MinPeers {
			return true, nil
		}
	}
	// A read failure is unknown, not proof that the rack guard failed.
	if firstErr != nil && answered == 0 {
		return false, firstErr
	}
	return false, nil
}

// guardPeers filters other host MaasMachines by scope and caps the sample.
func guardPeers(items []infrav1beta1.MaasMachine, currentHost string, opts GuardOptions) []*infrav1beta1.MaasMachine {
	out := make([]*infrav1beta1.MaasMachine, 0, len(items))
	for i := range items {
		mm := &items[i]
		if mm.Spec.SystemID == nil || *mm.Spec.SystemID == "" || *mm.Spec.SystemID == currentHost {
			continue
		}
		if mm.Spec.Parent != nil && *mm.Spec.Parent != "" {
			continue
		}
		switch opts.Scope {
		case "zone":
			if mm.Spec.FailureDomain == nil || *mm.Spec.FailureDomain != opts.Zone {
				continue
			}
		case "pool":
			if mm.Spec.ResourcePool == nil || *mm.Spec.ResourcePool != opts.Pool {
				continue
			}
		}
		out = append(out, mm)
	}
	// Deterministic sample: the first MaxPeers by name.
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	if opts.MaxPeers > 0 && len(out) > opts.MaxPeers {
		out = out[:opts.MaxPeers]
	}
	return out
}

// lxdUnreachableSignal reports whether the host's VM records show an unreachable LXD:
// at least one VM at power_state=error and none at on/off. unknown counts as
// neither.
func lxdUnreachableSignal(vms []maint.Machine) bool {
	hasError := false
	hasOnOff := false
	for _, vm := range vms {
		switch vm.PowerState {
		case "error":
			hasError = true
		case "on", "off":
			hasOnOff = true
		}
	}
	return hasError && !hasOnOff
}

// ClearMaintenanceTags removes the maintenance and session op tags from the
// host. maas-lxd-host-noschedule is intentionally kept: the MaasMachine
// controller removes it after the host release succeeds.
func (s *HostMaintenanceService) ClearMaintenanceTags(ctx context.Context, maasMachine *infrav1beta1.MaasMachine, opID string, log logr.Logger) error {
	if maasMachine.Spec.SystemID == nil {
		return fmt.Errorf("maasMachine has no systemID")
	}
	return s.clearMaintenanceTags(ctx, *maasMachine.Spec.SystemID, opID, log)
}

// DeleteSessionTagDefinitions removes the op and ready-op tag definitions.
// maas-client-go v0.1.9-beta1 has no Tags.Delete yet, so this is a no-op until
// the client bump; the assignment cleanup above still removes them from hosts
// and VMs. A 404 from the client counts as done.
func (s *HostMaintenanceService) DeleteSessionTagDefinitions(opID string, log logr.Logger) {
	if opID == "" {
		return
	}
	deleter, ok := s.tagService.(interface{ DeleteTagDefinition(string) error })
	if !ok {
		log.Info("tag definition deletion is not supported by this maas-client-go version; skipping", "opID", opID)
		return
	}
	for _, tag := range []string{maint.BuildOpTag(opID), maint.BuildVMReadyOpTag(opID)} {
		err := deleter.DeleteTagDefinition(tag)
		switch {
		case err == nil, maint.IsTagNotFound(err):
		case errors.Is(err, maint.ErrTagDefinitionDeleteUnsupported):
			log.Info("tag definition deletion is not supported by this maas-client-go version; skipping", "tag", tag)
		default:
			log.Error(err, "failed to delete session tag definition", "tag", tag, "opID", opID)
		}
	}
}

// isHostMachine checks if the MaasMachine is a host (not a VM)
func (s *HostMaintenanceService) isHostMachine(maasMachine *infrav1beta1.MaasMachine) bool {
	// Check if this is a host machine (not a VM)
	// VMs typically have a parent reference, hosts don't
	return maasMachine.Spec.Parent == nil || *maasMachine.Spec.Parent == ""
}

// isHostEmpty checks if the host has no VMs
func (s *HostMaintenanceService) isHostEmpty(ctx context.Context, hostSystemID string, log logr.Logger) (bool, error) {
	vms, err := s.inventoryService.ListHostVMs(hostSystemID)
	if err != nil {
		return false, fmt.Errorf("failed to list host VMs: %w", err)
	}

	// Simple check: if VMs list is empty, host is empty
	if len(vms) == 0 {
		log.Info("Host is empty (no VMs)", "host", hostSystemID)
		return true, nil
	}

	log.Info("Host has VMs", "host", hostSystemID, "vmCount", len(vms))
	return false, nil
}

// CaptureSnapshot records the replacement obligations once per session, before
// maintenance tags are published. It is CAS against the loaded ConfigMap.
func (s *HostMaintenanceService) CaptureSnapshot(
	ctx context.Context,
	maasMachine *infrav1beta1.MaasMachine,
	log logr.Logger,
) error {
	if maasMachine.Spec.SystemID == nil {
		return fmt.Errorf("maasMachine has no systemID")
	}
	return s.CaptureSnapshotForHost(ctx, *maasMachine.Spec.SystemID, log)
}

// CaptureSnapshotForHost captures the snapshot for an explicit host, validating
// that the active session belongs to it.
func (s *HostMaintenanceService) CaptureSnapshotForHost(
	ctx context.Context,
	hostSystemID string,
	log logr.Logger,
) error {
	session, cm, err := maint.LoadSession(ctx, s.client, s.namespace)
	if err != nil {
		return fmt.Errorf("load session for snapshot: %w", err)
	}
	if cm == nil || session.Status != maint.StatusActive {
		return fmt.Errorf("no active session to snapshot")
	}
	if session.CurrentHost != hostSystemID || session.OpID == "" {
		return fmt.Errorf("session %s is owned by host %s, not %s", session.OpID, session.CurrentHost, hostSystemID)
	}
	if session.SnapshotInitialized {
		return nil
	}
	vms, err := s.inventoryService.ListHostVMs(hostSystemID)
	if err != nil {
		return fmt.Errorf("list host VMs for snapshot: %w", err)
	}
	affected := map[string]bool{}
	pending := make([]string, 0)
	for _, vm := range vms {
		if classifyMaintenanceVM(vm) != vmClassControlPlane {
			continue
		}
		// A CP VM whose release has already started is being removed by its WLC
		// outside this session: the WLC's MachineHealthCheck deleted it and KCP is
		// replacing it. The WLC evacuation controller skips a deleting CP Machine,
		// so it would never tag a replacement for this session, and the gate could
		// only time out (PCP-8361). Leaving the host does not take a live CP away,
		// and the empty gate still waits for the record to go.
		if underway, reason := s.cpReleaseUnderway(ctx, vm, log); underway {
			log.Info("Leaving a CP VM out of the evacuation snapshot: its release is already under way",
				"host", hostSystemID, "opID", session.OpID, "vm", vm.SystemID, "reason", reason)
			continue
		}
		clusterTag := ""
		for _, tag := range vm.Tags {
			if maint.IsVMClusterTag(tag) {
				clusterTag = tag
				break
			}
		}
		if clusterTag == "" {
			continue
		}
		affected[clusterTag] = true
		pending = append(pending, vm.SystemID)
	}
	session.AffectedWLCClusters = make([]string, 0, len(affected))
	for cluster := range affected {
		session.AffectedWLCClusters = append(session.AffectedWLCClusters, cluster)
	}
	session.PendingReadyVMReplacements = pending
	session.SnapshotInitialized = true
	if err := maint.SaveSessionAt(ctx, s.client, cm, session); err != nil {
		return fmt.Errorf("persist evacuation snapshot: %w", err)
	}
	log.Info("Captured evacuation snapshot",
		"host", hostSystemID, "opID", session.OpID,
		"affectedClusters", session.AffectedWLCClusters, "pendingVMs", pending)
	return nil
}

// checkWLCReadyTags checks if WLC evacuation is ready by looking for replacement VMs
// Logic: Replacement VMs will be created on different hosts in the same resource pool and zone.
// We need to check all VMs in the inventory with the same resource pool and zone, filtering for
// CP VMs with cluster tags and ready-op tags.
func (s *HostMaintenanceService) checkWLCReadyTags(
	ctx context.Context,
	hostSystemID string,
	vmsOnCurrentHost []maint.Machine,
	hostDetails maint.Machine,
	log logr.Logger,
) (bool, error) {
	// Load session to get the persisted snapshot. A read or parse failure must
	// block, never look like an empty replacement requirement.
	session, cm, err := maint.LoadSession(ctx, s.client, s.namespace)
	if err != nil {
		return false, fmt.Errorf("load session for replacement gate: %w", err)
	}
	if !session.SnapshotInitialized || session.OpID == "" || session.CurrentHost == "" {
		return false, fmt.Errorf("replacement snapshot is not initialized for session %s", session.OpID)
	}

	log.Info("Loaded session state",
		"opID", session.OpID,
		"status", session.Status,
		"currentHost", session.CurrentHost,
		"activeSessions", session.ActiveSessions,
		"affectedWLCClusters", session.AffectedWLCClusters,
		"pendingReadyVMReplacements", session.PendingReadyVMReplacements,
		"configMapExists", cm != nil,
		"namespace", s.namespace)

	log.Info("Checking for replacement VMs in the same resource pool",
		"host", hostSystemID,
		"resourcePool", hostDetails.ResourcePool,
		"sessionOpID", session.OpID,
		"sessionActiveSince", session.StartedAt)

	requiredClusters := session.AffectedWLCClusters
	if len(requiredClusters) == 0 {
		log.Info("No CP VMs need replacement, replacement gate passes", "host", hostSystemID)
		return true, nil
	}

	allVMs, err := s.inventoryService.ListAllVMs()
	if err != nil {
		return false, fmt.Errorf("failed to list all VMs: %w", err)
	}

	pending := map[string]bool{}
	for _, id := range session.PendingReadyVMReplacements {
		pending[id] = true
	}
	readyTag := maint.BuildVMReadyOpTag(session.OpID)

	for _, clusterTag := range requiredClusters {
		found := false
		for _, candidate := range allVMs {
			// Pool, not zone: KCP places the replacement in the failure domain
			// with the fewest control planes, which on a multi-zone WLC is often
			// another zone than the evacuated host's (PCP-8332). The exact-opID
			// ready tag and the snapshot already tie the match to this
			// evacuation's replacement.
			if candidate.ResourcePool != hostDetails.ResourcePool {
				continue
			}
			if pending[candidate.SystemID] {
				continue
			}
			hasCPTag := containsTag(candidate.Tags, maint.TagVMControlPlane)
			hasClusterTag := containsTag(candidate.Tags, clusterTag)
			hasReadyOpTag := containsTag(candidate.Tags, readyTag)
			if hasCPTag && hasClusterTag && hasReadyOpTag {
				found = true
				log.Info("Found replacement VM",
					"replacementVM", candidate.SystemID, "clusterTag", clusterTag, "sessionOpID", session.OpID)
				break
			}
		}
		if !found {
			log.Info("No replacement VM with the current ready-op tag; replacement gate blocks",
				"clusterTag", clusterTag, "opID", session.OpID,
				"resourcePool", hostDetails.ResourcePool)
			return false, nil
		}
	}

	log.Info("All WLC replacement VMs carry the current ready-op tag", "host", hostSystemID, "opID", session.OpID)
	return true, nil
}

// clearMaintenanceTags clears maintenance-related tags from the host
func (s *HostMaintenanceService) clearMaintenanceTags(ctx context.Context, hostSystemID, opID string, log logr.Logger) error {
	// Clear only the proven current operation. Other op tags may belong to a
	// parallel out-of-service host operation and must not be erased here.
	for _, tag := range []string{maint.TagHostMaintenance, maint.BuildOpTag(opID)} {
		if err := s.tagService.RemoveTagFromHost(hostSystemID, tag); err != nil {
			log.Error(err, "failed to remove maintenance tag", "tag", tag, "host", hostSystemID)
			return err
		}
		log.Info("Cleared maintenance tag", "tag", tag, "host", hostSystemID)
	}
	return nil
}

// Helper functions
func containsString(slice []string, s string) bool {
	for _, item := range slice {
		if item == s {
			return true
		}
	}
	return false
}

func removeString(slice []string, s string) []string {
	var result []string
	for _, item := range slice {
		if item != s {
			result = append(result, item)
		}
	}
	return result
}
