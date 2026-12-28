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
	"fmt"
	"net"
	"time"
)

// ReleaseOrphanStaticIP force-releases the static IP of a VM record that is
// being left in MAAS on an out-of-service parent (PCP-8345). It reports
// whether the address was released and, when it was not, why.
//
// The orphan keeps its NIC, and MAAS keeps the address assigned to it (alloc
// type 1, attached), so the replacement Machine, which the static IP pool gives
// the same address, was refused on every compose until an operator freed it.
// MAAS refuses a plain release of an assigned address; force (MAAS admin) frees
// it from MAAS's records only and never contacts the VM or its host, which a
// lab run confirmed with the parent powered off and with its BMC unreachable.
//
// The VM still has the address configured in its OS, and LXD restarts its VMs
// when it comes back, so the address is released only while the parent's power
// controller reports the host off right now. A host that is on, or whose power
// cannot be read, may still be running the VM; its address is left alone and
// the compose error tells the operator what to do. The address must also still
// be on the orphan VM: force-release can free any address, so one that is not
// this VM's is never touched.
//
// An empty reason means released. A failed read before the release leaves the
// address (false, reason, nil); a release MAAS did not carry out is an error.
func (s *Service) ReleaseOrphanStaticIP(ctx context.Context, vmSystemID, parentSystemID, ip string, timeout time.Duration) (bool, string, error) {
	if ip == "" {
		return false, "no static IP", nil
	}
	want := net.ParseIP(ip)
	if want == nil {
		return false, fmt.Sprintf("static IP %q is not a valid address", ip), nil
	}
	if vmSystemID == "" || parentSystemID == "" {
		return false, "VM or parent system ID unknown", nil
	}
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	power, err := s.maasClient.Machines().Machine(parentSystemID).QueryPowerState(cctx)
	if err != nil {
		return false, fmt.Sprintf("parent %s power could not be read (%v); the VM may still be running", parentSystemID, err), nil
	}
	if power != "off" {
		return false, fmt.Sprintf("parent %s power is %q, not off; the VM may still be running", parentSystemID, power), nil
	}

	held, err := s.vmHoldsIP(cctx, vmSystemID, want)
	if err != nil {
		return false, fmt.Sprintf("VM %s could not be read (%v)", vmSystemID, err), nil
	}
	if !held {
		return false, fmt.Sprintf("static IP %s is not on VM %s", ip, vmSystemID), nil
	}

	if err := s.maasClient.IPAddresses().ForceRelease(cctx, ip); err != nil {
		return false, "", fmt.Errorf("could not force-release static IP %s of orphaned VM %s: %w", ip, vmSystemID, err)
	}
	// maas-client-go returns no error for a refused release (it does not check
	// the HTTP status of a POST), so confirm the address left the VM.
	held, err = s.vmHoldsIP(cctx, vmSystemID, want)
	if err != nil {
		return false, "", fmt.Errorf("could not confirm the release of static IP %s of orphaned VM %s: %w", ip, vmSystemID, err)
	}
	if held {
		return false, "", fmt.Errorf("MAAS did not release static IP %s of orphaned VM %s (a force release needs a MAAS admin key)", ip, vmSystemID)
	}
	return true, "", nil
}

// vmHoldsIP reports whether MAAS lists ip among the machine's addresses.
func (s *Service) vmHoldsIP(ctx context.Context, systemID string, ip net.IP) (bool, error) {
	vm, err := s.maasClient.Machines().Machine(systemID).Get(ctx)
	if err != nil {
		return false, err
	}
	for _, addr := range vm.IPAddresses() {
		if addr.Equal(ip) {
			return true, nil
		}
	}
	return false, nil
}
