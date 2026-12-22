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
	"strings"
)

// A static-IP VM deleted directly in MAAS (PCP-8326).
//
// When a VM composed with a static IP is deleted in MAAS - rather than released
// by CAPMAAS - MAAS removes the machine but keeps the address as a user
// reservation owned by the MAAS user CAPMAAS authenticates as, with nothing
// attached to it. The 404 handling (clearStaleSystemID) then clears the stored
// IDs, and the next compose is refused by validateStaticIPAvailable because the
// address is still allocated. The replacement Machine gets the same address
// from the static IP pool, so the control plane stays a replica short until an
// operator releases the address by hand.
//
// The 404 handling records the address in StaticIPReleasePendingAnnotation; the
// compose path then releases it before the availability check, but only when
// MAAS shows it as this user's reservation with nothing attached. Anything else
// - another owner, another allocation type, an attached interface, or a MAAS
// read that fails - leaves the address alone and the availability check reports
// it as before. The general check is not loosened: an unattached reservation is
// also exactly what an operator's deliberate reservation looks like, and only
// here does CAPMAAS know its own VM held the address and is gone.
const (
	// StaticIPReleasePendingAnnotation holds the static IP of a VM that was
	// deleted in MAAS before its node joined; it is released before the next
	// compose.
	StaticIPReleasePendingAnnotation = "maas.lxd.io/static-ip-release-pending"

	// maasAllocTypeUserReserved is MAAS's IPADDRESS_TYPE.USER_RESERVED.
	maasAllocTypeUserReserved = 4
)

// markStaticIPReleasePending records this MaasMachine's static IP for release
// after its VM was found deleted in MAAS. The scope patch persists it.
func (s *Service) markStaticIPReleasePending() {
	mm := s.scope.MaasMachine
	if mm == nil || mm.Spec.StaticIP == nil || mm.Spec.StaticIP.IP == "" {
		return
	}
	if mm.Annotations == nil {
		mm.Annotations = map[string]string{}
	}
	mm.Annotations[StaticIPReleasePendingAnnotation] = mm.Spec.StaticIP.IP
}

// releaseStaticIPLeftByDeletedVM releases the static IP recorded by the 404
// handling when MAAS still holds it only as this user's leftover reservation.
// It returns an error only when the release itself failed. A failed MAAS read
// keeps the record for the next reconcile; a definite answer clears it and lets
// the availability check decide.
func (s *Service) releaseStaticIPLeftByDeletedVM(ctx context.Context) error {
	mm := s.scope.MaasMachine
	if mm == nil || mm.Annotations[StaticIPReleasePendingAnnotation] == "" {
		return nil
	}
	ip := mm.Annotations[StaticIPReleasePendingAnnotation]
	done := func(reason string) error {
		s.scope.Info("Static IP of the VM deleted in MAAS: not releasing it", "ip", ip, "reason", reason)
		delete(mm.Annotations, StaticIPReleasePendingAnnotation)
		return nil
	}
	if mm.Spec.StaticIP == nil || mm.Spec.StaticIP.IP != ip {
		return done("the MaasMachine no longer uses this address")
	}
	parsed := net.ParseIP(ip)
	if parsed == nil {
		return done("not a valid IP address")
	}

	// A failed MAAS read keeps the record so the next reconcile retries; only a
	// definite answer (released, free, or not ours) clears it. The availability
	// check that follows refuses the compose meanwhile, with its own message.
	retry := func(what string, err error) error {
		s.scope.Info("Cannot "+what+"; will retry the static IP release", "ip", ip, "error", err.Error())
		return nil
	}
	subnetID, err := s.findSubnetIDForIP(ctx, parsed)
	if err != nil {
		return retry("find the static IP's subnet", err)
	}
	allocs, err := s.maasClient.Subnets().GetIPAddresses(ctx, subnetID)
	if err != nil {
		return retry("read the subnet's allocations", err)
	}
	var owner string
	allocType := -1
	for _, a := range allocs {
		if p := net.ParseIP(a.IP); p != nil && p.Equal(parsed) {
			owner, allocType = a.User, a.AllocType
			break
		}
	}
	if allocType == -1 {
		return done("already free")
	}
	if allocType != maasAllocTypeUserReserved {
		return done(fmt.Sprintf("allocation type %d is not a user reservation", allocType))
	}

	me, err := s.maasClient.Users().WhoAmI(ctx)
	if err != nil {
		return retry("read the MAAS user", err)
	}
	if owner == "" || (!strings.EqualFold(owner, me.UserName()) && !strings.EqualFold(owner, me.Email())) {
		return done(fmt.Sprintf("owned by %q, not by the MAAS user CAPMAAS uses", owner))
	}

	addr, err := s.maasClient.IPAddresses().Get(ctx, ip)
	if err != nil {
		return retry("read the static IP's interfaces", err)
	}
	if n := len(addr.InterfaceSet()); n > 0 {
		return done(fmt.Sprintf("%d interface(s) attached", n))
	}

	if err := s.maasClient.IPAddresses().Release(ctx, ip); err != nil {
		return fmt.Errorf("release static IP %s left reserved by the VM deleted in MAAS: %w", ip, err)
	}
	s.scope.Info("Released the static IP left reserved by the VM deleted in MAAS", "ip", ip, "subnetID", subnetID)
	delete(mm.Annotations, StaticIPReleasePendingAnnotation)
	return nil
}
