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
	"strings"

	"github.com/spectrocloud/maas-client-go/maasclient"
)

// maasAllocTypeUserReserved is MAAS's IPADDRESS_TYPE.USER_RESERVED.
const maasAllocTypeUserReserved = 4

// releaseOwnUnattachedReservation releases ip when MAAS holds it only as a
// leftover: a user reservation owned by the MAAS user CAPMAAS authenticates as,
// with no interface attached (PCP-8326).
//
// That is what MAAS leaves when a VM composed with the address is deleted in
// MAAS rather than released by CAPMAAS. Without this, the availability check
// refused the address on every compose, and the replacement Machine got the
// same address from the static IP pool, so the control plane stayed a replica
// short until an operator released it by hand.
//
// The address is the one assigned to this MaasMachine, so a reservation of it
// by CAPMAAS's own user with nothing attached has no other holder. Another
// owner, another allocation type or an attached interface is a real conflict
// and is left alone (false, nil). A failed MAAS read or release returns an
// error, so the compose is refused and retried. Force-release is never used.
func (s *Service) releaseOwnUnattachedReservation(ctx context.Context, ip string, alloc maasclient.SubnetIPAddress) (bool, error) {
	if alloc.AllocType != maasAllocTypeUserReserved || alloc.User == "" {
		return false, nil
	}
	me, err := s.maasClient.Users().WhoAmI(ctx)
	if err != nil {
		return false, fmt.Errorf("could not read the MAAS user while checking static IP %s: %w", ip, err)
	}
	// The owner keeps an operator's reservation (a VIP, a device outside MAAS)
	// from being released when CAPMAAS runs with an admin key.
	if !strings.EqualFold(alloc.User, me.UserName()) {
		return false, nil
	}
	addr, err := s.maasClient.IPAddresses().Get(ctx, ip)
	if err != nil {
		return false, fmt.Errorf("could not read the interfaces of static IP %s: %w", ip, err)
	}
	if n := len(addr.InterfaceSet()); n > 0 {
		s.scope.Info("Static IP is reserved by the CAPMAAS user but attached; not releasing it", "ip", ip, "interfaces", n)
		return false, nil
	}
	if err := s.maasClient.IPAddresses().Release(ctx, ip); err != nil {
		return false, fmt.Errorf("could not release static IP %s left reserved in MAAS: %w", ip, err)
	}
	s.scope.Info("Released static IP left reserved in MAAS by a deleted VM", "ip", ip)
	return true, nil
}
