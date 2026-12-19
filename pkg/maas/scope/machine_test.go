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

package scope

import "testing"

// After the controller removes the last finalizer itself the object is deleted,
// so Close must not patch it again (that patch only fails with NotFound and was
// logged as a reconciler error on every out-of-service host retirement).
func TestMachineScopeSkipPatchOnClose(t *testing.T) {
	// No patch helper: PatchObject would panic if Close reached it.
	m := &MachineScope{}
	m.SkipPatchOnClose()
	if err := m.Close(); err != nil {
		t.Fatalf("Close after SkipPatchOnClose = %v, want nil", err)
	}
}
