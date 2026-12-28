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
package maintenance

import "time"

// HMCConfig configures Host Maintenance Controller timeouts and policy.
type HMCConfig struct {
	PerWLCMoveTimeout           time.Duration
	PerHostWaveTimeout          time.Duration
	EvacuationTimeout           time.Duration
	EvacuationCheckInterval     time.Duration
	UnhealthyNoScheduleAfter    time.Duration
	OutOfServiceHostGracePeriod time.Duration
}

// VECConfig configures VM Evacuation Controller timeouts and checks.
type VECConfig struct {
	MoveTimeout  time.Duration
	RetryBackoff time.Duration
	CheckAPIPath string
}

// DefaultHMCConfig returns conservative defaults for HMC operation.
func DefaultHMCConfig() HMCConfig {
	return HMCConfig{
		PerWLCMoveTimeout:           20 * time.Minute,
		PerHostWaveTimeout:          60 * time.Minute,
		EvacuationTimeout:           120 * time.Minute,
		EvacuationCheckInterval:     30 * time.Second,
		UnhealthyNoScheduleAfter:    5 * time.Minute,
		OutOfServiceHostGracePeriod: 10 * time.Minute,
	}
}

// DefaultVECConfig returns conservative defaults for VEC operation.
func DefaultVECConfig() VECConfig {
	return VECConfig{
		MoveTimeout:  20 * time.Minute,
		RetryBackoff: 30 * time.Second,
		CheckAPIPath: "/readyz",
	}
}

// HostPowerQueryTimeout bounds a live query of a host's power controller
// (op-query_power_state). The release path, deciding whether to orphan a VM, and
// the evacuation gate, deciding whether orphaned records still block, both use
// it, so one host never gets an answer in one path and a timeout in the other
// (PCP-8352). MAAS gives up on an unanswering BMC after about a minute (a 504 at
// 61s in the lab), so this covers every answer MAAS can return.
const HostPowerQueryTimeout = 90 * time.Second

// ReleaseConfig configures VM release retries, call timeouts and orphan handling.
type ReleaseConfig struct {
	APITimeout                     time.Duration
	RetryBudget                    time.Duration
	InitialBackoff                 time.Duration
	MaxBackoff                     time.Duration
	Jitter                         float64
	OrphanOnOutOfServiceHost       bool
	OutOfServiceParentReleaseGrace time.Duration
}

// DefaultReleaseConfig returns the release policy defaults.
//
// OutOfServiceParentReleaseGrace: a VM is orphaned only after its MaasMachine was deleted,
// every release since then failed with a 5xx or timeout, and the parent host
// carries the out-of-service verdict tag or its power controller reports it off. Ten minutes outlasts a transient LXD or
// MAAS restart without holding the replacements back for half an hour.
func DefaultReleaseConfig() ReleaseConfig {
	return ReleaseConfig{
		APITimeout:                     2 * time.Minute,
		RetryBudget:                    30 * time.Minute,
		InitialBackoff:                 time.Minute,
		MaxBackoff:                     10 * time.Minute,
		Jitter:                         0.2,
		OrphanOnOutOfServiceHost:       true,
		OutOfServiceParentReleaseGrace: 10 * time.Minute,
	}
}
