/*
Copyright 2020 The Kubernetes Authors.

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

package v1beta1

import clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"

// Conditions and condition Reasons for the MAAS Machine object

const (
	// MachineDeployedCondition documents the status of the deployment of a machine

	MachineDeployedCondition clusterv1.ConditionType = "MachineDeployed"

	// WaitingForClusterInfrastructureReason (Severity=Info) documents a MachineMachine waiting for the cluster
	// infrastructure to be ready before starting to deploy the machine that provides the MachineMachine
	// infrastructure.
	WaitingForClusterInfrastructureReason = "WaitingForClusterInfrastructure"

	// WaitingForBootstrapDataReason (Severity=Info) documents a MachineMachine waiting for the bootstrap
	// script to be ready before starting to create the container that provides the MachineMachine infrastructure.
	WaitingForBootstrapDataReason = "WaitingForBootstrapData"

	// WaitingForStaticIPReason (Severity=Info) documents a MachineMachine waiting for the static IP
	// to be populated by an external controller before proceeding with machine deployment.
	WaitingForStaticIPReason = "WaitingForStaticIP"

	// MachineDeployingReason
	MachineDeployingReason = "MachineDeploying"

	// MachineTerminatedReason
	MachineTerminatedReason = "MachineTerminatedReason"

	// MachineDeployingReason
	MachinePoweredOffReason = "MachinePoweredOff"

	// MachineNotFoundReason used when the machine couldn't be retrieved.
	MachineNotFoundReason = "MachineNotFound"

	// MachineDeployFailedReason (Severity=Warning) documents a MachineMachine controller detecting
	// an error while deploying the MaaS machine that provides the MachineMachine infrastructure; those kind of
	// errors are usually transient and failed provisioning are automatically re-tried by the controller.
	MachineDeployFailedReason = "MachineDeployFailed"

	// ComposeFailedReason (Severity=Warning) documents that composing the LXD VM on the
	// selected vm-host failed. The message names the vm-host; failure-aware placement
	// avoids it on the next attempts (PCP-8306).
	ComposeFailedReason = "ComposeFailed"

	// DeployFailedRetryingReason (Severity=Warning) documents that the deployment failed on the
	// allocated bare-metal machine; it was released, or marked Broken after a second failure,
	// and another machine is being allocated (PCP-8306).
	DeployFailedRetryingReason = "DeployFailedRetrying"

	// MachineDeployStartedReason (Severity=Info) documents a MachineMachine controller started deploying
	MachineDeployStartedReason = "MachineDeployStartedReason"
)

const (
	// Only applicable to control plane machines. DNSAttachedCondition will report true when a control plane is successfully registered with an DNS
	// When set to false, severity can be an Error if the subnet is not found or unavailable in the instance's AZ
	DNSAttachedCondition clusterv1.ConditionType = "DNSAttached"

	DNSDetachPending = "DNSDetachPending"
	DNSAttachPending = "DNSAttachPending"
)

// Cluster Conditions

const (
	// DNSReadyCondition documents the availability of the container that implements the cluster DNS.
	DNSReadyCondition clusterv1.ConditionType = "LoadBalancerReady"

	// LoadBalancerProvisioningFailedReason (Severity=Warning) documents a MAASCluster controller detecting
	// dns reconcile failure will be retried
	DNSFailedReason = "LoadBalancerFailed"

	WaitForDNSNameReason = "WaitForDNSName"
)

const (
	// APIServerAvailableCondition documents whether API server is reachable
	APIServerAvailableCondition clusterv1.ConditionType = "APIServerAvailable"

	// APIServerNotReadyReason api server isn't responding
	APIServerNotReadyReason = "APIServerNotReady"
)

const (
	// LXDReadyCondition documents whether LXD hosts are properly configured
	LXDReadyCondition clusterv1.ConditionType = "LXDReady"

	// LXDFailedReason documents LXD host setup failure
	LXDFailedReason = "LXDFailed"

	// LXDSetupPendingReason documents LXD host setup in progress
	LXDSetupPendingReason = "LXDSetupPending"

	// LXDRefreshBlockedReason documents a refresh that cannot resolve or reach its target LXD version
	LXDRefreshBlockedReason = "LXDRefreshBlocked"

	// LXDBelowSecurityMinimumReason documents LXD hosts below, or not known to be at,
	// the minimum version with the CVE-2026-28384 fix while autoRefresh is off
	LXDBelowSecurityMinimumReason = "LXDBelowSecurityMinimum"

	// LXDInvalidTargetVersionReason documents a targetVersion that CAPMAAS will not install
	LXDInvalidTargetVersionReason = "LXDInvalidTargetVersion"
)

// Host evacuation conditions and reasons.
//
// PCP-7843 only wires the reasons the current HMC can determine:
// VMsRemaining, WaitingForReplacement, EvacuationCheckFailed and
// EvacuationComplete. The remaining reasons are defined now so later slices
// (session ownership, out-of-service host verdict, timeout, skip-evacuation) share one
// vocabulary; they are not set by this change.
const (
	// HostEvacuationReadyCondition reports whether the host is ready to be released.
	HostEvacuationReadyCondition clusterv1.ConditionType = "HostEvacuationReady"

	// HostEvacuationVMsRemainingReason means MAAS still lists VMs on the host.
	HostEvacuationVMsRemainingReason = "VMsRemaining"

	// HostEvacuationWaitingForReplacementReason means the host is empty but a
	// replacement acknowledgement is still missing.
	HostEvacuationWaitingForReplacementReason = "WaitingForReplacement"

	// HostEvacuationCheckFailedReason means the evacuation state could not be read.
	HostEvacuationCheckFailedReason = "EvacuationCheckFailed"

	// HostEvacuationCompleteReason means HMC removed the evacuation finalizer.
	HostEvacuationCompleteReason = "EvacuationComplete"

	// Reserved for later slices.
	HostEvacuationWaitingForSessionReason = "WaitingForSession"
	HostEvacuationHostOutOfServiceReason  = "HostOutOfService"
	HostEvacuationTimedOutReason          = "EvacuationTimedOut"
	HostEvacuationSkipRequestedReason     = "SkipEvacuationRequested"
)

// Release conditions and reasons for WLC VM release.
const (
	// ReleaseReadyCondition reports whether a VM's MAAS record has been released.
	ReleaseReadyCondition clusterv1.ConditionType = "ReleaseReady"

	// ReleaseFailedReason means release returned a retryable error.
	ReleaseFailedReason = "ReleaseFailed"

	// ReleaseInProgressReason means release was submitted and is being polled.
	ReleaseInProgressReason = "ReleaseInProgress"

	// ReleaseBlockedReason means release needs operator action (guest VMs present).
	ReleaseBlockedReason = "ReleaseBlocked"

	// VMDeleteFailedReason means the MAAS VM record delete failed after release.
	VMDeleteFailedReason = "VMDeleteFailed"

	// ReleaseCompleteReason means the VM was released or its record was removed.
	ReleaseCompleteReason = "ReleaseComplete"

	// OrphanedOnOutOfServiceParentReason means the finalizer was released and the MAAS
	// record was left behind because release kept failing on an out-of-service parent.
	OrphanedOnOutOfServiceParentReason = "OrphanedOnOutOfServiceParent"

	// HostLeftAllocatedReason means an out-of-service HCP host was left Deployed and owned
	// instead of being released or marked Broken.
	HostLeftAllocatedReason = "HostLeftAllocated"

	// HostMarkedBrokenReason means an out-of-service HCP host was marked Broken in
	// MAAS when its evacuation completed, and MAAS confirmed it Broken and powered
	// off. MAAS releases a Deployed machine it marks Broken, which powers it off.
	HostMarkedBrokenReason = "HostMarkedBroken"

	// HostMarkBrokenUnconfirmedReason means MAAS accepted Mark Broken but did not
	// confirm the host Broken and powered off. When the power-off fails (for
	// example the BMC is unreachable) MAAS returns the machine to Deployed, so
	// the host is not fenced and boots its local OS if it comes back.
	HostMarkBrokenUnconfirmedReason = "HostMarkBrokenUnconfirmed"
)
