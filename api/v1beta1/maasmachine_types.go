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

package v1beta1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/errors"
)

const (
	// MachineFinalizer allows MaasMachineReconciler to clean up resources associated with MaasMachine before
	// removing it from the apiserver.
	MachineFinalizer = "maasmachine.infrastructure.cluster.x-k8s.io"
)

// MaasMachineSpec defines the desired state of MaasMachine
type MaasMachineSpec struct {

	// FailureDomain is the failure domain the machine will be created in.
	// Must match a key in the FailureDomains map stored on the cluster object.
	// +optional
	FailureDomain *string `json:"failureDomain,omitempty"`

	// SystemID will be the MaaS machine ID
	// +optional
	SystemID *string `json:"systemID,omitempty"`

	// Parent is the system ID of the parent host machine (for LXD VMs)
	// +optional
	Parent *string `json:"parent,omitempty"`

	// ProviderID will be the name in ProviderID format (maas://<zone>/system_id)
	// +optional
	ProviderID *string `json:"providerID,omitempty"`

	// ResourcePool will be the MAAS Machine resourcepool
	// +optional
	ResourcePool *string `json:"resourcePool,omitempty"`

	// MinCPU minimum number of CPUs
	// +kubebuilder:validation:Minimum=0
	MinCPU *int `json:"minCPU"`

	// MinMemoryInMB minimum memory in MB
	// +kubebuilder:validation:Minimum=0
	MinMemoryInMB *int `json:"minMemory"`

	// MinDiskSizeInGB minimum disk size in GB
	// +kubebuilder:validation:Minimum=0
	// +optional
	MinDiskSizeInGB *int `json:"minDiskSize,omitempty"`

	// Tags for placement
	// +optional
	Tags []string `json:"tags,omitempty"`

	// Image will be the MaaS image id
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// DeployInMemory indicates to maas to deploy machine in memory
	// +kubebuilder:default=false
	DeployInMemory bool `json:"deployInMemory,omitempty"`
	// LXD contains configuration for creating this machine as an LXD VM on a host
	// when enabled. When nil or disabled, this machine is created on bare metal.
	// +optional
	LXD *MachineLXDConfig `json:"lxd,omitempty"`

	// Virsh requests that this machine be composed as a VM on a MAAS-registered virsh
	// (libvirt/KVM) host rather than allocated from bare metal. When nil or disabled, this
	// machine is allocated from bare metal as usual.
	// +optional
	Virsh *MachineVirshConfig `json:"virsh,omitempty"`
}

// MachineVirshConfig requests virsh VM composition for a single machine.
type MachineVirshConfig struct {
	// Enabled specifies whether this machine is composed as a virsh VM.
	// +kubebuilder:default=false
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// StoragePool overrides the cluster-level libvirt storage pool for this machine's disk.
	// +optional
	StoragePool string `json:"storagePool,omitempty"`

	// HostTags further restricts which virsh hosts may run this machine, on top of the
	// cluster-level hostTags. All listed tags must be present on the host.
	// +optional
	HostTags []string `json:"hostTags,omitempty"`

	// NetworkInterfaces replaces the cluster-level networkInterfaces for this machine as a
	// whole; the two lists are not merged.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:XValidation:rule="self.filter(n, has(n.defaultGateway) && n.defaultGateway).size() <= 1",message="at most one network interface can be the default gateway"
	// +optional
	NetworkInterfaces []VirshNetworkInterface `json:"networkInterfaces,omitempty"`

	// StorageLayout overrides the cluster-level storageLayout for this machine.
	// +kubebuilder:validation:Enum=flat;lvm
	// +optional
	StorageLayout string `json:"storageLayout,omitempty"`
}

// MachineLXDConfig defines LXD VM creation options for a machine
type MachineLXDConfig struct {
	// Enabled specifies whether this machine should be created as an LXD VM
	// +kubebuilder:default=false
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// VMConfig contains additional VM configuration
	// +optional
	VMConfig *VMConfig `json:"vmConfig,omitempty"`
}

// VMConfig contains additional VM configuration
type VMConfig struct {
	// DiskSize is the size of the VM disk in GB
	// +kubebuilder:default=60
	// +optional
	DiskSize *int `json:"diskSize,omitempty"`

	// StoragePool is the storage pool to use for the VM
	// +optional
	StoragePool string `json:"storagePool,omitempty"`

	// Network is the network to connect the VM to
	// +optional
	Network string `json:"network,omitempty"`

	// InterfaceLinkModes sets the MAAS link mode per interface (e.g. eth0, eth1, eth2).
	// Keys are interface names ("eth0", "eth1", ...); values: "auto", "dhcp", "static", "link_up".
	// When unset for an interface: eth0 defaults to "auto", others to "dhcp". Extensible for future interfaces.
	// +optional
	InterfaceLinkModes map[string]string `json:"interfaceLinkModes,omitempty"`

	// AutoStart specifies whether the VM should automatically start
	// +kubebuilder:default=true
	// +optional
	AutoStart *bool `json:"autoStart,omitempty"`
}

// MaasMachineStatus defines the observed state of MaasMachine
type MaasMachineStatus struct {

	// Ready denotes that the machine (maas container) is ready
	// +kubebuilder:default=false
	Ready bool `json:"ready"`

	// initialization provides observations of the MaasMachine initialization process.
	// +optional
	Initialization MaasMachineInitializationStatus `json:"initialization,omitempty"`

	// MachineState is the state of this MAAS machine.
	MachineState *MachineState `json:"machineState,omitempty"`

	// MachinePowered is if the machine is "Powered" on
	MachinePowered bool `json:"machinePowered,omitempty"`

	// Hostname is the actual MaaS hostname
	Hostname *string `json:"hostname,omitempty"`

	// DNSAttached specifies whether the DNS record contains the IP of this machine
	DNSAttached bool `json:"dnsAttached,omitempty"`

	// Addresses contains the associated addresses for the maas machine.
	Addresses []clusterv1.MachineAddress `json:"addresses,omitempty"`

	// Conditions defines current service state of the MaasMachine.
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// FailureReason will be set in the event that there is a terminal problem
	// reconciling the Machine and will contain a succinct value suitable
	// for machine interpretation.
	FailureReason *errors.MachineStatusError `json:"failureReason,omitempty"`

	// FailureMessage will be set in the event that there is a terminal problem
	// reconciling the Machine and will contain a more verbose string suitable
	// for logging and human consumption.
	FailureMessage *string `json:"failureMessage,omitempty"`
}

// MaasMachineInitializationStatus provides observations of the MaasMachine
// initialization process, as required by the Cluster API v1beta2 contract.
type MaasMachineInitializationStatus struct {
	// provisioned is true when the infrastructure provider reports that the
	// Machine's infrastructure is fully provisioned.
	// +optional
	Provisioned *bool `json:"provisioned,omitempty"`
}

// +kubebuilder:resource:path=maasmachines,scope=Namespaced,categories=cluster-api
//+kubebuilder:object:root=true
//+kubebuilder:subresource:status
//+kubebuilder:storageversion

// MaasMachine is the Schema for the maasmachines API
type MaasMachine struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MaasMachineSpec   `json:"spec,omitempty"`
	Status MaasMachineStatus `json:"status,omitempty"`
}

func (c *MaasMachine) GetConditions() []metav1.Condition {
	return c.Status.Conditions
}

func (c *MaasMachine) SetConditions(conditions []metav1.Condition) {
	c.Status.Conditions = conditions
}

//+kubebuilder:object:root=true

// MaasMachineList contains a list of MaasMachine
type MaasMachineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MaasMachine `json:"items"`
}

func init() {
	SchemeBuilder.Register(&MaasMachine{}, &MaasMachineList{})
}
