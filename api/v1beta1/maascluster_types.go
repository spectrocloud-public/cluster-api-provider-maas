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
)

const (
	// ClusterFinalizer allows MaasClusterReconciler to clean up resources associated with MaasCluster before
	// removing it from the apiserver.
	ClusterFinalizer = "maascluster.infrastructure.cluster.x-k8s.io"
)

// MaasClusterSpec defines the desired state of MaasCluster
type MaasClusterSpec struct {
	// DNSDomain configures the MaaS domain to create the cluster on (e.g maas)
	// +kubebuilder:validation:MinLength=1
	DNSDomain string `json:"dnsDomain"`

	// ControlPlaneEndpoint represents the endpoint used to communicate with the control plane.
	// +optional
	ControlPlaneEndpoint APIEndpoint `json:"controlPlaneEndpoint"`

	// FailureDomains are not usually defined on the spec.
	// but useful for MaaS since we can limit the domains to these
	// +optional
	FailureDomains []string `json:"failureDomains,omitempty"`

	// LXDConfig contains the configuration for LXD hosts
	// +optional
	LXDConfig *LXDConfig `json:"lxdConfig,omitempty"`

	// Virsh contains the configuration for composing VMs on MAAS-registered
	// libvirt/KVM (virsh) VM hosts. Unlike the LXD path, the provider does not
	// register these hosts; they must already be VM hosts in MAAS.
	// +optional
	Virsh *VirshConfig `json:"virshConfig,omitempty"`
}

// VirshConfig configures composition of VMs on MAAS-registered virsh (libvirt/KVM) VM hosts.
type VirshConfig struct {
	// Enabled turns on virsh VM composition for this cluster.
	// +kubebuilder:default=false
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// ResourcePool restricts host selection to virsh hosts in this MAAS resource pool.
	// Empty means any pool.
	// +optional
	ResourcePool string `json:"resourcePool,omitempty"`

	// Zone restricts host selection to virsh hosts in this MAAS zone (a rack, and therefore
	// the failure domain). Empty means any zone; a MaasMachine's failureDomain takes
	// precedence over this when set.
	// +optional
	Zone string `json:"zone,omitempty"`

	// HostTags restricts selection to virsh hosts carrying ALL of these MAAS tags. This is the
	// intended way to mark which hypervisors may host cluster workers, in place of the LXD
	// path's "lxd-host-" name-prefix convention.
	// +optional
	HostTags []string `json:"hostTags,omitempty"`

	// StoragePool names the libvirt storage pool to compose VM disks from. Empty lets MAAS
	// pick the host's default pool.
	// +optional
	StoragePool string `json:"storagePool,omitempty"`

	// NetworkInterfaces are the NICs to compose each VM with, in order. MAAS attaches them in
	// list order and the first is the PXE NIC, so it must be on a network MAAS serves DHCP on.
	// Empty lets MAAS pick a single NIC itself.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:XValidation:rule="self.filter(n, has(n.defaultGateway) && n.defaultGateway).size() <= 1",message="at most one network interface can be the default gateway"
	// +optional
	NetworkInterfaces []VirshNetworkInterface `json:"networkInterfaces,omitempty"`

	// StorageLayout is the MAAS storage layout applied to each composed VM before deploy. MAAS
	// cannot deploy a VM without a root filesystem when its default_storage_layout is blank.
	// Empty leaves the VM's storage as MAAS commissioned it.
	// +kubebuilder:validation:Enum=flat;lvm
	// +optional
	StorageLayout string `json:"storageLayout,omitempty"`
}

// VirshNetworkInterface is one NIC of a composed VM, matched by MAAS against the VM host's own
// interfaces. Values cannot contain , or ; because MAAS splits its constraint string on them.
// +kubebuilder:validation:XValidation:rule="has(self.subnetCIDR) || has(self.vlan)",message="one of subnetCIDR or vlan is required"
// +kubebuilder:validation:XValidation:rule="!has(self.mode) || has(self.subnetCIDR)",message="mode requires subnetCIDR"
// +kubebuilder:validation:XValidation:rule="!has(self.defaultGateway) || !self.defaultGateway || (has(self.mode) && (self.mode == 'auto' || self.mode == 'static'))",message="defaultGateway requires mode auto or static"
type VirshNetworkInterface struct {
	// Name is the NIC name inside the VM. Longer than 15 characters, MAAS hashes it.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,14}$`
	Name string `json:"name"`

	// SubnetCIDR attaches the NIC to the host network that has an address in this subnet.
	// +kubebuilder:validation:Pattern=`^[^,;]+$`
	// +optional
	SubnetCIDR string `json:"subnetCIDR,omitempty"`

	// VLAN attaches the NIC to the host network on this VLAN.
	// +kubebuilder:validation:Pattern=`^[^,;]+$`
	// +optional
	VLAN string `json:"vlan,omitempty"`

	// Fabric narrows the match to this MAAS fabric.
	// +kubebuilder:validation:Pattern=`^[^,;]+$`
	// +optional
	Fabric string `json:"fabric,omitempty"`

	// Mode links the NIC to subnetCIDR before deploy, replacing the link MAAS made at
	// commissioning. static without an address lets MAAS pick a free one. Empty leaves the
	// NIC as MAAS configured it.
	// +kubebuilder:validation:Enum=auto;static;dhcp;link_up
	// +optional
	Mode string `json:"mode,omitempty"`

	// DefaultGateway routes the VM through this NIC's subnet gateway.
	// +optional
	DefaultGateway bool `json:"defaultGateway,omitempty"`
}

// LXDConfig contains the configuration for LXD hosts
type LXDConfig struct {
	// Enabled specifies whether to enable LXD VM support
	// +kubebuilder:default=false
	// +optional
	Enabled *bool `json:"enabled,omitempty"`

	// ResourcePool specifies the MAAS resource pool to use for LXD VM hosts
	// +optional
	ResourcePool string `json:"resourcePool,omitempty"`

	// Zone specifies the MAAS availability zone to register LXD VM hosts in
	// +optional
	Zone string `json:"zone,omitempty"`

	// StorageBackend specifies the storage backend to use (zfs, dir, etc.)
	// +kubebuilder:default=zfs
	// +optional
	StorageBackend string `json:"storageBackend,omitempty"`

	// StorageSize specifies the size of the storage pool in GB
	// +kubebuilder:default="50"
	// +optional
	StorageSize string `json:"storageSize,omitempty"`

	// NICType selects the LXD NIC type (bridge or macvlan)
	// +kubebuilder:validation:Enum=bridge;macvlan
	// +optional
	NICType string `json:"nicType,omitempty"`

	// NICParent selects the parent interface or bridge for the NIC
	// +optional
	NICParent string `json:"nicParent,omitempty"`

	// NetworkBridge specifies the network bridge to use (legacy, prefer NICParent)
	// +optional
	NetworkBridge string `json:"networkBridge,omitempty"`

	// SkipNetworkUpdate specifies whether to skip updating existing networks
	// +kubebuilder:default=true
	// +optional
	SkipNetworkUpdate *bool `json:"skipNetworkUpdate,omitempty"`
}

// MaasClusterStatus defines the observed state of MaasCluster
type MaasClusterStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file
	// Ready denotes that the maas cluster (infrastructure) is ready.
	// +kubebuilder:default=false
	Ready bool `json:"ready"`

	// initialization provides observations of the MaasCluster initialization process.
	// +optional
	Initialization MaasClusterInitializationStatus `json:"initialization,omitempty"`

	// Network represents the network
	Network Network `json:"network,omitempty"`

	// FailureDomains don't mean much in CAPMAAS since it's all local, but we can see how the rest of cluster API
	// will use this if we populate it.
	FailureDomains []clusterv1.FailureDomain `json:"failureDomains,omitempty"`

	// Conditions defines current service state of the MaasCluster.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// MaasClusterInitializationStatus provides observations of the MaasCluster
// initialization process, as required by the Cluster API v1beta2 contract.
type MaasClusterInitializationStatus struct {
	// provisioned is true when the infrastructure provider reports that the
	// Cluster's infrastructure is fully provisioned.
	// +optional
	Provisioned *bool `json:"provisioned,omitempty"`
}

// Network encapsulates the Cluster Network
type Network struct {
	// DNSName is the Kubernetes api server name
	DNSName string `json:"dnsName,omitempty"`
}

// APIEndpoint represents a reachable Kubernetes API endpoint.
type APIEndpoint struct {

	// Host is the hostname on which the API server is serving.
	Host string `json:"host"`

	// Port is the port on which the API server is serving.
	Port int `json:"port"`
}

// IsZero returns true if both host and port are zero values.
func (in APIEndpoint) IsZero() bool {
	return in.Host == "" && in.Port == 0
}

// +kubebuilder:resource:path=maasclusters,scope=Namespaced,categories=cluster-api
//+kubebuilder:object:root=true
//+kubebuilder:subresource:status
//+kubebuilder:storageversion

// MaasCluster is the Schema for the maasclusters API
type MaasCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MaasClusterSpec   `json:"spec,omitempty"`
	Status MaasClusterStatus `json:"status,omitempty"`
}

func (in *MaasCluster) GetConditions() []metav1.Condition {
	return in.Status.Conditions
}

func (in *MaasCluster) SetConditions(conditions []metav1.Condition) {
	in.Status.Conditions = conditions
}

//+kubebuilder:object:root=true

// MaasClusterList contains a list of MaasCluster
type MaasClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MaasCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(&MaasCluster{}, &MaasClusterList{})
}
