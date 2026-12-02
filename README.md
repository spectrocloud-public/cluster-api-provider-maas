# Cluster API Provider MAAS

This is a Cluster API infrastructure provider for MAAS.

## Getting Started

### Prerequisites

- Kubernetes v1.29.0+
- MAAS 3.0+
- Cluster API v1.5.0+

## Development

### Building the provider

```bash
make docker-build
```

### Deploying the provider

```bash
make deploy
```

### Testing the provider

```bash
make test
```

### Diagnostics and profiling

The manager serves metrics and `pprof` from one TLS diagnostics
endpoint (`--diagnostics-address`, default `:8443`), authorised per request via
TokenReview/SubjectAccessReview. `--metrics-bind-addr` is deprecated and ignored.
`--insecure-diagnostics` keeps the same address but switches it to plain HTTP with no
authentication, and serves `/metrics` only (no `pprof`).

The serving certificate is self-signed for `localhost` and regenerated at every start, so
scrapers and `curl` must skip verification (`-k`, or `insecureSkipVerify: true`). Requests
are authenticated, but the endpoint's identity is not verified.
`--tls-min-version` and `--tls-cipher-suites` apply to this endpoint and to the webhook
server. The endpoint also serves `/debug/flags/v`, which changes the log level at runtime,
behind the same authorisation.

To collect a profile, bind a ServiceAccount to the shipped `pprof-reader` ClusterRole
(installed as `capmaas-pprof-reader`) and use its token:

```bash
kubectl -n <namespace> create serviceaccount pprof-collector
kubectl create clusterrolebinding pprof-collector --clusterrole=capmaas-pprof-reader \
  --serviceaccount=<namespace>:pprof-collector
TOKEN=$(kubectl -n <namespace> create token pprof-collector)
kubectl -n <namespace> port-forward deploy/capmaas-controller-manager 8443:8443 &
curl -sk -H "Authorization: Bearer $TOKEN" https://localhost:8443/debug/pprof/heap > heap.pb.gz
kill %1
kubectl delete clusterrolebinding pprof-collector
kubectl -n <namespace> delete serviceaccount pprof-collector
```

## LXD Integration

This provider supports dynamic LXD VM creation for workload clusters. This involves two main stages:

1. **Control Plane Cluster Creation Flow**: Dynamically convert SpectroCloud-deployed infrastructure Control Plane (CP) nodes into LXD-capable KVM hosts.
2. **Workload Cluster Creation Flow**: Dynamically provision LXD VMs with static IPs for workload cluster control plane nodes.

### Testing LXD Integration

We've created test utilities to validate the LXD integration:

1. **LXD Initialization Test**: Tests LXD initialization using the official LXD Go client.
2. **VM Host Registration Test**: Tests VM host registration with MAAS using direct API calls.
3. **MAAS API Test**: Tests MAAS API integration for VM host management and VM creation.

To build and transfer these test utilities to a target node:

```bash
cd lxd-test-tmp
./build-and-transfer.sh --host <target-host> [--key <path/to/key.pem>] [--user <username>]
```

Then on the target node:

```bash
# Test LXD initialization
sudo ./lxd-test-linux --storage-backend=zfs --storage-size=50 --network-bridge=br0

# Test VM host registration
./vmhost-test-linux --node-ip=<node-ip> --maas-endpoint=http://<maas-server>:5240/MAAS --maas-api-key="YOUR_MAAS_API_KEY" --zone=default --resource-pool=default

# Test MAAS API integration
./maas-test-linux --test-vm-host --node-ip=<node-ip> --maas-endpoint=http://<maas-server>:5240/MAAS --maas-api-key="YOUR_MAAS_API_KEY" --zone=default --resource-pool=default
```

or
```shell
clusterctl generate cluster t-cluster --infrastructure=maas:v0.5.0 --kubernetes-version v1.26.4 --control-plane-machine-count=1 --worker-machine-count=3 > my_cluster.yaml
kubectl apply -f my_cluster.yaml
```

## LXD Integration

This provider supports dynamic LXD VM creation for workload clusters. This involves two main stages:

1. **Control Plane Cluster Creation Flow**: Dynamically convert SpectroCloud-deployed infrastructure Control Plane (CP) nodes into LXD-capable KVM hosts.
2. **Workload Cluster Creation Flow**: Dynamically provision LXD VMs with static IPs for workload cluster control plane nodes.

### Testing LXD Integration

We've created test utilities to validate the LXD integration:

1. **LXD Initialization Test**: Tests LXD initialization using the official LXD Go client.
2. **VM Host Registration Test**: Tests VM host registration with MAAS using direct API calls.
3. **MAAS API Test**: Tests MAAS API integration for VM host management and VM creation.

To build and transfer these test utilities to a target node:

```bash
cd lxd-test-tmp
./build-and-transfer.sh --host <target-host> [--key <path/to/key.pem>] [--user <username>]
```

Then on the target node:

```bash
# Test LXD initialization
sudo ./lxd-test-linux --storage-backend=zfs --storage-size=50 --network-bridge=br0

# Test VM host registration
./vmhost-test-linux --node-ip=<node-ip> --maas-endpoint=http://<maas-server>:5240/MAAS --maas-api-key="YOUR_MAAS_API_KEY" --zone=default --resource-pool=default

# Test MAAS API integration
./maas-test-linux --test-vm-host --node-ip=<node-ip> --maas-endpoint=http://<maas-server>:5240/MAAS --maas-api-key="YOUR_MAAS_API_KEY" --zone=default --resource-pool=default
```

## Architecture

The provider uses the MAAS API to manage machines and LXD VMs. It does not use direct LXD socket connections or CLI commands, ensuring it works correctly even when the controller is running on a different host than the LXD host.

## Contributing

Please read [CONTRIBUTING.md](CONTRIBUTING.md) for details on our code of conduct, and the process for submitting pull requests to us.
