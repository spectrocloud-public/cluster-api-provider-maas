# Out-of-service host verdict policy

The out-of-service host verdict is evaluated while an HCP host's Machine is deleting. It
declares the host out of service only when the required evidence holds for `gracePeriod`.
The policy is optional: with no ConfigMap the code defaults apply.

## Where the policy lives

- **Palette (preferred):** set `cluster.outOfServiceHostPolicy` in the cluster's Kubernetes
  pack values. Palette writes `ConfigMap/capmaas-out-of-service-host-policy` in the cluster
  namespace, labelled `app.kubernetes.io/managed-by: palette` and owned by the
  `SpectroCluster`. Removing the key deletes the ConfigMap; a ConfigMap Palette does
  not own is left alone.
- **Manual:** create the same ConfigMap in the namespace of the host `MaasMachine`
  objects it should govern (the cluster namespace in Palette deployments). The
  policy is looked up in the evaluated MaasMachine's namespace, not the controller's;
  a ConfigMap elsewhere is ignored, including its `dryRun`. It is read on every
  evaluation, so changes need no restart.

Only what you set is needed; omitted fields fall back to defaults. Unknown fields
(including keys from earlier schemas) are reported in the controller log.

## Keys

```yaml
dryRun: false
gracePeriod: 10m
lxd:
  enable: true
  peerLxd: true
  lxdHealthCheckMethod: vmPowerState   # vmPowerState | refreshHost
bmc:
  enable: true
comparePeersIn: pool                   # pool | zone | any
```

| Key | Default | Meaning |
|---|---|---|
| `dryRun` | `false` | `true` runs every enabled check and records it in `maas.lxd.io/out-of-service-host-evaluation`, but publishes nothing and holds a would-be verdict pending. A value that is not a boolean (for example the string `"true"`), or a policy that does not parse, is treated as `true`. |
| `gracePeriod` | `10m` (floor `5m`) | How long the evidence must hold before publishing. Shorter values are clamped to 5m with a warning. |
| `lxd.enable` | `true` | Require the host's LXD to be unreachable (see `lxd.lxdHealthCheckMethod`). |
| `lxd.peerLxd` | `true` | Require another host's LXD to answer, so a site-wide LXD outage is not read as one host being down. The peer is asked live, through a power query on one of its VMs. |
| `lxd.lxdHealthCheckMethod` | `vmPowerState` | How the host's LXD is observed. `vmPowerState` reads the power states MAAS stores for the host's VMs and never contacts the host, but MAAS does not refresh them while the host is unreachable. `refreshHost` asks MAAS to refresh the vm-host, which contacts the host's LXD API; stronger, but it runs MAAS's registration sync for that host. |
| `bmc.enable` | `true` | Use the host's BMC. `on` means the host is alive and clears the verdict; `off` is evidence the host is down; an unreachable BMC (MAAS answers 500/503, answers 504, or does not answer within 15s, as with a dead BMC or a host without power) counts only when another host's BMC answers. Set `false` when you do not want a verdict from the BMC. |
| `comparePeersIn` | `pool` | Where peer hosts are looked up, for both peer checks: the peer LXD check (`lxd.peerLxd`) and the peer BMC check that backs an unreachable BMC. Same MAAS resource pool, same failure domain (`zone`), or anywhere (`any`). A host without placement information falls back to `any`. |

The node gate (`NodeHealthy`) is always on and not configurable. A missing
condition holds the verdict rather than being read as the host being down.
A host whose node never joined the cluster (for example a failed kubeadm join)
gets no verdict: it is cleared (`clear: node never joined`) and released through
the normal path. Such a host is not registered as an LXD host by the
lxd-initializer, so it normally carries no VMs; if it does, retire it through the
runbook below.

### Deciding on the BMC

Start with `dryRun: true` and delete a test Machine on a host you know is out of service.

- `"bmc":"off"` or `"bmc":"unreachable"` with `"bmcGuard":"pass"` → the BMC is
  giving useful evidence; keep `bmc.enable: true`.
- `"outcome":"clear: BMC reports on"` on a host whose OS and LXD are gone → your
  BMCs report power, not health. Set `bmc.enable: false` so the verdict is
  decided on node, LXD and peer evidence.
- `"bmc":"not-applicable (skipped)"` → the host's power driver has no power query
  (for example `manual` or `webhook`); BMC evidence is skipped for that host.

Power drivers with a power query: `ipmi`, `redfish`, `amt`, `virsh`, `vmware`,
`ucsm`, `mscm`, `hmc`, `nova`, `rsd`, `sm15k`.

### Choosing lxd.lxdHealthCheckMethod

Can the MAAS rack controller reach every host's LXD API on 8443, and is it
acceptable for MAAS to reconcile VM records when it does?

- **yes:** use `refreshHost`. It is the operation that can actually observe an unreachable LXD.
- **no:** keep `vmPowerState`. It is safe but its stored states can lag while the
  host is unreachable, so the LXD signal may not fire.

Verify with `dryRun: true`: `"lxd":"fail (cached)"` means `vmPowerState` is producing
the signal; `"lxd":"pass (cached)"` on a host you know is unreachable means it is
lagging and `refreshHost` is worth testing.

## How you are notified

Events are recorded on the host `MaasMachine` and appear in the cluster's Events in
Palette. Palette shows the message but not the event reason or the object, so each
message names the host, the machine and what to change.

| Event (reason) | Type | When | What to do |
|---|---|---|---|
| `HostOutOfService` | Warning | The verdict is published. The message lists what it rests on: which LXD check ran (or "LXD check disabled"), whether another host's LXD answered (or "peer LXD check disabled"), the BMC result (or "BMC not checked (bmc.enable: false)") and how long the signals held. | Nothing yet: the host waits for its VMs (see below). |
| `HostMarkedBroken` | Normal | The evacuation completed and MAAS shows the host Broken and powered off: "marked Broken in MAAS and powered off". | Inspect the host, then return it through the runbook below. |
| `HostMarkBrokenUnconfirmed` | Warning | The evacuation completed but MAAS did not show the host Broken and off: "is not confirmed fenced". | Power the host off out of band before anything else, then follow the runbook. |
| `HostLeftAllocated` | Warning | The evacuation completed and the host was left allocated: Mark Broken is off, or MAAS failed it for 2m (for example a dead BMC: "Error determining BMC task queue"). The message shows the state MAAS reports. | The host is not confirmed powered off. Power it off out of band before anything else, then follow the runbook below. |
| `OutOfServiceHostVerdictWithheld` | Warning | Publishing is on, the node is not healthy and LXD is unreachable, but a check stopped the verdict: the BMC reports `on`, the BMC is unreachable with no peer BMC answering, or no peer LXD answered. Sent at most once an hour per host and cause. | The message names the check and the key to change (`bmc.enable`, `comparePeersIn`, `lxd.peerLxd`). Change it only if the host is really down. |
| `OutOfServiceHostPolicyIgnoredFields` | Warning | The policy has unknown, invalid or clamped keys. Sent on the MaasCluster as soon as the ConfigMap is written and at controller start (on the ConfigMap if there is no MaasCluster), and on a host's MaasMachine when that host is evaluated. The same warnings repeat at most once an hour. | Fix the listed keys in `cluster.outOfServiceHostPolicy`; defaults are used until then, except that an invalid `dryRun` or an unparseable policy runs as a dry run. |

Normal clears (a healthy node, reachable LXD) send no event. In a dry run the
outcome is only in `maas.lxd.io/out-of-service-host-evaluation`.

## When the evacuation completes

An out-of-service host never takes the shared maintenance session, and its WLC
replacement gate is skipped. Its MAAS VM records still block completion until
each VM is gone or orphaned:

1. The WLC's MachineHealthCheck deletes the VM's Machine; KCP or the
   MachineDeployment builds a replacement on another host. The out-of-service host
   is `noschedule`, so it is not chosen.
2. The VM's release fails while the host's LXD is down. After
   `--out-of-service-parent-release-grace` (10m) of failed releases, at the next
   release poll, the VM is orphaned: tagged `maas-lxd-orphaned`, finalizer
   removed, MAAS record left (`VMRecordOrphaned`).
   A VM is orphaned only when its host is out of service: the host carries the
   `maas-lxd-host-out-of-service` verdict tag, or its power controller reports it
   off on a live query. The event names which one. The `noschedule` tag is not
   enough, because CAPMAAS adds it to any host whose node is unhealthy, even one
   that is still running its VMs. A host that is on or whose BMC cannot be read,
   and has no verdict (for example in a dry run), keeps its VMs owned, and their
   release is retried until LXD answers or a verdict is published.
   If the VM has a static IP, MAAS keeps it assigned to the orphan's interface,
   and the replacement Machine gets the same address from the static IP pool.
   CAPMAAS force-releases it in MAAS when the host's power controller reports
   the host off at that moment. This needs a MAAS admin key. MAAS only updates
   its records: the VM and its host are never contacted. The event says whether
   the IP was released or kept, and why. When it is kept (the host is on, its
   BMC cannot be read, or the release was refused), the replacement's compose
   fails with "static IP ... is already allocated" and names the orphan case.
   The orphan may still be running, so first confirm the host is powered off and
   keep it off (for example, marked Broken). Then free the address with
   `ipaddresses release ip=<ip> force=true` as a MAAS admin. If the event says
   the release is unconfirmed, the address may already be free and in use by
   the replacement: keep the host off and delete the orphan before powering it on.
3. With only orphaned VMs left, the host completes. Its MaasMachine and Machine
   are removed and the MachineSet replaces it.

A VM whose Machine is never deleted keeps blocking: for example, the only CP of
a 1-CP WLC, which KCP cannot replace because no live CP is left to join. When
the evacuation timeout (`--hmc-evacuation-timeout`, 2h) passes, the host halts
with `EvacuationTimedOut`. Like a planned evacuation, the condition and the
Warning event (repeated every 30m) name the blocking VMs and the command to
unblock it: `kubectl annotate maasmachine <name> -n <namespace>
maas.lxd.io/skip-evacuation="timed-out"`. For a 1-CP WLC, skip-evacuation, then
restore the cluster.

Orphaned records stop blocking a host's evacuation under the same test that
orphaned them: the host has the verdict tag (even while it is on), or its power
controller reports it off. Without either, they still block. Passing this gate
does not choose how the host is retired; the verdict does. A host with a verdict
is retired as described below. A host without one that is powered off takes the
normal MAAS release, which stops on its orphaned guest VM records
("release blocked by guest VM(s)") until `maas.lxd.io/skip-evacuation` is set.
In a dry run, a host whose verdict would be published is held pending and does
not reach this gate.

A host that recovers before a verdict (for example LXD restarts 11-20 minutes
after the host failed, or the BMC reports `on`) is evacuated as normal
maintenance: it takes the shared session and records the WLC control-plane VMs
on it, and waits for each WLC to tag a replacement. By then the WLC's own
MachineHealthCheck (600s by default) may already have deleted that CP and KCP
replaced it, and the WLC does not tag a replacement for a CP it is already
deleting. So a CP VM whose release is under way is not recorded: MAAS shows it
Releasing, Disk erasing or Failed releasing, or it is still Deployed but its
MAAS event log has a `Releasing` event since it was deployed (MAAS keeps a pod
VM Deployed when it refuses the release because LXD is unreachable). Its record
still blocks the empty gate until its release completes.

If the WLC deletes that CP just after the host recorded it, the WLC answers the
session itself. On each pass without a session of its own (every 5 minutes, or
every 30 seconds while an acknowledgement waits), it looks for hosts with a live
maintenance op in the resource pool of one of its CP VMs. For such a host with
no non-deleting CP of this cluster on it, once its control plane is whole (as
many non-deleting CP Machines as KCP replicas, each Ready, NodeHealthy, UpToDate
and EtcdMemberHealthy, KCP Available and not paused), it tags one CP VM in the
host's resource pool with the host's ready-op tag. This does not depend on the
WLC seeing the old CP Machine while it is deleting. A session that never
recorded this cluster ignores the tag, and the HCP deletes the ready-op tag when
the session ends. It never does this on an out-of-service host or during a
dry-run hold (no op tag). This needs the WLC's CAPMAAS to include it; a WLC
without it still needs `maas.lxd.io/skip-evacuation` once its KCP is healthy.

On completion, with `--hmc-out-of-service-host-mark-broken` (default on), the host is
marked Broken in MAAS with the opID in the MAAS comment. MAAS releases a Deployed
machine it marks Broken, which powers it off and keeps it from being allocated, so
the host cannot rejoin a cluster or restart its orphaned VMs. Power and status are
read back for up to two minutes after MAAS accepts the call. Only `Broken` with
power `off` is reported as `HostMarkedBroken`. Anything else is
`HostMarkBrokenUnconfirmed`: when the power-off fails (for example an unreachable
BMC) MAAS puts the machine back to `Deployed`, so it is not fenced and boots its
local OS if it comes back. Power it off out of band, then mark it Broken. If MAAS
refuses the call for two minutes, the host is left allocated and the event says so.

Runbook to return the host:

1. Inspect it with MAAS Rescue mode, which boots MAAS's own image and leaves the
   old OS, kubelet and VMs off.
2. Delete its orphaned VM records and its vm-host in MAAS, and remove the
   `maas-lxd-host-out-of-service` and `maas-lxd-host-noschedule` tags.
3. Release it with erase. A plain release takes a Broken machine straight to
   Ready; erase makes sure the old VM disks and credentials do not survive.
4. Never start LXD on a host that still has its old disks without first
   stopping or deleting the orphaned VMs: they are set to start automatically.
   An orphan whose static IP was released still has that address configured in
   its OS, and the replacement now uses it, so a restarted orphan brings a
   duplicate IP onto the network.

## Fixed behaviour (not configurable)

| Value | Setting |
|---|---|
| Evaluation cadence | 30s while the Machine is deleting |
| Agreeing evaluations | 3 consecutive |
| BMC off samples | 3 consecutive `off` readings |
| LXD / BMC probe timeouts | 10s / 30s |
| Probe time per evaluation | 45s in total; a pass that runs out stays pending and keeps its grace clock |
| Unreachable responses | 500, 503 (502/504 are unknown) |
| Peer sampling | 1–3 peers per check, negative cache 1m |
| Early noschedule | 5m of a not-True node |
| Evacuation halt | 120m |

The last two are controller lifecycle settings; the existing
`--hmc-unhealthy-noschedule-after` and `--hmc-evacuation-timeout` flags override
them for lab/ops use.

## Examples

Hosts that are down may still report BMC `on`:

```yaml
bmc:
  enable: false
```

Peers spread across pools (look for them anywhere):

```yaml
comparePeersIn: any
```

Single-host site with no peers:

```yaml
lxd:
  peerLxd: false
```

Stricter evidence, live LXD refresh, zone peers, dry run first:

```yaml
dryRun: true
gracePeriod: 15m
lxd:
  lxdHealthCheckMethod: refreshHost
comparePeersIn: zone
```

## Flags versus the policy

- `--hmc-out-of-service-host-verdict=false` is the global kill switch and has the same effect
  as `dryRun: true`.
- `--hmc-out-of-service-host-lxd-probe` forces `lxd.lxdHealthCheckMethod: refreshHost`; the policy can still
  turn the LXD check off.
- `--hmc-out-of-service-host-bmc-probe` forces the BMC check on.
- `--hmc-out-of-service-host-mark-broken=false` leaves a completed out-of-service host
  allocated and untouched instead of marking it Broken.
- `--hmc-out-of-service-host-grace-period`, `--hmc-evacuation-timeout` and
  `--hmc-unhealthy-noschedule-after` apply only when the operator passes them.

## Rollout

1. Deploy with `dryRun: true`; delete a Machine on a non-production host and read
   `maas.lxd.io/out-of-service-host-evaluation`.
2. Adjust `bmc.enable` and `lxd.lxdHealthCheckMethod` from what the record shows.
3. Set `dryRun: false`. No restart is needed.
