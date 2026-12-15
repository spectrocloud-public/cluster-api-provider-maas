# Dead-host verdict policy

The dead-host verdict is evaluated while an HCP host's Machine is deleting. It
declares the host dead only when the required evidence holds for `gracePeriod`.
The policy is optional: with no ConfigMap the code defaults apply.

## Where the policy lives

- **Palette (preferred):** set `cluster.deadHostPolicy` in the cluster's Kubernetes
  pack values. Palette writes `ConfigMap/capmaas-dead-host-policy` in the cluster
  namespace, labelled `app.kubernetes.io/managed-by: palette` and owned by the
  `SpectroCluster`. Removing the key deletes the ConfigMap; a ConfigMap Palette does
  not own is left alone.
- **Manual:** create the same ConfigMap beside the CAPMAAS controller. It is read on
  every evaluation, so changes need no restart.

Only what you set is needed; omitted fields fall back to defaults. Unknown fields
are reported in the controller log, so typos and keys from older schemas are visible.

## Keys

| Key | Default | Meaning |
|---|---|---|
| `dryRun` | `false` | `true` runs every enabled check and records them in `maas.lxd.io/dead-host-evaluation`, but publishes nothing and holds a would-be verdict pending. |
| `gracePeriod` | `10m` (floor `5m`) | How long the evidence must hold before publishing. Shorter values are clamped to 5m with a warning. |
| `checks.lxd` | `true` | Require the LXD signal. |
| `checks.bmc` | `true` | Require the out-of-band BMC power query. If the host's power driver is not in `trustedPowerTypes`, the BMC evidence is skipped for that host. |
| `checks.peerLxd` | `true` | When LXD is unreachable, require a peer host's VM to be observable, so a rack-wide LXD outage is not read as one host's death. |
| `checks.peerBmc` | `true` | When the BMC is unreachable, require another host's BMC to answer, so a management-network outage is not read as death. |
| `lxdSource` | `cached` | `cached` reads MAAS VM power states (not refreshed while the host is unreachable). `live` asks MAAS to contact the host's LXD API; stronger evidence, but it runs MAAS's registration sync. |
| `trustBmcPowerOn` | `false` | Whether a BMC answering `on` proves the host is alive. `false` holds the verdict (a host can be dead to the network while powered); `true` clears it and lets the normal release path repair the host. |
| `trustedPowerTypes` | `[ipmi, redfish]` | MAAS power drivers whose power query is trusted. Hosts on other drivers skip the BMC evidence. |
| `comparePeersIn` | `pool` | Where peer hosts are looked up for `peerLxd`/`peerBmc`: same MAAS resource pool, same failure domain (`zone`), or anywhere (`any`). A host without placement information falls back to `any`. |

### Choosing lxdSource

Can the MAAS rack controller reach every host's LXD API on 8443, and is it acceptable
for MAAS to reconcile VM records when it does?

- **yes:** use `live`. It is the mode that can actually observe a dead LXD.
- **no:** keep `cached`. It is safe but its VM power states can lag while the host is
  unreachable, so the LXD signal may not fire.

Verify with `dryRun: true` and a test Machine deletion: `"lxd":"fail (cached)"` means
cached is producing the signal; `"lxd":"pass (cached)"` on a host you know is
unreachable means cached is lagging and `live` is worth testing.

The node gate (`NodeHealthy`) is always on and not configurable. A missing
condition holds the verdict rather than being read as death.

## Fixed behaviour (not configurable)

| Value | Setting |
|---|---|
| Evaluation cadence | 30s while the Machine is deleting |
| Agreeing evaluations | 3 consecutive |
| BMC off samples | 3 consecutive `off` readings |
| LXD / BMC probe timeouts | 10s / 30s |
| Unreachable responses | 500, 503 (502/504 are unknown) |
| Guard peers | 1–3 per check, negative cache 1m |
| Early noschedule | 5m of a not-True node |
| Evacuation halt | 120m |

The last two are controller lifecycle settings; the existing
`--hmc-unhealthy-noschedule-after` and `--hmc-evacuation-timeout` flags override
them for lab/ops use.

## Examples

No usable BMC and no peer BMCs:

```yaml
checks:
  bmc: false
  peerBmc: false
```

Single-host site with no peer hosts at all:

```yaml
checks:
  peerLxd: false
  peerBmc: false
  comparePeersIn: any
```

Stricter evidence, live probe, zone peers:

```yaml
gracePeriod: 15m
lxdSource: live
comparePeersIn: zone
trustedPowerTypes: [ipmi, redfish]
```

Dry run:

```yaml
dryRun: true
```

## Flags versus the policy

- `--hmc-dead-host-verdict=false` is the global kill switch and has the same effect
  as `dryRun: true`.
- `--hmc-dead-host-lxd-probe` forces the live LXD probe; the policy can still turn
  the LXD check off.
- `--hmc-dead-host-bmc-probe` forces the BMC check on; the policy can still turn it
  off.
- `--hmc-dead-host-grace-period`, `--hmc-evacuation-timeout` and
  `--hmc-unhealthy-noschedule-after` apply only when the operator passes them, so
  their defaults never mask the policy.

## Rollout

1. Deploy with `dryRun: true`; delete a Machine on a non-production host and read
   `maas.lxd.io/dead-host-evaluation`.
2. Confirm each enabled check reports the expected result for your MAAS.
3. Set `dryRun: false`. No restart is needed.
