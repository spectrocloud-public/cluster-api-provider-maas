# Configurable dead-host verdict gates

Status: implemented. Every policy field is applied to the verdict; the branch carries the
policy object, the ConfigMap loader, the `enabled` dry run, the evaluation record and all
per-gate knobs.

Implemented in this slice:
- `pkg/maas/maintenance/deadhost_policy.go`: the full policy with code defaults, per-field
  parsing and validation (invalid fields keep their default and are reported).
- The controller loads the policy on every evaluation. `enabled: false` (or
  `--hmc-dead-host-verdict=false`) runs the gates, records them, publishes nothing and
  holds a would-be verdict pending, so a dry run cannot release a host it would have
  declared dead. The grace clock is carried in the evaluation record, not on the host.
- `maas.lxd.io/dead-host-evaluation` records every gate's result and the outcome.
- Power-type trust: the host's MAAS power driver must be in `bmc.trustedPowerTypes`.
  Untrusted drivers are skipped by default (`skip`), or withhold the verdict
  (`require-off-path`). An empty driver is untrusted.
- A BMC answering `on` is **not** treated as proof of life by default: a host has been
  observed with its power controller reporting `on` while both the OS and LXD were
  unreachable. `bmc.onState: unknown` (default) holds the verdict; `alive` restores the
  old reading (the host is up, its OS/LXD is broken, so repairs are operator work).
- Status classification: only `unreachable.httpStatuses` (default 500, 503) count as
  "unreachable"; a gateway 502/504 is unknown. Probe timeouts come from the policy.
- Sample counts: `bmc.offSamples` consecutive `off` readings, and
  `grace.minSamples` consecutive agreeing evaluations; both counters live in the
  evaluation record, so they survive restarts.

Also applied:
- `lxd.enabled` removes the LXD gate (its probe is not run); `lxd.source` chooses the
  cached VM power state (default: MAAS does not refresh it while the host is unreachable,
  and the live probe runs MAAS's registration sync) or the live probe, which contacts the
  host's LXD API. A flag can still force the live probe.
- Guards: `enabled` removes a guard, `scope` compares only peers in the same pool, zone or
  anywhere, `minPeers` is how many peers must answer (`0` = not required), `maxPeers` caps
  the deterministic sample, and `cacheTTL` bounds the negative-only guard cache. A host
  with no zone or pool falls back to `any`.
- `checkInterval` drives the evaluator's requeue.
- Per-host opt-out: `maas.lxd.io/dead-host-verdict: disabled` skips every gate for that
  host.

Caveats to document for customers: disabling a guard removes detection, not just cost —
with the rack guard off, a rack-wide failure could satisfy the remaining gates.
`guards.bmc.enabled: false` is for single-host sites where no peer exists.

## Problem

The dead-host verdict was built and tuned on one lab MAAS. A customer's MAAS can differ in
power drivers, topology, latency and proxies, so the same fixed gates can withhold a
verdict forever or, worse, produce one on evidence that is not true there. Every gate
needs a safe default, an override, and a record of what it decided.

| Today (fixed) | Risk at a customer |
|---|---|
| BMC assumes IPMI/Redfish | `manual`, webhook, AMT and similar drivers return errors that read as "BMC unreachable" — towards a false verdict |
| One BMC `off` reading counts | A chassis that powers itself back on gets a verdict from a momentary reading |
| Any 5xx counts as unreachable | A proxy 502/504 in front of MAAS looks like a dead host |
| Guards always on, any peer | Single-host sites never verdict; a different BMC network satisfies the guard for the wrong reason |
| Fixed 10s / 30s timeouts, 2m cache, 30s interval | Slow or remote MAAS times out, so the host stays pending |
| `NodeConnectionDown` hard-coded | Other CAPI/MHC setups report different reasons |

## Design

### One policy object

- Defaults in code; an optional ConfigMap `capmaas-dead-host-policy`; flags override the
  ConfigMap. A missing or invalid field falls back to its default and raises one warning
  event. A bad edit never stops the controller.
- The ConfigMap is read on each evaluation so changes need no restart.

### Defaults, per gate

| Gate | Knob | Default |
|---|---|---|
| Global | `enabled` | `true` (kill switch and dry run when false) |
| LXD | `lxd.enabled` / `lxd.source` / `lxd.timeout` | `true` / `cached` / `10s` |
| BMC | `bmc.enabled` | `true` |
| | `bmc.trustedPowerTypes` | `[ipmi, redfish]` |
| | `bmc.whenNotAvailable` | `skip` (or `require-off-path`) |
| | `bmc.onState` | `unknown` (or `alive`) |
| | `bmc.timeout` / `bmc.offSamples` | `30s` / `3` |
| | `unreachable.httpStatuses` | `[500, 503]` (502/504 = unknown) |
| Rack guard | `guards.rack.enabled` / `scope` / `minPeers` / `maxPeers` | `true` / `pool` / `1` / `3` |
| BMC guard | `guards.bmc.enabled` / `scope` / `minPeers` | `true` / `pool` / `1` |
| Cache | `guards.cacheTTL` | `60s` |
| Grace | `grace.period` / `grace.minSamples` | `10m` / `3` (floor `5m`) |
| Interval | `checkInterval` | `30s` |
| HMC | `unhealthyNoScheduleAfter` / `evacuationTimeout` | `5m` / `120m` |

### The node gate is not configurable

CAPI's `NodeHealthy` condition behaves the same for every customer, so there is nothing
to tune. The gate is always on. The Machine controller owns the condition (MachineHealthCheck
only mirrors it), so a missing condition is silence, not evidence: the verdict **holds
pending** (`node: unknown`) until it exists. `NodeConnectionDown` stays excluded in code:
a partition is not a dead host.

### No mode enum

One boolean replaces off/observe/enforce:

- `enabled: false` is the dry run: gates run and the evaluation record is written, but
  nothing is acted on. It is also the kill switch.
- Applicability is expressed by the gates themselves. An untrusted power type fails
  `require-off-path`; a host with no peers fails `minPeers`. There is no separate "auto"
  path.
- The evaluation record (`maas.lxd.io/dead-host-evaluation`) is always written, so
  observability never needs a mode.

### Per-host override

Annotation `maas.lxd.io/dead-host-verdict: disabled` excludes one host from the verdict.

### Scale

Guards describe the environment, not the host:

1. Evaluate each guard once per scope (pool/zone) per `guards.cacheTTL` and share it
   across hosts — one guard evaluation a minute, not one per host.
2. Sample peers (`maxPeers: 3`, deterministic) instead of scanning the fleet.
3. Probe only hosts whose Machine is being deleted; cap concurrency with
   `probeConcurrency` (default 2).

## Flags versus the ConfigMap

The ConfigMap is the primary surface. `--hmc-dead-host-grace-period`,
`--hmc-evacuation-timeout` and `--hmc-unhealthy-noschedule-after` are explicit
overrides: they apply only when the operator actually passes them, so their defaults
never mask the ConfigMap. `--hmc-dead-host-lxd-probe` and `--hmc-dead-host-bmc-probe`
force those gates on; `--hmc-dead-host-verdict=false` forces the dry run.

## Rollout

1. Deploy with `enabled: false`; read the evaluation record on a few hosts.
2. Check each gate says pass/fail for the right reason; adjust power types, scope,
   timeouts.
3. Set `enabled: true`. No restart needed.
4. Watch events and the evaluation record.

## Work items

1. Policy struct, loader, validation, flag mapping, startup log.
2. `enabled` and the evaluation record.
3. Power-type trust, status classification, timeouts.
4. `offSamples` / `minSamples` with restart-safe counters.
5. Guard scope, `minPeers`, TTL, per-host override.
6. Decision-table tests, docs, example ConfigMap, live dry run.

## Decisions for the team

1. Default `enabled`: `true` with conservative gate defaults (recommended) or `false` for
   one release to force opt-in.
2. Untrusted power types: `require-off-path` (recommended) or `skip`.
3. Config source: ConfigMap + flags (recommended) or flags only.
4. Fold into #463 or ship as this follow-up (recommended).
