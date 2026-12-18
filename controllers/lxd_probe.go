package controllers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
	"github.com/spectrocloud/maas-client-go/maasclient"
)

// probeTimeout bounds a single reachability probe. MAAS answers in a couple of
// seconds when LXD is up and fails fast when the port is unreachable.
const probeTimeout = 10 * time.Second

// bmcProbeTimeout is the default bound for a power query. MAAS answers in 2-3s
// on the healthy path. With a dead BMC it retries for about 35s and answers 504
// after 60s, so the timeout firing is itself the "BMC did not answer" signal
// (errBMCNoAnswer). The evaluated host's own query uses the shorter
// maintenance.OutOfServiceHostOwnBMCTimeout so the peer checks fit the budget.
const bmcProbeTimeout = 30 * time.Second

// lxdReachable asks MAAS to refresh the vm-host, which requires it to talk to
// that host's LXD REST API. A 2xx proves the API is reachable; a configured
// unavailable status (default 500/503) proves it is not; a timeout or a failure
// to reach MAAS proves nothing.
//
// This replaces reading cached machine power states for the out-of-service host LXD
// signal: MAAS reports the last value it saw, so a stopped or unreachable LXD
// does not change power_state at all.
func (r *HMCMaintenanceReconciler) lxdReachable(ctx context.Context, namespace, systemID string, timeout time.Duration, unavailable []int) (bool, error) {
	if r.lxdProbe != nil {
		return r.lxdProbe(ctx, namespace, systemID)
	}
	client, err := r.probeClient(namespace)
	if err != nil {
		return false, err
	}

	if timeout <= 0 {
		timeout = probeTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// The vm-host API is keyed by the pod's numeric id, not by the host machine's
	// system id. Resolve it first; a host without a vm-host record has no LXD API
	// to be unreachable, which must not produce an out-of-service verdict.
	vmHost, err := findVMHostForMachine(ctx, client, systemID)
	if err != nil {
		return false, err
	}
	if vmHost == nil {
		return true, nil
	}

	if _, err := vmHost.Refresh(ctx); err != nil {
		status, ok := maasclient.HTTPStatus(err)
		switch {
		case ok && status == http.StatusNotFound:
			// No vm-host record for this machine, so there is no LXD API to be
			// unreachable. Do not turn that into an out-of-service verdict.
			return true, nil
		case ok && statusIn(unavailable, status):
			return false, nil
		case ok:
			// Anything else, notably a gateway 502/504, proves nothing about the host.
			return false, fmt.Errorf("vm-host refresh returned %d", status)
		case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
			// No answer is unknown, not evidence that LXD is unreachable. A timeout
			// is told apart from a connection failure: MAAS holds the refresh open
			// while it contacts the host, so a hanging host LXD times out with MAAS up.
			return false, fmt.Errorf("vm-host refresh timed out after %s (MAAS or the host's LXD did not answer in time): %w", timeout, err)
		default:
			return false, fmt.Errorf("MAAS unreachable while refreshing vm-host: %w", err)
		}
	}
	return true, nil
}

// probeClient builds a MAAS client from the namespace's CAPMAAS credentials. It
// uses the same transport as every other MAAS call, so an https MAAS with a
// private CA works here too.
func (r *HMCMaintenanceReconciler) probeClient(namespace string) (maasclient.ClientSetInterface, error) {
	endpoint, apiKey, err := maintenance.GetMAASCredentials(r.Client, namespace)
	if err != nil {
		return nil, fmt.Errorf("read MAAS credentials: %w", err)
	}
	return maasclient.NewAuthenticatedClientSet(strings.TrimRight(endpoint, "/"), apiKey), nil
}

// findVMHostForMachine returns the vm-host whose backing machine is
// hostSystemID, or nil when the machine is not a vm-host.
func findVMHostForMachine(ctx context.Context, client maasclient.ClientSetInterface, hostSystemID string) (maasclient.VMHost, error) {
	hosts, err := client.VMHosts().List(ctx, nil)
	if err != nil {
		if status, ok := maasclient.HTTPStatus(err); ok {
			if status == http.StatusNotFound {
				return nil, nil
			}
			return nil, fmt.Errorf("listing vm-hosts returned %d", status)
		}
		return nil, fmt.Errorf("MAAS unreachable while listing vm-hosts: %w", err)
	}
	for _, h := range hosts {
		if h.HostSystemID() == hostSystemID {
			return h, nil
		}
	}
	return nil, nil
}

// bmcState is the outcome of asking a host's power controller for its state.
type bmcState int

const (
	// bmcUnknown means nothing was proven: timeout, MAAS unreachable, bad reply.
	bmcUnknown bmcState = iota
	// bmcOn means the power controller answered "on": the hardware is alive.
	bmcOn
	// bmcOff means the power controller answered "off": the host is not running.
	// That is out-of-service host evidence, and because the power controller answered, the
	// management path itself is healthy.
	bmcOff
	// bmcUnreachable means MAAS reported that the power query failed.
	bmcUnreachable
)

func (s bmcState) String() string {
	switch s {
	case bmcOn:
		return "on"
	case bmcOff:
		return "off"
	case bmcUnreachable:
		return "unreachable"
	default:
		return "unknown"
	}
}

// errBMCNoAnswer marks a power query MAAS could not finish: our own timeout
// fired, or MAAS gave up with 504. MAAS 3.6 retries an IPMI timeout for about
// 35s and answers 504 only after 60s, so a dead BMC or a host without power
// always ends here, never in a 500/503. bmcState still returns it as unknown:
// only the host's own query reads it as an unreachable BMC, and that verdict
// still needs another host's BMC to answer (the BMC guard). A peer that does not
// answer stays unknown.
var errBMCNoAnswer = errors.New("BMC did not answer")

// bmcState asks MAAS for the host's live power state, which requires it to reach
// the host's power controller (IPMI/Redfish). This is an out-of-band path: it
// stays answerable, on standby power, while the host's OS and LXD are down.
//
// The reply state decides what it proves: "on" means the hardware is alive,
// "off" means the host is not running, a 5xx means the power query failed, and a
// transport failure to MAAS proves nothing about the host.
func (r *HMCMaintenanceReconciler) bmcState(ctx context.Context, namespace, systemID string, timeout time.Duration, unavailable []int) (bmcState, error) {
	if r.bmcProbe != nil {
		return r.bmcProbe(ctx, namespace, systemID)
	}
	client, err := r.probeClient(namespace)
	if err != nil {
		return bmcUnknown, err
	}

	if timeout <= 0 {
		timeout = bmcProbeTimeout
	}
	parent := ctx
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// GET .../op-query_power_state is the read-only form verified against MAAS
	// 3.6: 200 {"state":"on"} in 2-3s, 5xx when the power controller fails.
	state, err := client.Machines().Machine(systemID).QueryPowerState(ctx)
	if err != nil {
		status, ok := maasclient.HTTPStatus(err)
		switch {
		case ok && statusIn(unavailable, status):
			// MAAS asked the power controller and it did not answer.
			return bmcUnreachable, nil
		case ok && status == http.StatusNotFound:
			return bmcUnknown, fmt.Errorf("machine %s not found in MAAS", systemID)
		case ok && status == http.StatusGatewayTimeout:
			return bmcUnknown, fmt.Errorf("%w: power query returned 504", errBMCNoAnswer)
		case ok:
			// Notably a gateway 502/504: unknown, not evidence against the host.
			return bmcUnknown, fmt.Errorf("power query returned %d", status)
		case parent.Err() == nil && errors.Is(err, context.DeadlineExceeded):
			// Our own timeout fired while the caller's budget had time left: MAAS
			// was still waiting on the power controller.
			return bmcUnknown, fmt.Errorf("%w within %s: %v", errBMCNoAnswer, timeout, err)
		default:
			// A transport failure, a spent caller budget or a reply without a state.
			return bmcUnknown, fmt.Errorf("power query: %w", err)
		}
	}
	switch strings.ToLower(state) {
	case "on":
		return bmcOn, nil
	case "off":
		return bmcOff, nil
	default:
		return bmcUnknown, fmt.Errorf("unexpected power state %q", state)
	}
}

// statusIn reports whether code is one of the configured "unreachable" statuses.
func statusIn(list []int, code int) bool {
	for _, s := range list {
		if s == code {
			return true
		}
	}
	return false
}
