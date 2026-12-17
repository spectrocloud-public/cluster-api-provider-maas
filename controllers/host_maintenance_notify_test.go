package controllers

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

// Palette shows an event's message but not its reason or object, so a withheld
// verdict must be explained in the message alone and sent once, not every pass.

func countWithheld(events string) int {
	return strings.Count(events, OutOfServiceHostVerdictWithheldEvent)
}

func TestWithheldEventBMCOn(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOn, nil }

	for i := 0; i < 2; i++ {
		if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
			t.Fatal(err)
		}
	}
	events := drainEvents(r)
	if countWithheld(events) != 1 {
		t.Fatalf("want exactly one withheld event across two passes, got:\n%s", events)
	}
	for _, want := range []string{
		"Warning " + OutOfServiceHostVerdictWithheldEvent,
		"host host (MaasMachine mm)",
		`NodeHealthy reason "NodeNotHealthy"`,
		"LXD unreachable",
		"the BMC reports the host powered on",
		"cluster.outOfServiceHostPolicy.bmc.enable: false",
	} {
		if !strings.Contains(events, want) {
			t.Fatalf("event missing %q:\n%s", want, events)
		}
	}
}

func TestWithheldEventBMCGuard(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcUnreachable, nil }

	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	events := drainEvents(r)
	if countWithheld(events) != 1 || !strings.Contains(events, "its BMC is unreachable and no other host's BMC in any pool or zone answered") ||
		!strings.Contains(events, "comparePeersIn: any") {
		t.Fatalf("unexpected events:\n%s", events)
	}
}

func TestWithheldEventPeerLXD(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	r.peerLXDProbe = func(context.Context, string) (bool, error) { return false, nil }

	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	events := drainEvents(r)
	if countWithheld(events) != 1 || !strings.Contains(events, "no other host's LXD in any pool or zone answered") ||
		!strings.Contains(events, "lxd.peerLxd: false") {
		t.Fatalf("unexpected events:\n%s", events)
	}
}

// A dry run reports through the evaluation record only.
func TestWithheldEventNotSentInDryRun(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.outOfServiceHostPolicy = outOfServiceHostPolicyWith(func(p *maintenance.OutOfServiceHostPolicy) {
		p.LXD.HealthCheckMethod = maintenance.LXDCheckRefreshHost
		p.DryRun = true
	})
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOn, nil }

	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	if events := drainEvents(r); countWithheld(events) != 0 {
		t.Fatalf("dry run must not send a withheld event:\n%s", events)
	}
}

// Normal clears (healthy node, reachable LXD) are not notable.
func TestWithheldEventNotSentForNormalClears(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOn, nil }
	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, healthyMachine(), svc, "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return true, nil }
	if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard()); err != nil {
		t.Fatal(err)
	}
	if events := drainEvents(r); countWithheld(events) != 0 {
		t.Fatalf("normal clears must not send a withheld event:\n%s", events)
	}
}

func TestPolicyIgnoredFieldsEvent(t *testing.T) {
	r, svc, mm, _ := bmcVerdictFixture(t)
	r.outOfServiceHostPolicy = func(context.Context, string) (maintenance.OutOfServiceHostPolicy, []string) {
		p := maintenance.DefaultOutOfServiceHostPolicy()
		return p, []string{"checks.bmc: unknown field"}
	}
	r.bmcProbe = func(context.Context, string, string) (bmcState, error) { return bmcOn, nil }

	for i := 0; i < 2; i++ {
		if _, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, healthyMachine(), svc, "host", logr.Discard()); err != nil {
			t.Fatal(err)
		}
	}
	events := drainEvents(r)
	if strings.Count(events, OutOfServiceHostPolicyIgnoredFieldsEvent) != 1 {
		t.Fatalf("want exactly one ignored-fields event across two passes:\n%s", events)
	}
	for _, want := range []string{"cluster.outOfServiceHostPolicy", "ns/" + maintenance.OutOfServiceHostPolicyConfigMap, "ignored: checks.bmc: unknown field"} {
		if !strings.Contains(events, want) {
			t.Fatalf("event missing %q:\n%s", want, events)
		}
	}
}

func TestHostOutOfServiceEventNamesMachine(t *testing.T) {
	r, svc, mm, _ := verdictFixtureWith(t, trustedInventory())
	outOfService, _, _, _, err := r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	if err != nil || !outOfService {
		t.Fatalf("expected a published verdict: outOfService=%v err=%v", outOfService, err)
	}
	events := drainEvents(r)
	if !strings.Contains(events, "Host host (MaasMachine mm) is out of service") {
		t.Fatalf("HostOutOfService event must name the MaasMachine:\n%s", events)
	}
}

// The HostOutOfService evidence names the checks that ran; a disabled check must never
// read as passed.
func TestOutOfServiceHostEvidence(t *testing.T) {
	base := maintenance.DefaultOutOfServiceHostPolicy()
	noLXD := base
	noLXD.LXD.Enable = false
	noPeer := base
	noPeer.LXD.PeerLXD = false
	cases := []struct {
		name      string
		policy    maintenance.OutOfServiceHostPolicy
		probed    bool
		bmc       bool
		bmcEv     string
		held      time.Duration
		want      []string
		mustNotIn []string
	}{
		{name: "refreshHost, BMC off", policy: base, probed: true, bmc: true, bmcEv: "BMC reports off", held: 5*time.Minute + 18*time.Second,
			want: []string{"LXD unreachable", "another host's LXD answered", "BMC reports off", "held for 5m18s"}},
		{name: "BMC disabled", policy: base, probed: true,
			want: []string{"LXD unreachable", "BMC not checked (bmc.enable: false)"}, mustNotIn: []string{"guards ok"}},
		{name: "LXD disabled", policy: noLXD, bmc: true, bmcEv: "BMC reports off",
			want: []string{"LXD check disabled"}, mustNotIn: []string{"LXD unreachable", "power_state"}},
		{name: "peer LXD disabled", policy: noPeer, probed: true,
			want: []string{"peer LXD check disabled"}, mustNotIn: []string{"another host's LXD answered", "rack guard ok"}},
		{name: "vmPowerState", policy: base,
			want: []string{"LXD VMs report power_state=error"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := outOfServiceHostEvidence(tc.policy, tc.probed, tc.bmc, tc.bmcEv, tc.held)
			for _, w := range tc.want {
				if !strings.Contains(got, w) {
					t.Errorf("evidence %q missing %q", got, w)
				}
			}
			for _, n := range tc.mustNotIn {
				if strings.Contains(got, n) {
					t.Errorf("evidence %q must not contain %q", got, n)
				}
			}
		})
	}
}
