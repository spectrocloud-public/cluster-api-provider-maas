package controllers

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

// verdictRow is one line of the decision table: the gate configuration and the
// expected outcome. Every row runs the real evaluateDeadHost.
type verdictRow struct {
	name string

	node       string // "dead", "healthy", "missing"
	lxdEnabled bool
	lxdProbe   bool // probe reachable?
	lxdCached  string
	bmcEnabled bool
	powerType  string
	whenNA     string
	bmc        bmcState
	bmcOnState string
	bmcUnknown bool
	offSamples int
	priorOff   bool
	rackOn     bool
	rackPeers  int
	rackMin    int
	bmcGuardOn bool
	bmcPeers   int
	enabled    bool
	minSamples int

	wantDead    bool
	wantPending bool
	wantOutcome string
}

func TestDeadHostDecisionTable(t *testing.T) {
	base := verdictRow{
		node: "dead", lxdEnabled: true, lxdProbe: false, lxdCached: "on",
		bmcEnabled: true, powerType: "ipmi", whenNA: "require-off-path",
		bmc: bmcOff, offSamples: 1, rackOn: true, rackPeers: 1, rackMin: 1,
		bmcGuardOn: true, bmcPeers: 1, enabled: true, minSamples: 1,
	}
	rows := []verdictRow{
		func() verdictRow {
			r := base
			r.name = "all gates pass, bmc off"
			r.wantDead = true
			r.wantOutcome = "publish"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "node healthy clears"
			r.node = "healthy"
			r.wantOutcome = "clear: node healthy"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "node missing holds the verdict"
			r.node = "missing"
			r.wantPending = true
			r.wantOutcome = "pending: node condition missing"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "lxd reachable clears"
			r.lxdProbe = true
			r.wantOutcome = "clear: LXD reachable"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "lxd disabled publishes on the rest"
			r.lxdEnabled = false
			r.wantDead = true
			r.wantOutcome = "publish"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "bmc on holds by default"
			r.bmc = bmcOn
			r.wantPending = true
			r.wantOutcome = "pending: BMC reports on (unknown)"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "bmc on trusted as alive clears"
			r.bmc = bmcOn
			r.bmcOnState = "alive"
			r.wantOutcome = "clear: BMC reports on"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "bmc unreachable, guard met"
			r.bmc = bmcUnreachable
			r.wantDead = true
			r.wantOutcome = "publish"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "bmc unreachable, guard unmet"
			r.bmc = bmcUnreachable
			r.bmcPeers = 0
			r.wantOutcome = "clear: BMC guard not met"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "bmc unreachable, guard disabled"
			r.bmc = bmcUnreachable
			r.bmcGuardOn = false
			r.wantDead = true
			r.wantOutcome = "publish"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "bmc unknown pends"
			r.bmcUnknown = true
			r.wantPending = true
			r.wantOutcome = "pending: BMC unknown"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "untrusted power type withholds"
			r.powerType = "manual"
			r.wantOutcome = "clear: BMC not available"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "untrusted power type skipped"
			r.powerType = "manual"
			r.whenNA = "skip"
			r.wantDead = true
			r.wantOutcome = "publish"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "off samples short pends"
			r.offSamples = 2
			r.wantPending = true
			r.wantOutcome = "pending: BMC off samples"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "off samples accumulated publishes"
			r.offSamples = 2
			r.priorOff = true
			r.wantDead = true
			r.wantOutcome = "publish"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "grace samples short pends"
			r.minSamples = 2
			r.wantPending = true
			r.wantOutcome = "pending: grace"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "rack guard unmet clears"
			r.rackPeers = 0
			r.wantOutcome = "clear: rack guard not met"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "rack guard disabled publishes"
			r.rackOn = false
			r.rackPeers = 0
			r.wantDead = true
			r.wantOutcome = "publish"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "rack minPeers unmet clears"
			r.rackPeers = 1
			r.rackMin = 2
			r.wantOutcome = "clear: rack guard not met"
			return r
		}(),
		func() verdictRow {
			r := base
			r.name = "enabled false withholds"
			r.enabled = false
			r.wantPending = true
			r.wantOutcome = "would-publish (disabled)"
			return r
		}(),
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			dead, pending, outcome, err := runVerdictRow(t, row)
			// An unknown probe is an error by design; the row still expects pending.
			if err != nil && !(row.bmcUnknown && row.wantPending) {
				t.Fatalf("unexpected error: %v", err)
			}
			if dead != row.wantDead || pending != row.wantPending {
				t.Fatalf("dead=%v pending=%v, want dead=%v pending=%v (outcome=%q)", dead, pending, row.wantDead, row.wantPending, outcome)
			}
			if row.wantOutcome != "" && !strings.Contains(outcome, row.wantOutcome) {
				t.Fatalf("outcome %q does not contain %q", outcome, row.wantOutcome)
			}
		})
	}
}

// runVerdictRow builds the world for one row and runs the evaluator once.
func runVerdictRow(t *testing.T, row verdictRow) (dead, pending bool, outcome string, err error) {
	t.Helper()
	sys := "host"
	old := time.Now().UTC().Add(-2 * time.Minute).Format(time.RFC3339)
	mm := &infrav1beta1.MaasMachine{
		ObjectMeta: metav1.ObjectMeta{Name: "host", Namespace: "ns",
			Annotations: map[string]string{HostDeadSinceAnnotation: old}},
		Spec: infrav1beta1.MaasMachineSpec{SystemID: &sys},
	}
	if row.priorOff {
		mm.Annotations[DeadHostEvaluationAnnotation] = fmt.Sprintf(`{"bmc":"off","bmcOffSamples":%d,"since":%q,"outcome":"pending: BMC off samples"}`, 1, old)
	}
	objects := []*infrav1beta1.MaasMachine{mm}

	vms := map[string][]maintenance.Machine{"host": {{SystemID: "vm1", PowerState: row.lxdCached}}}
	for i := 0; i < row.rackPeers; i++ {
		p := fmt.Sprintf("peer-%d", i)
		peerSys := p
		objects = append(objects, &infrav1beta1.MaasMachine{
			ObjectMeta: metav1.ObjectMeta{Name: p, Namespace: "ns"},
			Spec:       infrav1beta1.MaasMachineSpec{SystemID: &peerSys},
		})
		vms[p] = []maintenance.Machine{{SystemID: p + "-vm", PowerState: "on"}}
	}

	builder := fake.NewClientBuilder().WithScheme(testScheme(t)).WithStatusSubresource(&infrav1beta1.MaasMachine{})
	for _, o := range objects {
		builder = builder.WithObjects(o)
	}
	inv := &fakeInventory{vms: vms}
	tags := &deadPathTags{}
	c := builder.Build()
	r := &HMCMaintenanceReconciler{
		Client: c, Log: logr.Discard(), DeadHostGracePeriod: time.Minute,
		EvacuationTimeout: time.Hour, DeadHostBMCProbe: true,
		newTagService: func(string) (maintenance.TagService, error) { return tags, nil },
	}
	r.deadHostPolicy = func(context.Context, string) (maintenance.DeadHostPolicy, []string) {
		p := maintenance.DefaultDeadHostPolicy()
		p.Enabled = row.enabled
		p.LXD.Enabled = row.lxdEnabled
		if row.lxdEnabled {
			p.LXD.Source = "live"
		} else {
			p.LXD.Source = "cached"
		}
		p.BMC.Enabled = row.bmcEnabled
		p.BMC.WhenNotAvailable = row.whenNA
		if row.bmcOnState != "" {
			p.BMC.OnState = row.bmcOnState
		}
		p.BMC.OffSamples = row.offSamples
		p.Guards.Rack.Enabled = row.rackOn
		p.Guards.Rack.MinPeers = row.rackMin
		p.Guards.BMC.Enabled = row.bmcGuardOn
		p.Grace.MinSamples = row.minSamples
		return p, nil
	}
	inv.hosts = map[string]maintenance.Machine{"host": {SystemID: "host", PowerType: row.powerType}}
	r.lxdProbe = func(context.Context, string, string) (bool, error) { return row.lxdProbe, nil }
	r.bmcProbe = func(_ context.Context, _, sid string) (bmcState, error) {
		if sid != "host" {
			if sid != "" && strings.HasPrefix(sid, "peer-") && row.bmcPeers > 0 {
				return bmcOn, nil
			}
			return bmcUnreachable, nil
		}
		if row.bmcUnknown {
			return bmcUnknown, errors.New("power query failed")
		}
		return row.bmc, nil
	}

	machine := deadNodeMachine()
	switch row.node {
	case "healthy":
		machine = healthyMachine()
	case "missing":
		machine = &clusterv1.Machine{}
	}
	svc := &HostMaintenanceService{client: c, namespace: "ns", tagService: tags, inventoryService: inv}
	dead, pending, _, _, err = r.evaluateDeadHost(context.Background(), mm, machine, svc, "host", logr.Discard())
	outcome = ""
	if raw, ok := mm.Annotations[DeadHostEvaluationAnnotation]; ok {
		outcome = raw
	}
	return dead, pending, outcome, err
}
