package controllers

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

func mmWith(ann map[string]string) *infrav1beta1.MaasMachine {
	return &infrav1beta1.MaasMachine{ObjectMeta: metav1.ObjectMeta{Annotations: ann}}
}

// A host with no owner markers has nothing exempt: every static maintenance tag
// on it is a leftover from a previous occupant and should be cleaned.
func TestStaleTagExemptionsCleanHostExemptsNothing(t *testing.T) {
	skip := staleTagExemptions(mmWith(nil), []string{"virtual"})
	if len(skip) != 0 {
		t.Fatalf("expected no exemptions on a clean host, got %v", skip)
	}
}

// A dead-host verdict owns host-dead plus the maintenance and noschedule tags
// that accompany it. Stripping any of them would undo the verdict.
func TestStaleTagExemptionsDeadHostKeepsItsTags(t *testing.T) {
	skip := staleTagExemptions(mmWith(map[string]string{HostDeadAnnotation: "op-dead-1"}), nil)
	for _, tag := range []string{
		maintenance.TagHostDead,
		maintenance.TagHostMaintenance,
		maintenance.TagHostNoSchedule,
	} {
		if !skip[tag] {
			t.Errorf("dead host must keep %s", tag)
		}
	}
	if skip[maintenance.TagVMControlPlane] {
		t.Error("wlc-cp is not owned by a dead-host verdict")
	}
}

// The early-unhealthy signal owns only noschedule. It must not protect
// host-dead, or a stale dead tag would survive on a merely unhealthy host.
func TestStaleTagExemptionsUnhealthyOwnsOnlyNoSchedule(t *testing.T) {
	skip := staleTagExemptions(mmWith(map[string]string{NoScheduleUnhealthyAnnotation: "true"}), nil)
	if !skip[maintenance.TagHostNoSchedule] {
		t.Error("unhealthy host must keep noschedule")
	}
	if skip[maintenance.TagHostDead] {
		t.Error("unhealthy is not dead; host-dead must still be cleanable")
	}
	if skip[maintenance.TagHostMaintenance] {
		t.Error("unhealthy alone does not own the maintenance tag")
	}
}

// An in-flight session, identified by its op tag on the host, owns the
// maintenance and noschedule tags for its duration.
func TestStaleTagExemptionsActiveSessionOpTag(t *testing.T) {
	skip := staleTagExemptions(mmWith(nil), []string{maintenance.BuildOpTag("op-42"), "virtual"})
	if !skip[maintenance.TagHostMaintenance] || !skip[maintenance.TagHostNoSchedule] {
		t.Fatalf("an active session must keep maintenance and noschedule, got %v", skip)
	}
	if skip[maintenance.TagHostDead] {
		t.Error("an active session does not own host-dead")
	}
}

// Regression for the reported finding: a healthy Deployed host carrying only
// noschedule, with HMC's ownership marker set, must not have it stripped.
func TestStaleTagExemptionsDoesNotStripOwnedNoSchedule(t *testing.T) {
	mm := mmWith(map[string]string{NoScheduleUnhealthyAnnotation: "true"})
	skip := staleTagExemptions(mm, []string{maintenance.TagHostNoSchedule})
	if !skip[maintenance.TagHostNoSchedule] {
		t.Fatal("owned noschedule was treated as stale; this is the reported defect")
	}
}

func TestStaleTagExemptionsNilMachine(t *testing.T) {
	if got := staleTagExemptions(nil, nil); len(got) != 0 {
		t.Fatalf("nil machine should exempt nothing, got %v", got)
	}
}
