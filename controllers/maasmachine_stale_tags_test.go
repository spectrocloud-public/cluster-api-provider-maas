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
	skip := staleTagExemptions(mmWith(nil))
	if len(skip) != 0 {
		t.Fatalf("expected no exemptions on a clean host, got %v", skip)
	}
}

// An out-of-service host verdict owns host-out-of-service plus the maintenance and noschedule tags
// that accompany it. Stripping any of them would undo the verdict.
func TestStaleTagExemptionsOutOfServiceHostKeepsItsTags(t *testing.T) {
	skip := staleTagExemptions(mmWith(map[string]string{HostOutOfServiceAnnotation: "op-out-of-service-1"}))
	for _, tag := range []string{
		maintenance.TagHostOutOfService,
		maintenance.TagHostMaintenance,
		maintenance.TagHostNoSchedule,
	} {
		if !skip[tag] {
			t.Errorf("out-of-service host must keep %s", tag)
		}
	}
	if skip[maintenance.TagVMControlPlane] {
		t.Error("wlc-cp is not owned by an out-of-service host verdict")
	}
}

// The early-unhealthy signal owns only noschedule, and only once HMC added it.
// It must not protect host-out-of-service, or a stale out-of-service tag would survive on a merely
// unhealthy host.
func TestStaleTagExemptionsUnhealthyOwnsOnlyNoSchedule(t *testing.T) {
	skip := staleTagExemptions(mmWith(map[string]string{NoScheduleUnhealthyOwnedAnnotation: "true"}))
	if !skip[maintenance.TagHostNoSchedule] {
		t.Error("unhealthy host must keep noschedule")
	}
	if skip[maintenance.TagHostOutOfService] {
		t.Error("unhealthy is not out of service; host-out-of-service must still be cleanable")
	}
	if skip[maintenance.TagHostMaintenance] {
		t.Error("unhealthy alone does not own the maintenance tag")
	}
}

// A leftover operation tag from a previous occupant owns nothing: cleanup runs
// only while the owner Machine is not deleting, and removes the op tag itself.
func TestStaleTagExemptionsOpTagIsNotOwnership(t *testing.T) {
	skip := staleTagExemptions(mmWith(nil))
	if skip[maintenance.TagHostMaintenance] || skip[maintenance.TagHostNoSchedule] {
		t.Fatalf("a leftover op tag must not keep maintenance or noschedule, got %v", skip)
	}
}

// The observation clock alone is not ownership: it starts before HMC adds the
// tag, so a previous occupant's noschedule would otherwise survive.
func TestStaleTagExemptionsObservationClockIsNotOwnership(t *testing.T) {
	skip := staleTagExemptions(mmWith(map[string]string{NoScheduleUnhealthyAnnotation: "2026-12-16T00:00:00Z"}))
	if skip[maintenance.TagHostNoSchedule] {
		t.Fatal("noschedule without the owned marker must be cleanable")
	}
}

// Regression for the reported finding: a healthy Deployed host carrying only
// noschedule, with HMC's ownership marker set, must not have it stripped.
func TestStaleTagExemptionsDoesNotStripOwnedNoSchedule(t *testing.T) {
	mm := mmWith(map[string]string{
		NoScheduleUnhealthyAnnotation:      "2026-12-16T00:00:00Z",
		NoScheduleUnhealthyOwnedAnnotation: "true",
	})
	skip := staleTagExemptions(mm)
	if !skip[maintenance.TagHostNoSchedule] {
		t.Fatal("owned noschedule was treated as stale; this is the reported defect")
	}
}

func TestStaleTagExemptionsNilMachine(t *testing.T) {
	if got := staleTagExemptions(nil); len(got) != 0 {
		t.Fatalf("nil machine should exempt nothing, got %v", got)
	}
}
