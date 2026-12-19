package controllers

import (
	"testing"

	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

func TestLiveEvacuationOpID(t *testing.T) {
	op := maintenance.BuildOpTag("op-1")
	for _, tc := range []struct {
		name   string
		tags   []string
		wantOp string
		wantOK bool
	}{
		{name: "all three tags", tags: []string{maintenance.TagHostMaintenance, maintenance.TagHostNoSchedule, op}, wantOp: "op-1", wantOK: true},
		{name: "no op tag", tags: []string{maintenance.TagHostMaintenance, maintenance.TagHostNoSchedule}},
		{name: "no noschedule", tags: []string{maintenance.TagHostMaintenance, op}},
		{name: "out-of-service host", tags: []string{maintenance.TagHostMaintenance, maintenance.TagHostNoSchedule, op, maintenance.TagHostOutOfService}},
		{name: "out-of-service tag first", tags: []string{maintenance.TagHostOutOfService, maintenance.TagHostMaintenance, maintenance.TagHostNoSchedule, op}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotOp, gotOK := liveEvacuationOpID(tc.tags)
			if gotOp != tc.wantOp || gotOK != tc.wantOK {
				t.Fatalf("liveEvacuationOpID(%v) = (%q, %v), want (%q, %v)", tc.tags, gotOp, gotOK, tc.wantOp, tc.wantOK)
			}
		})
	}
}
