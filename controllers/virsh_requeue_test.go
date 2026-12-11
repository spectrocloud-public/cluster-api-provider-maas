package controllers

import (
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"github.com/pkg/errors"
	"sigs.k8s.io/cluster-api/util/conditions"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	maasmachine "github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/machine"
	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/virsh"
)

func TestIsWaitingForVirshHost(t *testing.T) {
	g := NewWithT(t)

	// Wrapped as DeployMachine and deployMachine wrap it.
	noHost := errors.Wrapf(
		errors.Wrap(&virsh.NoEligibleHostError{Considered: 2, Reason: "full"}, "virsh: compose failed prior to deploy"),
		"failed to deploy MaasMachine instance")

	g.Expect(isWaitingForVirshHost(noHost)).To(BeTrue())
	g.Expect(isWaitingForVirshHost(maasmachine.ErrVMComposing)).To(BeFalse())
	g.Expect(isWaitingForVirshHost(errors.New("compose failed"))).To(BeFalse())
}

func TestIsVirshVMNotProgressing(t *testing.T) {
	g := NewWithT(t)

	stuck := errors.Wrapf(
		&maasmachine.VMNotProgressingError{SystemID: "vm1", State: "New"},
		"failed to deploy MaasMachine instance")

	g.Expect(isVirshVMNotProgressing(stuck)).To(BeTrue())
	g.Expect(isVirshVMNotProgressing(maasmachine.ErrVMComposing)).To(BeFalse())
	g.Expect(isVirshVMNotProgressing(errors.New("deploy failed"))).To(BeFalse())
}

// Resetting a kept reason to Started before each attempt makes every reconcile write the
// condition twice, and each write re-enqueues the MaasMachine.
func TestKeepsDeployReason(t *testing.T) {
	g := NewWithT(t)

	g.Expect(keepsDeployReason(infrav1beta1.MachineDeployFailedReason)).To(BeTrue())
	g.Expect(keepsDeployReason(infrav1beta1.VirshVMNotProgressingReason)).To(BeTrue())
	g.Expect(keepsDeployReason(infrav1beta1.MachineDeployStartedReason)).To(BeFalse())
	g.Expect(keepsDeployReason("")).To(BeFalse())
}

func TestOrphanDomainIsNotProgressing(t *testing.T) {
	g := NewWithT(t)

	orphan := errors.Wrapf(
		errors.Wrap(&virsh.OrphanDomainError{Host: "kvm1", Hostname: "vm-x"}, "virsh: compose failed prior to deploy"),
		"failed to deploy MaasMachine instance")

	g.Expect(isVirshVMNotProgressing(orphan)).To(BeTrue())
	g.Expect(isVirshComposeError(orphan)).To(BeFalse())
}

// Each failed compose can leak a MAAS volume, so it must not be retried on the controller's
// default backoff, which starts at milliseconds.
func TestIsVirshComposeError(t *testing.T) {
	g := NewWithT(t)

	failed := errors.Wrapf(
		errors.Wrap(&maasmachine.ComposeError{Cause: errors.New("Connection was closed cleanly.")}, "virsh: compose failed prior to deploy"),
		"failed to deploy MaasMachine instance")

	g.Expect(isVirshComposeError(failed)).To(BeTrue())
	g.Expect(isVirshComposeError(errors.New("deploy failed"))).To(BeFalse())
	g.Expect(isVirshComposeError(maasmachine.ErrVMComposing)).To(BeFalse())
}

func TestVirshDeployRetry(t *testing.T) {
	wrap := func(err error) error {
		return errors.Wrapf(errors.Wrap(err, "virsh: compose failed prior to deploy"), "failed to deploy MaasMachine instance")
	}
	for name, tc := range map[string]struct {
		err    error
		ok     bool
		after  time.Duration
		reason string
	}{
		"compose failure retries every minute": {wrap(&maasmachine.ComposeError{Cause: errors.New("Connection was closed cleanly.")}), true, time.Minute, infrav1beta1.MachineDeployFailedReason},
		"orphan domain is not progressing":     {wrap(&virsh.OrphanDomainError{Host: "kvm1", Hostname: "vm-x"}), true, 5 * time.Minute, infrav1beta1.VirshVMNotProgressingReason},
		"stuck VM is not progressing":          {wrap(&maasmachine.VMNotProgressingError{SystemID: "vm1", State: "New"}), true, 5 * time.Minute, infrav1beta1.VirshVMNotProgressingReason},
		"other errors use the default backoff": {errors.New("deploy failed"), false, 0, ""},
	} {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			mm := &infrav1beta1.MaasMachine{}

			res, ok := virshDeployRetry(mm, tc.err)
			g.Expect(ok).To(Equal(tc.ok))
			g.Expect(res.RequeueAfter).To(Equal(tc.after))
			if tc.ok {
				g.Expect(conditions.GetReason(mm, infrav1beta1.MachineDeployedCondition)).To(Equal(tc.reason))
				g.Expect(conditions.GetMessage(mm, infrav1beta1.MachineDeployedCondition)).To(Equal(tc.err.Error()))
			}
		})
	}
}
