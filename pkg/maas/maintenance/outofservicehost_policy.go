package maintenance

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

// OutOfServiceHostPolicyConfigMap holds the optional out-of-service host verdict policy. Every field
// is optional; an omitted or invalid field falls back to its built-in default.
const (
	OutOfServiceHostPolicyConfigMap = "capmaas-out-of-service-host-policy"
	OutOfServiceHostPolicyDataKey   = "policy"
)

// Values that are fixed rather than configured: they describe controller cadence
// and probe mechanics, not what the verdict trusts.
const (
	// OutOfServiceHostGraceFloor is the shortest grace period the policy accepts, so a
	// configuration mistake cannot make the verdict fire on a signal flap.
	OutOfServiceHostGraceFloor = 5 * time.Minute

	OutOfServiceHostCheckInterval = 30 * time.Second
	OutOfServiceHostMinSamples    = 3
	OutOfServiceHostLXDTimeout    = 10 * time.Second
	OutOfServiceHostBMCTimeout    = 30 * time.Second
	// OutOfServiceHostOwnBMCTimeout bounds the query to the evaluated host's own
	// BMC. A healthy BMC answers in 2-3s, and MAAS keeps retrying a dead one for
	// ~35s before it gives up, so 15s already means "did not answer". It leaves
	// room in the probe budget for the peer checks that must follow: with 30s, a
	// slow LXD refresh plus the BMC timeout left the peers too little time and
	// every pass ended "pending: BMC guard unknown".
	OutOfServiceHostOwnBMCTimeout = 15 * time.Second
	OutOfServiceHostBMCOffSamples = 3
	OutOfServiceHostGuardMinPeers = 1
	OutOfServiceHostGuardMaxPeers = 3
	OutOfServiceHostGuardCacheTTL = time.Minute
	// OutOfServiceHostProbeBudget caps the MAAS probe time of one evaluation
	// pass. HMC runs one host at a time, so without a cap a multi-host outage
	// (host BMC, peer BMCs, peer LXDs, each up to its own timeout) would hold
	// graceful maintenance of healthy hosts for minutes. A pass that runs out is
	// unknown: it stays pending, keeps its grace clock and retries next interval.
	OutOfServiceHostProbeBudget = 45 * time.Second
)

// OutOfServiceHostUnavailableHTTPStatuses are the MAAS responses read as "unreachable";
// anything else is unknown.
var OutOfServiceHostUnavailableHTTPStatuses = []int{500, 503}

// LXD operations the verdict can use to observe a host's LXD.
const (
	// LXDCheckVMPowerState reads the power states MAAS stores for the host's VMs.
	// It never contacts the host, but MAAS does not refresh those states while
	// the host is unreachable.
	LXDCheckVMPowerState = "vmPowerState"
	// LXDCheckRefreshHost asks MAAS to refresh the vm-host, which contacts the
	// host's LXD API. It also runs MAAS's registration sync for that host.
	LXDCheckRefreshHost = "refreshHost"
)

// OutOfServiceHostQueryablePowerTypes are the MAAS power drivers that implement a power
// query, from the MAAS power-driver reference. A host on any other driver (for
// example manual or webhook) has no BMC evidence: its BMC check is skipped, never
// read as an unreachable BMC.
var OutOfServiceHostQueryablePowerTypes = []string{
	"ipmi", "redfish", "amt", "virsh", "vmware", "ucsm", "mscm", "hmc", "nova", "rsd", "sm15k",
}

// OutOfServiceHostLXDCheck configures the LXD evidence. The node gate is always on and
// is not configurable.
type OutOfServiceHostLXDCheck struct {
	// Enable requires the host's LXD to be unreachable.
	Enable bool
	// PeerLXD requires another host's LXD to answer, so a site-wide LXD outage
	// is not read as one host being down.
	PeerLXD bool
	// HealthCheckMethod is LXDCheckVMPowerState or LXDCheckRefreshHost.
	HealthCheckMethod string
}

// OutOfServiceHostBMCCheck configures the BMC evidence: "on" means alive and clears the
// verdict, "off" is evidence the host is down, and an unreachable BMC counts only when
// another host's BMC answers.
type OutOfServiceHostBMCCheck struct {
	Enable bool
}

// OutOfServiceHostPolicy is the complete configuration for the out-of-service host verdict.
type OutOfServiceHostPolicy struct {
	DryRun      bool // true = observe only, publish nothing
	GracePeriod time.Duration
	LXD         OutOfServiceHostLXDCheck
	BMC         OutOfServiceHostBMCCheck
	// ComparePeersIn scopes the peer hosts used by both the peer LXD check and
	// the peer BMC check: "any", "zone" or "pool".
	ComparePeersIn string
}

// DefaultOutOfServiceHostPolicy returns conservative defaults for an unknown MAAS.
func DefaultOutOfServiceHostPolicy() OutOfServiceHostPolicy {
	return OutOfServiceHostPolicy{
		DryRun:         false,
		GracePeriod:    10 * time.Minute,
		LXD:            OutOfServiceHostLXDCheck{Enable: true, PeerLXD: true, HealthCheckMethod: LXDCheckVMPowerState},
		BMC:            OutOfServiceHostBMCCheck{Enable: true},
		ComparePeersIn: "pool",
	}
}

// LoadOutOfServiceHostPolicy reads the policy ConfigMap for a namespace. A missing ConfigMap
// means defaults; an unreadable or invalid one also means defaults, with warnings.
func LoadOutOfServiceHostPolicy(ctx context.Context, c client.Client, namespace string) (OutOfServiceHostPolicy, []string) {
	def := DefaultOutOfServiceHostPolicy()
	if c == nil || namespace == "" {
		return def, nil
	}
	cm := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: namespace, Name: OutOfServiceHostPolicyConfigMap}
	if err := c.Get(ctx, key, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return def, nil
		}
		return def, []string{fmt.Sprintf("read %s/%s: %v", namespace, OutOfServiceHostPolicyConfigMap, err)}
	}
	raw := strings.TrimSpace(cm.Data[OutOfServiceHostPolicyDataKey])
	if raw == "" {
		return def, nil
	}
	return ParseOutOfServiceHostPolicy([]byte(raw))
}

// ParseOutOfServiceHostPolicy merges a YAML document onto the defaults. Invalid or unknown
// fields keep their default and are reported, except dryRun: an invalid dryRun,
// or a document that does not parse, is a dry run, because the operator may have
// meant one and a live verdict cannot be taken back.
func ParseOutOfServiceHostPolicy(raw []byte) (OutOfServiceHostPolicy, []string) {
	p := DefaultOutOfServiceHostPolicy()
	doc := map[string]any{}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		p.DryRun = true
		return p, []string{fmt.Sprintf("%s: %v; using a dry run until it is fixed", OutOfServiceHostPolicyDataKey, err)}
	}
	var warns []string
	getBool := func(path string, dst *bool) {
		if v, ok := lookupPath(doc, path); ok {
			if b, ok := v.(bool); ok {
				*dst = b
			} else {
				warns = append(warns, path+": expected boolean")
			}
		}
	}
	getString := func(path string, dst *string) {
		if v, ok := lookupPath(doc, path); ok {
			if s, ok := v.(string); ok {
				*dst = s
			} else {
				warns = append(warns, path+": expected string")
			}
		}
	}
	getDuration := func(path string, dst *time.Duration) {
		if v, ok := lookupPath(doc, path); ok {
			s, ok := v.(string)
			if !ok {
				warns = append(warns, path+": expected duration")
				return
			}
			d, err := time.ParseDuration(s)
			if err != nil || d <= 0 {
				warns = append(warns, path+": invalid duration "+s)
				return
			}
			*dst = d
		}
	}
	if v, ok := lookupPath(doc, "dryRun"); ok {
		if b, isBool := v.(bool); isBool {
			p.DryRun = b
		} else {
			p.DryRun = true
			warns = append(warns, fmt.Sprintf("dryRun: expected boolean, got %v; treated as true (dry run)", v))
		}
	}
	getDuration("gracePeriod", &p.GracePeriod)
	getBool("lxd.enable", &p.LXD.Enable)
	getBool("lxd.peerLxd", &p.LXD.PeerLXD)
	getString("lxd.lxdHealthCheckMethod", &p.LXD.HealthCheckMethod)
	getBool("bmc.enable", &p.BMC.Enable)
	getString("comparePeersIn", &p.ComparePeersIn)

	warns = append(warns, unknownOutOfServiceHostPolicyFields(doc)...)
	warns = append(warns, validateOutOfServiceHostPolicy(&p, DefaultOutOfServiceHostPolicy())...)
	sort.Strings(warns)
	return p, warns
}

func validateOutOfServiceHostPolicy(p *OutOfServiceHostPolicy, def OutOfServiceHostPolicy) []string {
	var w []string
	if m := p.LXD.HealthCheckMethod; m != LXDCheckVMPowerState && m != LXDCheckRefreshHost {
		w = append(w, fmt.Sprintf("lxd.lxdHealthCheckMethod: %q is not one of [%s %s]", m, LXDCheckVMPowerState, LXDCheckRefreshHost))
		p.LXD.HealthCheckMethod = def.LXD.HealthCheckMethod
	}
	if p.ComparePeersIn != "any" && p.ComparePeersIn != "zone" && p.ComparePeersIn != "pool" {
		w = append(w, fmt.Sprintf("comparePeersIn: %q is not one of [any zone pool]", p.ComparePeersIn))
		p.ComparePeersIn = def.ComparePeersIn
	}
	// A floor rather than a reset: the period may be tuned, but not below the point
	// where one signal flap could publish a verdict.
	if p.GracePeriod < OutOfServiceHostGraceFloor {
		w = append(w, fmt.Sprintf("gracePeriod: clamped to the %s floor", OutOfServiceHostGraceFloor))
		p.GracePeriod = OutOfServiceHostGraceFloor
	}
	return w
}

// unknownOutOfServiceHostPolicyFields reports keys the policy does not understand, so a
// typo or a key from an older schema is visible instead of silently ignored.
func unknownOutOfServiceHostPolicyFields(doc map[string]any) []string {
	allowed := map[string]struct{}{
		"dryRun": {}, "gracePeriod": {}, "comparePeersIn": {},
		"lxd.enable": {}, "lxd.peerLxd": {}, "lxd.lxdHealthCheckMethod": {},
		"bmc.enable": {},
	}
	var warns []string
	var walk func(prefix string, m map[string]any)
	walk = func(prefix string, m map[string]any) {
		for k, v := range m {
			path := k
			if prefix != "" {
				path = prefix + "." + k
			}
			if child, ok := v.(map[string]any); ok {
				walk(path, child)
				continue
			}
			if _, ok := allowed[path]; !ok {
				warns = append(warns, path+": unknown field")
			}
		}
	}
	walk("", doc)
	return warns
}

func lookupPath(doc map[string]any, path string) (any, bool) {
	var cur any = doc
	for _, part := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		cur, ok = m[part]
		if !ok {
			return nil, false
		}
	}
	return cur, true
}

// QueryablePowerType reports whether a MAAS power driver implements a power query.
func QueryablePowerType(powerType string) bool {
	powerType = strings.ToLower(strings.TrimSpace(powerType))
	for _, t := range OutOfServiceHostQueryablePowerTypes {
		if t == powerType {
			return true
		}
	}
	return false
}
