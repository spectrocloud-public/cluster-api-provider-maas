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

// DeadHostPolicyConfigMap holds the optional dead-host verdict policy. Every field
// is optional; an omitted or invalid field falls back to its built-in default.
const (
	DeadHostPolicyConfigMap = "capmaas-dead-host-policy"
	DeadHostPolicyDataKey   = "policy"
)

// Values that are fixed rather than configured: they describe controller cadence
// and probe mechanics, not what the verdict trusts.
const (
	// DeadHostGraceFloor is the shortest grace period the policy accepts, so a
	// configuration mistake cannot make the verdict fire on a signal flap.
	DeadHostGraceFloor = 5 * time.Minute

	DeadHostCheckInterval = 30 * time.Second
	DeadHostMinSamples    = 3
	DeadHostLXDTimeout    = 10 * time.Second
	DeadHostBMCTimeout    = 30 * time.Second
	DeadHostBMCOffSamples = 3
	DeadHostGuardMinPeers = 1
	DeadHostGuardMaxPeers = 3
	DeadHostGuardCacheTTL = time.Minute
)

// DeadHostUnavailableHTTPStatuses are the MAAS responses read as "unreachable";
// anything else is unknown.
var DeadHostUnavailableHTTPStatuses = []int{500, 503}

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

// DeadHostQueryablePowerTypes are the MAAS power drivers that implement a power
// query, from the MAAS power-driver reference. A host on any other driver (for
// example manual or webhook) has no BMC evidence: its BMC check is skipped, never
// read as an unreachable BMC.
var DeadHostQueryablePowerTypes = []string{
	"ipmi", "redfish", "amt", "virsh", "vmware", "ucsm", "mscm", "hmc", "nova", "rsd", "sm15k",
}

// DeadHostLXDCheck configures the LXD evidence. The node gate is always on and
// is not configurable.
type DeadHostLXDCheck struct {
	// Enable requires the host's LXD to be unreachable.
	Enable bool
	// PeerLXD requires another host's LXD to answer, so a site-wide LXD outage
	// is not read as one host's death.
	PeerLXD bool
	// HealthCheckMethod is LXDCheckVMPowerState or LXDCheckRefreshHost.
	HealthCheckMethod string
}

// DeadHostBMCCheck configures the BMC evidence: "on" means alive and clears the
// verdict, "off" is evidence of death, and an unreachable BMC counts only when
// another host's BMC answers.
type DeadHostBMCCheck struct {
	Enable bool
}

// DeadHostPolicy is the complete configuration for the dead-host verdict.
type DeadHostPolicy struct {
	DryRun      bool // true = observe only, publish nothing
	GracePeriod time.Duration
	LXD         DeadHostLXDCheck
	BMC         DeadHostBMCCheck
	// ComparePeersIn scopes the peer hosts used by both the peer LXD check and
	// the peer BMC check: "any", "zone" or "pool".
	ComparePeersIn string
}

// DefaultDeadHostPolicy returns conservative defaults for an unknown MAAS.
func DefaultDeadHostPolicy() DeadHostPolicy {
	return DeadHostPolicy{
		DryRun:         false,
		GracePeriod:    10 * time.Minute,
		LXD:            DeadHostLXDCheck{Enable: true, PeerLXD: true, HealthCheckMethod: LXDCheckVMPowerState},
		BMC:            DeadHostBMCCheck{Enable: true},
		ComparePeersIn: "pool",
	}
}

// LoadDeadHostPolicy reads the policy ConfigMap for a namespace. A missing ConfigMap
// means defaults; an unreadable or invalid one also means defaults, with warnings.
func LoadDeadHostPolicy(ctx context.Context, c client.Client, namespace string) (DeadHostPolicy, []string) {
	def := DefaultDeadHostPolicy()
	if c == nil || namespace == "" {
		return def, nil
	}
	cm := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: namespace, Name: DeadHostPolicyConfigMap}
	if err := c.Get(ctx, key, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return def, nil
		}
		return def, []string{fmt.Sprintf("read %s/%s: %v", namespace, DeadHostPolicyConfigMap, err)}
	}
	raw := strings.TrimSpace(cm.Data[DeadHostPolicyDataKey])
	if raw == "" {
		return def, nil
	}
	return ParseDeadHostPolicy([]byte(raw))
}

// ParseDeadHostPolicy merges a YAML document onto the defaults. Invalid or unknown
// fields keep their default and are reported; a malformed document returns defaults.
func ParseDeadHostPolicy(raw []byte) (DeadHostPolicy, []string) {
	p := DefaultDeadHostPolicy()
	doc := map[string]any{}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return p, []string{fmt.Sprintf("%s: %v", DeadHostPolicyDataKey, err)}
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
	getBool("dryRun", &p.DryRun)
	getDuration("gracePeriod", &p.GracePeriod)
	getBool("lxd.enable", &p.LXD.Enable)
	getBool("lxd.peerLxd", &p.LXD.PeerLXD)
	getString("lxd.lxdHealthCheckMethod", &p.LXD.HealthCheckMethod)
	getBool("bmc.enable", &p.BMC.Enable)
	getString("comparePeersIn", &p.ComparePeersIn)

	warns = append(warns, unknownDeadHostPolicyFields(doc)...)
	warns = append(warns, validateDeadHostPolicy(&p, DefaultDeadHostPolicy())...)
	sort.Strings(warns)
	return p, warns
}

func validateDeadHostPolicy(p *DeadHostPolicy, def DeadHostPolicy) []string {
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
	if p.GracePeriod < DeadHostGraceFloor {
		w = append(w, fmt.Sprintf("gracePeriod: clamped to the %s floor", DeadHostGraceFloor))
		p.GracePeriod = DeadHostGraceFloor
	}
	return w
}

// unknownDeadHostPolicyFields reports keys the policy does not understand, so a
// typo or a key from an older schema is visible instead of silently ignored.
func unknownDeadHostPolicyFields(doc map[string]any) []string {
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
	for _, t := range DeadHostQueryablePowerTypes {
		if t == powerType {
			return true
		}
	}
	return false
}
