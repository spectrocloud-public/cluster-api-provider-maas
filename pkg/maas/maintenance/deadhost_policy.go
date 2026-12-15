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

// DeadHostChecks selects which evidence the verdict requires. All checks default
// to on; the node gate is always on and is not configurable.
type DeadHostChecks struct {
	LXD     bool
	BMC     bool
	PeerLXD bool // cross-check LXD against another host
	PeerBMC bool // cross-check an unreachable BMC against another host
}

// DeadHostPolicy is the complete configuration for the dead-host verdict.
type DeadHostPolicy struct {
	DryRun            bool // true = observe only, publish nothing
	GracePeriod       time.Duration
	Checks            DeadHostChecks
	LXDSource         string // "cached" or "live"
	TrustBmcPowerOn   bool   // is a BMC "on" proof the host is alive?
	TrustedPowerTypes []string
	ComparePeersIn    string // "any", "zone" or "pool"
}

// DefaultDeadHostPolicy returns conservative defaults for an unknown MAAS.
func DefaultDeadHostPolicy() DeadHostPolicy {
	return DeadHostPolicy{
		DryRun:            false,
		GracePeriod:       10 * time.Minute,
		Checks:            DeadHostChecks{LXD: true, BMC: true, PeerLXD: true, PeerBMC: true},
		LXDSource:         "cached",
		TrustBmcPowerOn:   false,
		TrustedPowerTypes: []string{"ipmi", "redfish"},
		ComparePeersIn:    "pool",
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
	getStrings := func(path string, dst *[]string) {
		if v, ok := lookupPath(doc, path); ok {
			list, ok := v.([]any)
			if !ok {
				warns = append(warns, path+": expected list of strings")
				return
			}
			out := make([]string, 0, len(list))
			for _, item := range list {
				s, ok := item.(string)
				if !ok || strings.TrimSpace(s) == "" {
					warns = append(warns, path+": expected list of non-empty strings")
					return
				}
				out = append(out, s)
			}
			*dst = out
		}
	}

	getBool("dryRun", &p.DryRun)
	getDuration("gracePeriod", &p.GracePeriod)
	getBool("checks.lxd", &p.Checks.LXD)
	getBool("checks.bmc", &p.Checks.BMC)
	getBool("checks.peerLxd", &p.Checks.PeerLXD)
	getBool("checks.peerBmc", &p.Checks.PeerBMC)
	getString("lxdSource", &p.LXDSource)
	getBool("trustBmcPowerOn", &p.TrustBmcPowerOn)
	getStrings("trustedPowerTypes", &p.TrustedPowerTypes)
	getString("comparePeersIn", &p.ComparePeersIn)

	warns = append(warns, unknownDeadHostPolicyFields(doc)...)
	warns = append(warns, validateDeadHostPolicy(&p, DefaultDeadHostPolicy())...)
	sort.Strings(warns)
	return p, warns
}

func validateDeadHostPolicy(p *DeadHostPolicy, def DeadHostPolicy) []string {
	var w []string
	if p.LXDSource != "live" && p.LXDSource != "cached" {
		w = append(w, fmt.Sprintf("lxdSource: %q is not one of [live cached]", p.LXDSource))
		p.LXDSource = def.LXDSource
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
		"dryRun": {}, "gracePeriod": {}, "lxdSource": {}, "trustBmcPowerOn": {},
		"trustedPowerTypes": {}, "comparePeersIn": {},
		"checks.lxd": {}, "checks.bmc": {}, "checks.peerLxd": {}, "checks.peerBmc": {},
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
