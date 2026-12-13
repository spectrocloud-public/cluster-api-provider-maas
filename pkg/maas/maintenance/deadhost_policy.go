package maintenance

import (
	"context"
	"fmt"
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

type DeadHostNodePolicy struct {
	Enabled          bool
	ExcludedReasons  []string
	MissingCondition string // "unhealthy" (current) or "healthy" (safer)
}

type DeadHostLXDPolicy struct {
	Enabled bool
	Source  string // "live" or "cached"
	Timeout time.Duration
}

type DeadHostBMCPolicy struct {
	Enabled           bool
	TrustedPowerTypes []string
	WhenNotAvailable  string // "require-off-path" or "skip"
	Timeout           time.Duration
	OffSamples        int
}

type DeadHostUnreachablePolicy struct {
	HTTPStatuses []int
}

type DeadHostGuardPolicy struct {
	Enabled  bool
	Scope    string // "any", "zone" or "pool"
	MinPeers int
	MaxPeers int
}

type DeadHostGuardsPolicy struct {
	Rack     DeadHostGuardPolicy
	BMC      DeadHostGuardPolicy
	CacheTTL time.Duration
}

type DeadHostGracePolicy struct {
	Period     time.Duration
	MinSamples int
}

// DeadHostPolicy is the complete configuration for the dead-host verdict.
type DeadHostPolicy struct {
	Enabled       bool
	Node          DeadHostNodePolicy
	LXD           DeadHostLXDPolicy
	BMC           DeadHostBMCPolicy
	Unreachable   DeadHostUnreachablePolicy
	Guards        DeadHostGuardsPolicy
	Grace         DeadHostGracePolicy
	CheckInterval time.Duration
}

// DefaultDeadHostPolicy returns conservative defaults for an unknown MAAS.
func DefaultDeadHostPolicy() DeadHostPolicy {
	return DeadHostPolicy{
		Enabled: true,
		Node: DeadHostNodePolicy{
			Enabled:          true,
			ExcludedReasons:  []string{"NodeConnectionDown"},
			MissingCondition: "unhealthy",
		},
		LXD: DeadHostLXDPolicy{Enabled: true, Source: "live", Timeout: 10 * time.Second},
		BMC: DeadHostBMCPolicy{
			Enabled:           true,
			TrustedPowerTypes: []string{"ipmi", "redfish"},
			WhenNotAvailable:  "require-off-path",
			Timeout:           30 * time.Second,
			OffSamples:        3,
		},
		Unreachable: DeadHostUnreachablePolicy{HTTPStatuses: []int{500, 503}},
		Guards: DeadHostGuardsPolicy{
			Rack:     DeadHostGuardPolicy{Enabled: true, Scope: "pool", MinPeers: 1, MaxPeers: 3},
			BMC:      DeadHostGuardPolicy{Enabled: true, Scope: "pool", MinPeers: 1, MaxPeers: 3},
			CacheTTL: time.Minute,
		},
		Grace:         DeadHostGracePolicy{Period: 10 * time.Minute, MinSamples: 3},
		CheckInterval: 30 * time.Second,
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

// ParseDeadHostPolicy merges a YAML document onto the defaults. Invalid fields keep
// their default and are reported; a malformed document returns the defaults.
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
	getInt := func(path string, dst *int) {
		if v, ok := lookupPath(doc, path); ok {
			f, ok := v.(float64)
			if !ok || f != float64(int(f)) {
				warns = append(warns, path+": expected integer")
				return
			}
			*dst = int(f)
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
				if !ok {
					warns = append(warns, path+": expected list of strings")
					return
				}
				out = append(out, s)
			}
			*dst = out
		}
	}
	getInts := func(path string, dst *[]int) {
		if v, ok := lookupPath(doc, path); ok {
			list, ok := v.([]any)
			if !ok {
				warns = append(warns, path+": expected list of integers")
				return
			}
			out := make([]int, 0, len(list))
			for _, item := range list {
				f, ok := item.(float64)
				if !ok || f != float64(int(f)) {
					warns = append(warns, path+": expected list of integers")
					return
				}
				out = append(out, int(f))
			}
			*dst = out
		}
	}

	getBool("enabled", &p.Enabled)
	getBool("node.enabled", &p.Node.Enabled)
	getStrings("node.excludedReasons", &p.Node.ExcludedReasons)
	getString("node.missingCondition", &p.Node.MissingCondition)
	getBool("lxd.enabled", &p.LXD.Enabled)
	getString("lxd.source", &p.LXD.Source)
	getDuration("lxd.timeout", &p.LXD.Timeout)
	getBool("bmc.enabled", &p.BMC.Enabled)
	getStrings("bmc.trustedPowerTypes", &p.BMC.TrustedPowerTypes)
	getString("bmc.whenNotAvailable", &p.BMC.WhenNotAvailable)
	getDuration("bmc.timeout", &p.BMC.Timeout)
	getInt("bmc.offSamples", &p.BMC.OffSamples)
	getInts("unreachable.httpStatuses", &p.Unreachable.HTTPStatuses)
	getBool("guards.rack.enabled", &p.Guards.Rack.Enabled)
	getString("guards.rack.scope", &p.Guards.Rack.Scope)
	getInt("guards.rack.minPeers", &p.Guards.Rack.MinPeers)
	getInt("guards.rack.maxPeers", &p.Guards.Rack.MaxPeers)
	getBool("guards.bmc.enabled", &p.Guards.BMC.Enabled)
	getString("guards.bmc.scope", &p.Guards.BMC.Scope)
	getInt("guards.bmc.minPeers", &p.Guards.BMC.MinPeers)
	getInt("guards.bmc.maxPeers", &p.Guards.BMC.MaxPeers)
	getDuration("guards.cacheTTL", &p.Guards.CacheTTL)
	getDuration("grace.period", &p.Grace.Period)
	getInt("grace.minSamples", &p.Grace.MinSamples)
	getDuration("checkInterval", &p.CheckInterval)

	warns = append(warns, validateDeadHostPolicy(&p, DefaultDeadHostPolicy())...)
	return p, warns
}

func validateDeadHostPolicy(p *DeadHostPolicy, def DeadHostPolicy) []string {
	var w []string
	if p.Node.MissingCondition != "unhealthy" && p.Node.MissingCondition != "healthy" {
		w = append(w, fmt.Sprintf("node.missingCondition: %q is not one of [unhealthy healthy]", p.Node.MissingCondition))
		p.Node.MissingCondition = def.Node.MissingCondition
	}
	if p.LXD.Source != "live" && p.LXD.Source != "cached" {
		w = append(w, fmt.Sprintf("lxd.source: %q is not one of [live cached]", p.LXD.Source))
		p.LXD.Source = def.LXD.Source
	}
	if p.BMC.WhenNotAvailable != "require-off-path" && p.BMC.WhenNotAvailable != "skip" {
		w = append(w, fmt.Sprintf("bmc.whenNotAvailable: %q is not one of [require-off-path skip]", p.BMC.WhenNotAvailable))
		p.BMC.WhenNotAvailable = def.BMC.WhenNotAvailable
	}
	if p.BMC.OffSamples < 1 {
		w = append(w, "bmc.offSamples: must be >= 1")
		p.BMC.OffSamples = def.BMC.OffSamples
	}
	if p.Grace.MinSamples < 1 {
		w = append(w, "grace.minSamples: must be >= 1")
		p.Grace.MinSamples = def.Grace.MinSamples
	}
	for name, g := range map[string]*DeadHostGuardPolicy{"guards.rack": &p.Guards.Rack, "guards.bmc": &p.Guards.BMC} {
		if g.Scope != "any" && g.Scope != "zone" && g.Scope != "pool" {
			w = append(w, fmt.Sprintf("%s.scope: %q is not one of [any zone pool]", name, g.Scope))
			g.Scope = def.Guards.Rack.Scope
		}
		if g.MinPeers < 0 {
			w = append(w, fmt.Sprintf("%s.minPeers: must be >= 0", name))
			g.MinPeers = def.Guards.Rack.MinPeers
		}
		if g.MaxPeers < 1 {
			w = append(w, fmt.Sprintf("%s.maxPeers: must be >= 1", name))
			g.MaxPeers = def.Guards.Rack.MaxPeers
		}
		if g.MinPeers > g.MaxPeers {
			w = append(w, fmt.Sprintf("%s.minPeers must not exceed maxPeers", name))
			g.MinPeers = def.Guards.Rack.MinPeers
		}
	}
	for _, s := range p.Unreachable.HTTPStatuses {
		if s < 100 || s > 599 {
			w = append(w, fmt.Sprintf("unreachable.httpStatuses: %d is not an HTTP status", s))
			p.Unreachable.HTTPStatuses = def.Unreachable.HTTPStatuses
			break
		}
	}
	return w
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
