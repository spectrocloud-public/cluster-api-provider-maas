package controllers

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

// probeTimeout bounds a single reachability probe. MAAS answers in a couple of
// seconds when LXD is up and fails fast when the port is unreachable.
const probeTimeout = 10 * time.Second

// bmcProbeTimeout bounds a power query. MAAS answers in 2-3s on the healthy
// path but documents a wait of up to 30s while the power controller replies.
const bmcProbeTimeout = 30 * time.Second

// lxdReachable asks MAAS to refresh the vm-host, which requires it to talk to
// that host's LXD REST API. A 2xx proves the API is reachable; a 5xx, timeout or
// connection failure proves it is not.
//
// This replaces reading cached machine power states for the out-of-service host LXD
// signal: MAAS reports the last value it saw, so a stopped or unreachable LXD
// does not change power_state at all.
func (r *HMCMaintenanceReconciler) lxdReachable(ctx context.Context, namespace, systemID string, timeout time.Duration, unavailable []int) (bool, error) {
	if r.lxdProbe != nil {
		return r.lxdProbe(ctx, namespace, systemID)
	}
	endpoint, apiKey, err := maintenance.GetMAASCredentials(r.Client, namespace)
	if err != nil {
		return false, fmt.Errorf("read MAAS credentials: %w", err)
	}

	if timeout <= 0 {
		timeout = probeTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// The vm-host API is keyed by the pod's numeric id, not by the host machine's
	// system id. Resolve it first; a host without a vm-host record has no LXD API
	// to be unreachable, which must not produce an out-of-service verdict.
	podID, isVMHost, err := resolveVMHostPodID(ctx, endpoint, apiKey, systemID)
	if err != nil {
		return false, err
	}
	if !isVMHost {
		return true, nil
	}

	u := strings.TrimRight(endpoint, "/") + "/api/2.0/vm-hosts/" + url.PathEscape(podID) + "/"
	query := url.Values{"op": {"refresh"}}
	header, err := oauth1Header(http.MethodPost, u, query, apiKey)
	if err != nil {
		return false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u+"?"+query.Encode(), nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Authorization", header)
	req.Header.Set("Accept", "application/json")

	resp, err := maasProbeHTTPClient.Do(req)
	if err != nil {
		// No answer is unknown, not evidence that LXD is unreachable. A timeout
		// is told apart from a connection failure: MAAS holds the refresh open
		// while it contacts the host, so a hanging host LXD times out with MAAS up.
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return false, fmt.Errorf("vm-host refresh timed out after %s (MAAS or the host's LXD did not answer in time): %w", timeout, err)
		}
		return false, fmt.Errorf("MAAS unreachable while refreshing vm-host: %w", err)
	}
	defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return true, nil
	case resp.StatusCode == http.StatusNotFound:
		// No vm-host record for this machine, so there is no LXD API to be
		// unreachable. Do not turn that into an out-of-service verdict.
		return true, nil
	case statusIn(unavailable, resp.StatusCode):
		return false, nil
	default:
		// Anything else, notably a gateway 502/504, proves nothing about the host.
		return false, fmt.Errorf("vm-host refresh returned %s", resp.Status)
	}
}

// maasProbeHTTPClient talks to MAAS with the same transport settings as
// maas-client-go (NewAuthenticatedClientSet): certificate verification off and
// the proxy from the environment. http.DefaultClient verifies TLS, so on an
// https MAAS with a private CA every probe failed while the MAAS client worked,
// and the host stayed pending.
var maasProbeHTTPClient = &http.Client{Transport: &http.Transport{
	TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, // #nosec G402 -- matches maas-client-go, see PCP-3389
	Proxy:           http.ProxyFromEnvironment,
}}

// resolveVMHostPodID returns the numeric pod id MAAS keys /vm-hosts/{id}/ by,
// looked up from the backing host machine's system id.
func resolveVMHostPodID(ctx context.Context, endpoint, apiKey, hostSystemID string) (string, bool, error) {
	u := strings.TrimRight(endpoint, "/") + "/api/2.0/vm-hosts/"
	header, err := oauth1Header(http.MethodGet, u, nil, apiKey)
	if err != nil {
		return "", false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", false, err
	}
	req.Header.Set("Authorization", header)
	req.Header.Set("Accept", "application/json")

	resp, err := maasProbeHTTPClient.Do(req)
	if err != nil {
		return "", false, fmt.Errorf("MAAS unreachable while listing vm-hosts: %w", err)
	}
	defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return "", false, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", false, fmt.Errorf("listing vm-hosts returned %s", resp.Status)
	}

	var hosts []struct {
		ID   int `json:"id"`
		Host struct {
			SystemID string `json:"system_id"`
		} `json:"host"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&hosts); err != nil {
		return "", false, fmt.Errorf("decode vm-hosts: %w", err)
	}
	for _, h := range hosts {
		if h.Host.SystemID == hostSystemID {
			return strconv.Itoa(h.ID), true, nil
		}
	}
	return "", false, nil
}

// bmcState is the outcome of asking a host's power controller for its state.
type bmcState int

const (
	// bmcUnknown means nothing was proven: timeout, MAAS unreachable, bad reply.
	bmcUnknown bmcState = iota
	// bmcOn means the power controller answered "on": the hardware is alive.
	bmcOn
	// bmcOff means the power controller answered "off": the host is not running.
	// That is out-of-service host evidence, and because the power controller answered, the
	// management path itself is healthy.
	bmcOff
	// bmcUnreachable means MAAS reported that the power query failed.
	bmcUnreachable
)

func (s bmcState) String() string {
	switch s {
	case bmcOn:
		return "on"
	case bmcOff:
		return "off"
	case bmcUnreachable:
		return "unreachable"
	default:
		return "unknown"
	}
}

// bmcState asks MAAS for the host's live power state, which requires it to reach
// the host's power controller (IPMI/Redfish). This is an out-of-band path: it
// stays answerable, on standby power, while the host's OS and LXD are down.
//
// The reply state decides what it proves: "on" means the hardware is alive,
// "off" means the host is not running, a 5xx means the power query failed, and a
// transport failure to MAAS proves nothing about the host.
func (r *HMCMaintenanceReconciler) bmcState(ctx context.Context, namespace, systemID string, timeout time.Duration, unavailable []int) (bmcState, error) {
	if r.bmcProbe != nil {
		return r.bmcProbe(ctx, namespace, systemID)
	}
	endpoint, apiKey, err := maintenance.GetMAASCredentials(r.Client, namespace)
	if err != nil {
		return bmcUnknown, fmt.Errorf("read MAAS credentials: %w", err)
	}

	if timeout <= 0 {
		timeout = bmcProbeTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// GET .../op-query_power_state is the read-only form verified against MAAS
	// 3.6: 200 {"state":"on"} in 2-3s, 5xx when the power controller fails.
	u := strings.TrimRight(endpoint, "/") + "/api/2.0/machines/" + url.PathEscape(systemID) + "/op-query_power_state"
	header, err := oauth1Header(http.MethodGet, u, nil, apiKey)
	if err != nil {
		return bmcUnknown, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return bmcUnknown, err
	}
	req.Header.Set("Authorization", header)
	req.Header.Set("Accept", "application/json")

	resp, err := maasProbeHTTPClient.Do(req)
	if err != nil {
		return bmcUnknown, fmt.Errorf("MAAS unreachable while querying power state: %w", err)
	}
	defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		var state struct {
			State string `json:"state"`
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&state); err != nil {
			return bmcUnknown, fmt.Errorf("decode power state: %w", err)
		}
		switch strings.ToLower(state.State) {
		case "on":
			return bmcOn, nil
		case "off":
			return bmcOff, nil
		case "":
			return bmcUnknown, fmt.Errorf("power state reply has no state")
		default:
			return bmcUnknown, fmt.Errorf("unexpected power state %q", state.State)
		}
	case statusIn(unavailable, resp.StatusCode):
		// MAAS asked the power controller and it did not answer.
		return bmcUnreachable, nil
	case resp.StatusCode == http.StatusNotFound:
		return bmcUnknown, fmt.Errorf("machine %s not found in MAAS", systemID)
	default:
		// Notably a gateway 502/504: unknown, not evidence against the host.
		return bmcUnknown, fmt.Errorf("power query returned %s", resp.Status)
	}
}

// statusIn reports whether code is one of the configured "unreachable" statuses.
func statusIn(list []int, code int) bool {
	for _, s := range list {
		if s == code {
			return true
		}
	}
	return false
}

// oauth1Header builds the OAuth 1.0a (HMAC-SHA1) header MAAS expects. The MAAS
// API key is "consumer:token:secret".
func oauth1Header(method, rawURL string, query url.Values, apiKey string) (string, error) {
	parts := strings.Split(apiKey, ":")
	if len(parts) != 3 {
		return "", fmt.Errorf("malformed MAAS api key")
	}
	consumerKey, token, secret := parts[0], parts[1], parts[2]

	nonceRaw := make([]byte, 16)
	if _, err := rand.Read(nonceRaw); err != nil {
		return "", err
	}
	params := map[string]string{
		"oauth_consumer_key":     consumerKey,
		"oauth_nonce":            hex.EncodeToString(nonceRaw),
		"oauth_signature_method": "HMAC-SHA1",
		"oauth_timestamp":        fmt.Sprintf("%d", time.Now().Unix()),
		"oauth_token":            token,
		"oauth_version":          "1.0",
	}
	for k, vs := range query {
		if len(vs) > 0 {
			params[k] = vs[0]
		}
	}

	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	pairs := make([]string, 0, len(keys))
	for _, k := range keys {
		pairs = append(pairs, percentEncode(k)+"="+percentEncode(params[k]))
	}

	baseURL := rawURL
	if i := strings.IndexByte(baseURL, '?'); i >= 0 {
		baseURL = baseURL[:i]
	}
	base := strings.ToUpper(method) + "&" + percentEncode(baseURL) + "&" + percentEncode(strings.Join(pairs, "&"))
	// The signing key is consumer_secret&token_secret. MAAS API keys carry no
	// consumer secret, so the key is "&" followed by the token secret.
	key := "&" + percentEncode(secret)
	mac := hmac.New(sha1.New, []byte(key))
	mac.Write([]byte(base))
	params["oauth_signature"] = base64.StdEncoding.EncodeToString(mac.Sum(nil))

	headerKeys := make([]string, 0, len(params))
	for k := range params {
		if strings.HasPrefix(k, "oauth_") {
			headerKeys = append(headerKeys, k)
		}
	}
	sort.Strings(headerKeys)
	fields := make([]string, 0, len(headerKeys))
	for _, k := range headerKeys {
		fields = append(fields, fmt.Sprintf("%s=%q", percentEncode(k), percentEncode(params[k])))
	}
	return "OAuth " + strings.Join(fields, ", "), nil
}

// percentEncode applies RFC 3986 encoding, as OAuth 1.0a requires.
func percentEncode(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9',
			c == '-', c == '.', c == '_', c == '~':
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}
