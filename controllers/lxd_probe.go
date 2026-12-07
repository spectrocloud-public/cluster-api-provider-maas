package controllers

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/spectrocloud/cluster-api-provider-maas/pkg/maas/maintenance"
)

// probeTimeout bounds a single reachability probe. MAAS answers in a couple of
// seconds when LXD is up and fails fast when the port is unreachable.
const probeTimeout = 10 * time.Second

// lxdReachable asks MAAS to refresh the vm-host, which requires it to talk to
// that host's LXD REST API. A 2xx proves the API is reachable; a 5xx, timeout or
// connection failure proves it is not.
//
// This replaces reading cached machine power states for the dead-host LXD
// signal: MAAS reports the last value it saw, so a stopped or unreachable LXD
// does not change power_state at all.
func (r *HMCMaintenanceReconciler) lxdReachable(ctx context.Context, namespace, systemID string) (bool, error) {
	if r.lxdProbe != nil {
		return r.lxdProbe(ctx, namespace, systemID)
	}
	endpoint, apiKey, err := maintenance.GetMAASCredentials(r.Client, namespace)
	if err != nil {
		return false, fmt.Errorf("read MAAS credentials: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()

	u := strings.TrimRight(endpoint, "/") + "/api/2.0/vm-hosts/" + url.PathEscape(systemID) + "/"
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

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		// Timeout or connection failure: MAAS could not reach the LXD API.
		return false, nil
	}
	defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return true, nil
	case resp.StatusCode == http.StatusNotFound:
		// No vm-host record for this machine, so there is no LXD API to be
		// unreachable. Do not turn that into a dead verdict.
		return true, nil
	case resp.StatusCode >= 500:
		return false, nil
	default:
		return false, fmt.Errorf("vm-host refresh returned %s", resp.Status)
	}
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
	key := percentEncode(secret) + "&"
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
