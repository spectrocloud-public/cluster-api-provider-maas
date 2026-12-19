package controllers

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// probeReconcilerWithServer builds a reconciler whose MAAS credentials point at a
// test server, so the probes exercise their real HTTP path.
func probeReconcilerWithServer(t *testing.T, handler http.HandlerFunc) (*HMCMaintenanceReconciler, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "capmaas-manager-bootstrap-credentials", Namespace: "ns"},
		Data: map[string][]byte{
			"MAAS_ENDPOINT": []byte(srv.URL),
			"MAAS_API_KEY":  []byte("consumer:token:secret"),
		},
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(sec).Build()
	return &HMCMaintenanceReconciler{Client: c, Log: logr.Discard()}, srv
}

// The vm-host API is keyed by the pod's numeric id; passing the host machine's
// system id makes MAAS answer 500 and would read as an unreachable LXD.
func TestLXDProbeResolvesPodID(t *testing.T) {
	var paths []string
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		paths = append(paths, req.Method+" "+req.URL.Path)
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/vm-hosts/":
			_, _ = w.Write([]byte(`[{"id":1042,"host":{"system_id":"dmeten"}}]`))
		case req.Method == http.MethodPost && req.URL.Path == "/api/2.0/vm-hosts/1042/":
			_, _ = w.Write([]byte(`{}`))
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	})

	reachable, err := r.lxdReachable(context.Background(), "ns", "dmeten", 0, []int{500, 503})
	if err != nil {
		t.Fatalf("lxdReachable: %v", err)
	}
	if !reachable {
		t.Fatal("refresh through the resolved pod id should be reachable")
	}
	for _, p := range paths {
		if strings.Contains(p, "/vm-hosts/dmeten/") {
			t.Fatalf("probe used the machine system id in the vm-host path: %v", paths)
		}
	}
}

// A host without a vm-host record has no LXD API to be unreachable.
func TestLXDProbeNoVMHostIsReachable(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		_, _ = w.Write([]byte(`[]`))
	})
	reachable, err := r.lxdReachable(context.Background(), "ns", "baremetal", 0, []int{500, 503})
	if err != nil || !reachable {
		t.Fatalf("no vm-host must read as reachable: reachable=%v err=%v", reachable, err)
	}
}

func TestLXDProbeServerErrorIsUnreachable(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/api/2.0/vm-hosts/" {
			_, _ = w.Write([]byte(`[{"id":1042,"host":{"system_id":"dmeten"}}]`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	reachable, err := r.lxdReachable(context.Background(), "ns", "dmeten", 0, []int{500, 503})
	if err != nil || reachable {
		t.Fatalf("a 5xx refresh must read as unreachable: reachable=%v err=%v", reachable, err)
	}
}

// MAAS not answering is unknown: it says nothing about the host.
func TestLXDProbeMAASUnreachableIsUnknown(t *testing.T) {
	r, srv := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {})
	srv.Close()
	if _, err := r.lxdReachable(context.Background(), "ns", "dmeten", 0, []int{500, 503}); err == nil {
		t.Fatal("a transport failure to MAAS must not be treated as an unreachable LXD")
	}
}

func TestBMCProbeReachable(t *testing.T) {
	var gotPath, gotMethod string
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		gotPath, gotMethod = req.URL.Path, req.Method
		_, _ = w.Write([]byte(`{"state":"on"}`))
	})
	state, err := r.bmcState(context.Background(), "ns", "dmeten", 0, []int{500, 503})
	if err != nil || state != bmcOn {
		t.Fatalf("expected bmcOn: state=%v err=%v", state, err)
	}
	if gotMethod != http.MethodGet || gotPath != "/api/2.0/machines/dmeten/op-query_power_state" {
		t.Fatalf("unexpected request: %s %s", gotMethod, gotPath)
	}
}

// A host that lost power still has a BMC answering "off" on standby: that is
// out-of-service host evidence, not "host alive".
func TestBMCProbePoweredOff(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		_, _ = w.Write([]byte(`{"state":"off"}`))
	})
	state, err := r.bmcState(context.Background(), "ns", "dmeten", 0, []int{500, 503})
	if err != nil || state != bmcOff {
		t.Fatalf("expected bmcOff: state=%v err=%v", state, err)
	}
}

// MAAS reports a failed power query as a 5xx; that is the out-of-band failure.
func TestBMCProbeServerErrorIsUnreachable(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`ExitError: exit status 1`))
	})
	state, err := r.bmcState(context.Background(), "ns", "dmeten", 0, []int{500, 503})
	if err != nil || state != bmcUnreachable {
		t.Fatalf("a 5xx must read as unreachable: state=%v err=%v", state, err)
	}
}

func TestBMCProbeUnexpectedRepliesAreUnknown(t *testing.T) {
	cases := map[string]http.HandlerFunc{
		"not found": func(w http.ResponseWriter, req *http.Request) { w.WriteHeader(http.StatusNotFound) },
		"no state":  func(w http.ResponseWriter, req *http.Request) { _, _ = w.Write([]byte(`{}`)) },
	}
	for name, h := range cases {
		t.Run(name, func(t *testing.T) {
			r, _ := probeReconcilerWithServer(t, h)
			if _, err := r.bmcState(context.Background(), "ns", "dmeten", 0, []int{500, 503}); err == nil {
				t.Fatal("expected unknown (error)")
			}
		})
	}
}

func TestBMCProbeMAASUnreachableIsUnknown(t *testing.T) {
	r, srv := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {})
	srv.Close()
	if _, err := r.bmcState(context.Background(), "ns", "dmeten", 0, []int{500, 503}); err == nil {
		t.Fatal("a transport failure to MAAS must not read as an unreachable BMC")
	}
}

// A gateway 502 is unknown by default: it says nothing about the host.
func TestLXDProbeGatewayErrorIsUnknownByDefault(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/api/2.0/vm-hosts/" {
			_, _ = w.Write([]byte(`[{"id":1042,"host":{"system_id":"dmeten"}}]`))
			return
		}
		w.WriteHeader(http.StatusBadGateway)
	})
	if _, err := r.lxdReachable(context.Background(), "ns", "dmeten", 0, []int{500, 503}); err == nil {
		t.Fatal("502 must be unknown unless configured as unreachable")
	}
	reachable, err := r.lxdReachable(context.Background(), "ns", "dmeten", 0, []int{500, 502, 503})
	if err != nil || reachable {
		t.Fatalf("502 configured as unreachable must fail the probe: reachable=%v err=%v", reachable, err)
	}
}

func TestBMCProbeGatewayErrorClassification(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	if _, err := r.bmcState(context.Background(), "ns", "dmeten", 0, []int{500, 503}); err == nil {
		t.Fatal("502 must be unknown by default")
	}
	state, err := r.bmcState(context.Background(), "ns", "dmeten", 0, []int{500, 502, 503})
	if err != nil || state != bmcUnreachable {
		t.Fatalf("502 configured as unreachable must be bmcUnreachable: state=%v err=%v", state, err)
	}
}

// A refresh MAAS holds open past the timeout (the host's LXD hanging) is unknown
// and must not be reported as MAAS being unreachable.
func TestLXDProbeRefreshTimeoutIsNotMAASUnreachable(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/api/2.0/vm-hosts/" {
			_, _ = w.Write([]byte(`[{"id":1042,"host":{"system_id":"dmeten"}}]`))
			return
		}
		// Read the form body first: the server notices the client hanging up
		// (and cancels req.Context) only once the body is consumed.
		_, _ = io.Copy(io.Discard, req.Body)
		<-req.Context().Done()
	})
	_, err := r.lxdReachable(context.Background(), "ns", "dmeten", 300*time.Millisecond, []int{500, 503})
	if err == nil {
		t.Fatal("a refresh timeout must be unknown, not a verdict either way")
	}
	if !strings.Contains(err.Error(), "vm-host refresh timed out after 300ms") || strings.Contains(err.Error(), "MAAS unreachable") {
		t.Fatalf("unexpected timeout error: %v", err)
	}
}

// The probes use the MAAS client's TLS settings, so an https MAAS whose
// certificate is not in the system trust store (a private CA) still answers.
func TestLXDProbeAcceptsPrivateCAMAAS(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/vm-hosts/":
			_, _ = w.Write([]byte(`[{"id":7,"host":{"system_id":"dmeten"}}]`))
		case req.Method == http.MethodPost && req.URL.Path == "/api/2.0/vm-hosts/7/":
			_, _ = w.Write([]byte(`{}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "capmaas-manager-bootstrap-credentials", Namespace: "ns"},
		Data:       map[string][]byte{"MAAS_ENDPOINT": []byte(srv.URL), "MAAS_API_KEY": []byte("consumer:token:secret")},
	}
	r := &HMCMaintenanceReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(sec).Build(), Log: logr.Discard()}

	reachable, err := r.lxdReachable(context.Background(), "ns", "dmeten", 0, []int{500, 503})
	if err != nil || !reachable {
		t.Fatalf("an https MAAS with a self-signed certificate must be probed: reachable=%v err=%v", reachable, err)
	}
}

// A dead BMC never gets a 500/503 from MAAS: it retries the power controller
// past our timeout. Our own timeout firing is the "no answer" signal.
func TestBMCProbeOwnTimeoutIsNoAnswer(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		<-req.Context().Done()
	})
	state, err := r.bmcState(context.Background(), "ns", "dmeten", 200*time.Millisecond, []int{500, 503})
	if state != bmcUnknown || !errors.Is(err, errBMCNoAnswer) {
		t.Fatalf("our own timeout must be a no-answer error: state=%v err=%v", state, err)
	}
}

// MAAS gives up on a dead BMC with 504 after 60s.
func TestBMCProbeGatewayTimeoutIsNoAnswer(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusGatewayTimeout)
	})
	state, err := r.bmcState(context.Background(), "ns", "dmeten", 0, []int{500, 503})
	if state != bmcUnknown || !errors.Is(err, errBMCNoAnswer) {
		t.Fatalf("504 must be a no-answer error: state=%v err=%v", state, err)
	}
}

// When the caller's probe budget runs out, nothing is proven about the BMC.
func TestBMCProbeSpentBudgetIsNotNoAnswer(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		<-req.Context().Done()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := r.bmcState(ctx, "ns", "dmeten", 5*time.Second, []int{500, 503})
	if err == nil || errors.Is(err, errBMCNoAnswer) {
		t.Fatalf("a spent caller budget must stay unknown, not no-answer: %v", err)
	}
}

// The LXD refresh keeps treating a gateway 504 as unknown.
func TestLXDProbeGatewayTimeoutStaysUnknown(t *testing.T) {
	r, _ := probeReconcilerWithServer(t, func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/api/2.0/vm-hosts/" {
			_, _ = w.Write([]byte(`[{"id":1042,"host":{"system_id":"dmeten"}}]`))
			return
		}
		w.WriteHeader(http.StatusGatewayTimeout)
	})
	if _, err := r.lxdReachable(context.Background(), "ns", "dmeten", 0, []int{500, 503}); err == nil {
		t.Fatal("an LXD refresh 504 must stay unknown")
	}
}

// Review on #463: every MAAS probe in a pass shares the 45s budget. With the
// live LXD check taking 8s, a dead host BMC and peers that answer in 4s each,
// the old 30s host-BMC timeout left the peer checks no room (8+30+4+4 > 45) and
// the pass ended "pending: BMC guard unknown". The host's own query now gives
// up at 15s, so the whole pass fits and the BMC guard passes.
// Runs at real speed (~31s): the timeouts are the claim.
func TestEvaluateOutOfServiceHostDeadBMCFitsProbeBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("real-time budget test")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		switch {
		case strings.Contains(req.URL.Path, "/machines/host/"):
			<-req.Context().Done() // dead BMC: MAAS never answers in time
		case strings.Contains(req.URL.Path, "/machines/otherhost/"):
			time.Sleep(4 * time.Second)
			_, _ = w.Write([]byte(`{"state":"on"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	r, svc, mm, _ := bmcVerdictFixture(t)
	r.bmcProbe = nil // query the test MAAS for real
	if err := r.Client.Create(context.Background(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "capmaas-manager-bootstrap-credentials", Namespace: "ns"},
		Data:       map[string][]byte{"MAAS_ENDPOINT": []byte(srv.URL), "MAAS_API_KEY": []byte("consumer:token:secret")},
	}); err != nil {
		t.Fatal(err)
	}
	r.lxdProbe = func(ctx context.Context, _, _ string) (bool, error) {
		select { // a slow live refresh of a powered-off host
		case <-time.After(8 * time.Second):
		case <-ctx.Done():
			return false, ctx.Err()
		}
		return false, nil
	}
	r.peerLXDProbe = func(ctx context.Context, _ string) (bool, error) {
		select {
		case <-time.After(4 * time.Second):
		case <-ctx.Done():
			return false, ctx.Err()
		}
		return true, nil
	}

	start := time.Now()
	_, _, _, _, _ = r.evaluateOutOfServiceHost(context.Background(), mm, outOfServiceNodeMachine(), svc, "host", logr.Discard())
	elapsed := time.Since(start)

	rec := mm.Annotations[OutOfServiceHostEvaluationAnnotation]
	for _, want := range []string{`"bmc":"unreachable"`, `"bmcGuard":"pass"`, `"rackGuard":"pass"`} {
		if !strings.Contains(rec, want) {
			t.Fatalf("pass took %s; record must contain %s: %s", elapsed.Round(time.Second), want, rec)
		}
	}
	if strings.Contains(rec, "unknown") {
		t.Fatalf("pass took %s; no check may run out of budget: %s", elapsed.Round(time.Second), rec)
	}
	if elapsed > 45*time.Second {
		t.Fatalf("pass took %s, over the 45s probe budget", elapsed)
	}
}
