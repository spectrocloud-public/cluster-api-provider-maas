package main

import (
	"io"
	"testing"

	"github.com/spf13/pflag"
	"sigs.k8s.io/cluster-api/util/flags"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func TestDiagnosticsFlags(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantSecure bool
		wantPprof  bool
		wantOldArg string
	}{
		{name: "default is secure with pprof", args: nil, wantSecure: true, wantPprof: true},
		{name: "insecure serves metrics only", args: []string{"--insecure-diagnostics"}, wantSecure: false, wantPprof: false},
		{name: "deprecated metrics-bind-addr is ignored", args: []string{"--metrics-bind-addr=127.0.0.1:8080"}, wantSecure: true, wantPprof: true, wantOldArg: "127.0.0.1:8080"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			metricsBindAddr, managerOptions = "", flags.ManagerOptions{}
			fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
			fs.SetOutput(io.Discard)
			initFlags(fs)
			if err := fs.Parse(tt.args); err != nil {
				t.Fatalf("parse %v: %v", tt.args, err)
			}
			if metricsBindAddr != tt.wantOldArg {
				t.Errorf("metricsBindAddr = %q, want %q", metricsBindAddr, tt.wantOldArg)
			}

			_, opts, err := flags.GetManagerOptions(managerOptions)
			if err != nil {
				t.Fatalf("GetManagerOptions: %v", err)
			}
			checkDiagnosticsOptions(t, opts, tt.wantSecure, tt.wantPprof)
		})
	}
}

func checkDiagnosticsOptions(t *testing.T, opts *metricsserver.Options, wantSecure, wantPprof bool) {
	t.Helper()
	if opts.BindAddress != ":8443" {
		t.Errorf("BindAddress = %q, want :8443", opts.BindAddress)
	}
	if opts.SecureServing != wantSecure {
		t.Errorf("SecureServing = %v, want %v", opts.SecureServing, wantSecure)
	}
	if gotPprof := opts.ExtraHandlers["/debug/pprof/"] != nil; gotPprof != wantPprof {
		t.Errorf("pprof served = %v, want %v", gotPprof, wantPprof)
	}
	if wantSecure && opts.FilterProvider == nil {
		t.Error("secure mode has no authn/authz filter")
	}
}
