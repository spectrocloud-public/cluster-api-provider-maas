/*


Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"flag"
	"math/rand"
	"os"
	"time"

	"k8s.io/klog/v2/textlogger"
	"sigs.k8s.io/controller-runtime/pkg/healthz"

	"sigs.k8s.io/cluster-api/controllers/clustercache"
	"sigs.k8s.io/cluster-api/controllers/remote"

	"github.com/spectrocloud/cluster-api-provider-maas/controllers"

	"github.com/spf13/pflag"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/klog/v2"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/feature"
	"sigs.k8s.io/cluster-api/util/flags"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	infrav1beta1 "github.com/spectrocloud/cluster-api-provider-maas/api/v1beta1"
	webhookserver "sigs.k8s.io/controller-runtime/pkg/webhook"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")

	//flags
	// metricsBindAddr backs the deprecated, ignored --metrics-bind-addr flag.
	metricsBindAddr      string
	managerOptions       flags.ManagerOptions
	enableLeaderElection bool
	syncPeriod           time.Duration
	machineConcurrency   int
	healthAddr           string
	webhookPort          int
	watchNamespace       string
	clusterRole          string

	hmcEvacuationTimeout           time.Duration
	hmcUnhealthyNoScheduleAfter    time.Duration
	hmcOutOfServiceHostGracePeriod time.Duration

	hmcOutOfServiceHostLXDProbe bool
	hmcOutOfServiceHostBMCProbe bool
	hmcOutOfServiceHostVerdict  bool

	releaseAPITimeout              time.Duration
	releaseRetryBudget             time.Duration
	orphanOnOutOfServiceHost       bool
	outOfServiceParentReleaseGrace time.Duration
	markOutOfServiceHostBroken     bool
)

const (
	HCPClusterRoleValue = "hcp"
	WLCClusterRoleValue = "wlc"
)

func init() {
	klog.InitFlags(nil)

	_ = clientgoscheme.AddToScheme(scheme)
	_ = clusterv1.AddToScheme(scheme)
	_ = infrav1beta1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme) // Add this for DaemonSet support
	// +kubebuilder:scaffold:scheme
}

func main() {
	rand.Seed(time.Now().UnixNano())

	initFlags(pflag.CommandLine)
	pflag.CommandLine.AddGoFlagSet(flag.CommandLine)
	pflag.Parse()

	// The out-of-service host policy ConfigMap is the primary configuration surface. These
	// flags are explicit per-process overrides, so a defaulted flag must not mask
	// the ConfigMap: keep them only when the operator actually passed them.
	if !pflag.CommandLine.Changed("hmc-out-of-service-host-grace-period") {
		hmcOutOfServiceHostGracePeriod = 0
	}
	if !pflag.CommandLine.Changed("hmc-evacuation-timeout") {
		hmcEvacuationTimeout = 0
	}
	if !pflag.CommandLine.Changed("hmc-unhealthy-noschedule-after") {
		hmcUnhealthyNoScheduleAfter = 0
	}

	ctrl.SetLogger(textlogger.NewLogger(textlogger.NewConfig()))

	// Validate cluster role if provided
	if clusterRole != "" && clusterRole != HCPClusterRoleValue && clusterRole != WLCClusterRoleValue {
		setupLog.Error(nil, "invalid cluster-role value", "provided", clusterRole, "valid_values", []string{HCPClusterRoleValue, WLCClusterRoleValue})
		os.Exit(1)
	}

	if watchNamespace == "" {
		setupLog.Info("No namespace specified, watching all namespaces")
	} else {
		setupLog.Info("Watching cluster-api objects only in namespace for reconciliation", "namespace", watchNamespace)
	}

	// Metrics and pprof are served on --diagnostics-address (default :8443), authenticated with
	// TokenReview/SubjectAccessReview unless --insecure-diagnostics is set.
	tlsOpts, metricsOpts, err := flags.GetManagerOptions(managerOptions)
	if err != nil {
		setupLog.Error(err, "unable to configure diagnostics options")
		os.Exit(1)
	}
	if metricsBindAddr != "" {
		setupLog.Info("--metrics-bind-addr is deprecated and ignored; use --diagnostics-address",
			"ignored", metricsBindAddr)
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:           scheme,
		Metrics:          *metricsOpts,
		LeaderElection:   enableLeaderElection,
		LeaderElectionID: "controller-leader-election-capmaas",
		Cache: cache.Options{
			SyncPeriod: &syncPeriod,
			DefaultNamespaces: map[string]cache.Config{
				watchNamespace: {},
			},
		},
		HealthProbeBindAddress: healthAddr,
		WebhookServer: webhookserver.NewServer(webhookserver.Options{
			Port:    webhookPort,
			TLSOpts: tlsOpts,
		}),
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	// Setup the context that's going to be used in controllers and for the manager.
	// v1alpha4
	//ctx := ctrl.SetupSignalHandler()
	ctx := context.Background()

	// Probe guard (per v1beta2 migration cheatsheet §"Fork main.go"):
	//   webhookPort != 0 (webhook-only pod, capi-webhook-system) -> StartedChecker (waits for the
	//     webhook server to actually be listening before reporting ready).
	//   webhookPort == 0 (controller-only pod, tenant ns)         -> healthz.Ping. Without this
	//     the pod has no /healthz handler, kubelet 404s, and CrashLoops.
	if webhookPort != 0 {
		if err := mgr.AddReadyzCheck("webhook", mgr.GetWebhookServer().StartedChecker()); err != nil {
			setupLog.Error(err, "unable to create ready check")
			os.Exit(1)
		}
		if err := mgr.AddHealthzCheck("webhook", mgr.GetWebhookServer().StartedChecker()); err != nil {
			setupLog.Error(err, "unable to create health check")
			os.Exit(1)
		}
	} else {
		if err := mgr.AddReadyzCheck("ping", healthz.Ping); err != nil {
			setupLog.Error(err, "unable to create ready check")
			os.Exit(1)
		}
		if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
			setupLog.Error(err, "unable to create health check")
			os.Exit(1)
		}
	}

	if webhookPort == 0 {
		// Set up a ClusterCache to provide cached clients/REST configs for workload clusters.
		// In v1.13 (v1beta2), ClusterCacheTracker + ClusterCacheReconciler were unified into
		// clustercache.SetupWithManager, which returns a ClusterCache interface directly.
		//
		// Match spectro-master's semantics: use mgr.GetClient() (cached) as the SecretClient and
		// register NodeProviderIDIndex as the old ClusterCacheTracker did. UserAgent is a v1beta2
		// hard requirement (cluster_cache.go validates it non-empty).
		clusterCache, err := clustercache.SetupWithManager(ctx, mgr, clustercache.Options{
			SecretClient: mgr.GetClient(),
			Cache: clustercache.CacheOptions{
				Indexes: []clustercache.CacheOptionsIndex{clustercache.NodeProviderIDIndex},
			},
			Client: clustercache.ClientOptions{
				UserAgent: remote.DefaultClusterAPIUserAgent("cluster-api-provider-maas"),
			},
		}, concurrency(1))
		if err != nil {
			setupLog.Error(err, "unable to create cluster cache")
			os.Exit(1)
		}

		if err := (&controllers.MaasMachineReconciler{
			Client:    mgr.GetClient(),
			APIReader: mgr.GetAPIReader(),
			Log:       ctrl.Log.WithName("controllers").WithName("MaasMachine"),
			Recorder:  mgr.GetEventRecorderFor("maasmachine-controller"),
			Tracker:   clusterCache,

			ReleaseAPITimeout:              releaseAPITimeout,
			ReleaseRetryBudget:             releaseRetryBudget,
			OrphanOnOutOfServiceHost:       orphanOnOutOfServiceHost,
			OutOfServiceParentReleaseGrace: outOfServiceParentReleaseGrace,
			MarkOutOfServiceHostBroken:     markOutOfServiceHostBroken,
		}).SetupWithManager(ctx, mgr, concurrency(machineConcurrency)); err != nil {
			setupLog.Error(err, "unable to create controller", "controller", "MaasMachine")
			os.Exit(1)
		}

		if err := (&controllers.MaasClusterReconciler{
			Client:   mgr.GetClient(),
			Log:      ctrl.Log.WithName("controllers").WithName("MaasCluster"),
			Scheme:   mgr.GetScheme(),
			Recorder: mgr.GetEventRecorderFor("maascluster-controller"),
			Tracker:  clusterCache,
		}).SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "unable to create controller", "controller", "MaasCluster")
			os.Exit(1)
		}

		// Register VM Evacuation Controller for WLC clusters
		if clusterRole == WLCClusterRoleValue {
			if err := (&controllers.VMEvacuationReconciler{
				Client: mgr.GetClient(),
				Log:    ctrl.Log.WithName("controllers").WithName("VEC"),
				Scheme: mgr.GetScheme(),
			}).SetupWithManager(ctx, mgr, concurrency(1)); err != nil {
				setupLog.Error(err, "unable to create controller", "controller", "VEC")
				os.Exit(1)
			}
			setupLog.Info("VEC controller enabled via --cluster-role=wlc")
		}
		// PCP-5336: Wire HMC controller when cluster-role is set to hcp
		if clusterRole == HCPClusterRoleValue {
			if err := (&controllers.HMCMaintenanceReconciler{
				Client:                          mgr.GetClient(),
				Log:                             ctrl.Log.WithName("controllers").WithName("HMC"),
				Scheme:                          mgr.GetScheme(),
				EvacuationTimeout:               hmcEvacuationTimeout,
				UnhealthyNoScheduleAfter:        hmcUnhealthyNoScheduleAfter,
				OutOfServiceHostGracePeriod:     hmcOutOfServiceHostGracePeriod,
				OutOfServiceHostLXDProbe:        hmcOutOfServiceHostLXDProbe,
				OutOfServiceHostBMCProbe:        hmcOutOfServiceHostBMCProbe,
				OutOfServiceHostVerdictDisabled: !hmcOutOfServiceHostVerdict,
			}).SetupWithManager(ctx, mgr, concurrency(1)); err != nil {
				setupLog.Error(err, "unable to create controller", "controller", "HMC")
				os.Exit(1)
			}
			setupLog.Info("HMC controller enabled via --cluster-role=hcp")
		}
	}

	if webhookPort != 0 {
		if err = (&infrav1beta1.MaasCluster{}).SetupWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "unable to create webhook", "webhook", "MaasCluster")
			os.Exit(1)
		}
		if err = (&infrav1beta1.MaasMachine{}).SetupWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "unable to create webhook", "webhook", "MaasMachine")
			os.Exit(1)
		}
		if err = (&infrav1beta1.MaasMachineTemplate{}).SetupWebhookWithManager(mgr); err != nil {
			setupLog.Error(err, "unable to create webhook", "webhook", "MaasMachineTemplate")
			os.Exit(1)
		}
	}

	// +kubebuilder:scaffold:builder

	setupLog.Info("starting manager")
	// v1alpha4 change to "ctx"
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)

	}
}

func initFlags(fs *pflag.FlagSet) {
	fs.StringVar(&metricsBindAddr, "metrics-bind-addr", "",
		"Deprecated, ignored: use --diagnostics-address.")
	_ = fs.MarkDeprecated("metrics-bind-addr", "use --diagnostics-address instead")
	flags.AddManagerOptions(fs, &managerOptions)
	fs.IntVar(&machineConcurrency, "machine-concurrency", 2,
		"The number of maas machines to process simultaneously")
	fs.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. Enabling this will ensure there is only one active controller manager.")
	fs.DurationVar(&syncPeriod, "sync-period", 120*time.Minute,
		"The minimum interval at which watched resources are reconciled (e.g. 15m)")
	fs.StringVar(&healthAddr, "health-addr", ":9440",
		"The address the health endpoint binds to.")
	fs.IntVar(&webhookPort, "webhook-port", 0,
		"Webhook Server port")
	fs.StringVar(&watchNamespace, "namespace", "",
		"Namespace that the controller watches to reconcile cluster-api objects. If unspecified, the controller watches for cluster-api objects across all namespaces.",
	)
	fs.StringVar(&clusterRole, "cluster-role", "",
		"Role of this cluster: 'hcp' (Host Control Plane) or 'wlc' (Workload Cluster). When set to 'wlc', enables VM evacuation controller.",
	)
	fs.DurationVar(&hmcEvacuationTimeout, "hmc-evacuation-timeout", 120*time.Minute,
		"How long HMC waits for evacuation gates before halting with EvacuationTimedOut.")
	fs.DurationVar(&hmcUnhealthyNoScheduleAfter, "hmc-unhealthy-noschedule-after", 5*time.Minute,
		"How long NodeHealthy may be False or Unknown before HMC adds maas-lxd-host-noschedule.")
	fs.BoolVar(&hmcOutOfServiceHostLXDProbe, "hmc-out-of-service-host-lxd-probe", false,
		"(Override) Force lxd.lxdHealthCheckMethod=refreshHost (the vm-host refresh that contacts the host's LXD API); otherwise the ConfigMap lxd.lxdHealthCheckMethod decides (default vmPowerState).")
	fs.BoolVar(&hmcOutOfServiceHostVerdict, "hmc-out-of-service-host-verdict", true,
		"Publish the out-of-service host verdict. false is a dry run: gates still run and are recorded in the out-of-service-host-evaluation annotation, nothing is published, and a host that would have been declared out of service is held pending instead of released.")
	fs.BoolVar(&hmcOutOfServiceHostBMCProbe, "hmc-out-of-service-host-bmc-probe", false,
		"(Override) Force the BMC check on; otherwise the ConfigMap bmc.enable decides (default on). With the check on, a BMC reporting on clears the verdict, off is evidence the host is down, and an unreachable BMC counts only when another host's BMC answers.")
	fs.DurationVar(&hmcOutOfServiceHostGracePeriod, "hmc-out-of-service-host-grace-period", 10*time.Minute,
		"(Override) How long the out-of-service host signals must hold before HMC publishes the verdict; the ConfigMap gracePeriod is used unless this flag is set.")

	fs.DurationVar(&releaseAPITimeout, "maas-api-timeout", 2*time.Minute,
		"Per-call MAAS API timeout for release, reads, lists and deletes.")
	fs.DurationVar(&releaseRetryBudget, "release-retry-budget", 30*time.Minute,
		"After this, release moves to severity Error and emits ReleaseStuck once.")
	fs.BoolVar(&orphanOnOutOfServiceHost, "lxd-orphan-on-out-of-service-host", true,
		"Release the MaasMachine finalizer and leave the MAAS record when a VM release keeps failing on an out-of-service parent.")
	fs.DurationVar(&outOfServiceParentReleaseGrace, "out-of-service-parent-release-grace", 10*time.Minute,
		"How long a release must keep failing on an out-of-service parent before it is orphaned. The orphan happens at the first release poll after this time.")
	// The two flags below shipped under their old names in v0.9.0-fork-spectro-4.11.0.
	// They stay as hidden aliases for one release so manifests that still pass
	// them do not crash-loop on an unknown flag.
	fs.BoolVar(&orphanOnOutOfServiceHost, "lxd-orphan-on-dead-host", true,
		"Deprecated: use --lxd-orphan-on-out-of-service-host.")
	_ = fs.MarkDeprecated("lxd-orphan-on-dead-host", "use --lxd-orphan-on-out-of-service-host instead")
	fs.DurationVar(&outOfServiceParentReleaseGrace, "dead-parent-release-grace", 10*time.Minute,
		"Deprecated: use --out-of-service-parent-release-grace.")
	_ = fs.MarkDeprecated("dead-parent-release-grace", "use --out-of-service-parent-release-grace instead")
	fs.BoolVar(&markOutOfServiceHostBroken, "hmc-out-of-service-host-mark-broken", true,
		"Mark an out-of-service host Broken in MAAS when its evacuation completes, with the opID in the MAAS comment. MAAS releases and powers off a Deployed machine it marks Broken. Set false to leave the host allocated and untouched.")

	feature.MutableGates.AddFlag(fs)
}

// Add RBAC for the authorized diagnostics endpoint.
// +kubebuilder:rbac:groups=authentication.k8s.io,resources=tokenreviews,verbs=create
// +kubebuilder:rbac:groups=authorization.k8s.io,resources=subjectaccessreviews,verbs=create

func concurrency(c int) controller.Options {
	return controller.Options{MaxConcurrentReconciles: c}
}
