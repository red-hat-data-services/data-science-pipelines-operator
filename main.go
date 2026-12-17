/*
Copyright 2023.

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
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/golang/glog"
	"github.com/opendatahub-io/data-science-pipelines-operator/controllers/config"
	"github.com/spf13/viper"

	"github.com/fsnotify/fsnotify"
	dspav1 "github.com/opendatahub-io/data-science-pipelines-operator/api/v1"
	"github.com/opendatahub-io/data-science-pipelines-operator/controllers"
	buildv1 "github.com/openshift/api/build/v1"
	imagev1 "github.com/openshift/api/image/v1"
	routev1 "github.com/openshift/api/route/v1"
	"go.uber.org/zap/zapcore"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	admv1 "k8s.io/api/admissionregistration/v1"
	_ "k8s.io/client-go/plugin/pkg/client/auth"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	//+kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

// leaderElectionRunnable adapts a function to a manager.LeaderElectionRunnable
// so only the elected leader runs it when leader election is enabled.
type leaderElectionRunnable func(ctx context.Context) error

func (fn leaderElectionRunnable) Start(ctx context.Context) error { return fn(ctx) }
func (fn leaderElectionRunnable) NeedLeaderElection() bool        { return true }

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(buildv1.AddToScheme(scheme))
	utilruntime.Must(imagev1.AddToScheme(scheme))
	utilruntime.Must(routev1.AddToScheme(scheme))

	utilruntime.Must(dspav1.AddToScheme(scheme))
	//+kubebuilder:scaffold:scheme

	controllers.InitMetrics()
}

func initConfig(configPath string) error {
	// Import environment variable, support nested vars e.g. OBJECTSTORECONFIG_ACCESSKEY
	replacer := strings.NewReplacer(".", "_")
	viper.SetEnvKeyReplacer(replacer)
	// Check for an environment variable any time a viper.Get request is made.
	viper.AutomaticEnv()
	// Treat empty environment variables as set
	viper.AllowEmptyEnv(true)

	// Set configuration file name. The format is auto-detected in this case.
	viper.SetConfigName("config")
	viper.AddConfigPath(configPath)
	err := viper.ReadInConfig()
	if err != nil {
		return err
	}

	for _, c := range config.GetConfigRequiredFields() {
		if !viper.IsSet(c) {
			return fmt.Errorf("missing required field in config: %s", c)
		}
	}

	// Watch cfg file for live changes
	viper.WatchConfig()
	viper.OnConfigChange(func(e fsnotify.Event) {
		// Read in cfg again
		err := viper.ReadInConfig()
		if err != nil {
			return
		}
	})

	return nil
}

func main() {
	var metricsAddr string
	var enableLeaderElection bool
	var probeAddr string
	var configPath string
	var maxConcurrentReconciles int
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.StringVar(&configPath, "config", "", "Path to JSON file containing config")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.IntVar(&maxConcurrentReconciles, "MaxConcurrentReconciles", config.DefaultMaxConcurrentReconciles, "Maximum concurrent reconciles")
	opts := zap.Options{
		Development: true,
		TimeEncoder: zapcore.TimeEncoderOfLayout(time.RFC3339),
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	dspoNamespace := os.Getenv("DSPO_NAMESPACE")
	if dspoNamespace == "" {
		setupLog.Error(fmt.Errorf("missing environment variable"), "DSPO_NAMESPACE must be set")
		os.Exit(1)
	}

	err := initConfig(configPath)
	if err != nil {
		glog.Fatal(err)
	}

	webhookConfigName := "pipelineversions.pipelines.kubeflow.org"

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		MetricsBindAddress:     metricsAddr,
		Port:                   9443,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "f9eb95d5.opendatahub.io",
		Cache: cache.Options{
			ByObject: map[client.Object]cache.ByObject{
				// Limit the watches to only the pipelineversions.pipelines.kubeflow.org webhooks.
				&admv1.ValidatingWebhookConfiguration{}: {
					Field: fields.SelectorFromSet(fields.Set{"metadata.name": webhookConfigName}),
				},
				&admv1.MutatingWebhookConfiguration{}: {
					Field: fields.SelectorFromSet(fields.Set{"metadata.name": webhookConfigName}),
				},
			},
		},
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	webhookAnnotations := map[string]string{}

	if os.Getenv("WEBHOOK_ANNOTATIONS") != "" {
		err := json.Unmarshal([]byte(os.Getenv("WEBHOOK_ANNOTATIONS")), &webhookAnnotations)
		if err != nil {
			setupLog.Error(err, "the WEBHOOK_ANNOTATIONS environment variable is not a valid JSON object")
			os.Exit(1)
		}
	}

	reconcileClient := mgr.GetClient()
	platformManagedRBAC := os.Getenv("DSPO_PLATFORM_MANAGED_RBAC") == "true"
	if platformManagedRBAC {
		reconcileClient, err = client.New(mgr.GetConfig(), client.Options{Scheme: mgr.GetScheme(), Mapper: mgr.GetRESTMapper()})
		if err != nil {
			setupLog.Error(err, "unable to create uncached client for project-scoped operands")
			os.Exit(1)
		}
	}

	reconciler := &controllers.DSPAReconciler{
		Client:                  reconcileClient,
		Scheme:                  mgr.GetScheme(),
		Log:                     ctrl.Log,
		TemplatesPath:           "config/internal/",
		MaxConcurrentReconciles: maxConcurrentReconciles,
		WebhookAnnotations:      webhookAnnotations,
		PlatformManagedRBAC:     platformManagedRBAC,
	}

	if platformManagedRBAC {
		podName, podUID := os.Getenv("DSPO_POD_NAME"), os.Getenv("DSPO_POD_UID")
		if podName == "" || podUID == "" {
			setupLog.Error(fmt.Errorf("missing environment variable"),
				"DSPO_POD_NAME and DSPO_POD_UID must be set in platform-managed RBAC mode")
			os.Exit(1)
		}
		// The maintenance loop reports the scoped RBAC lease identity and
		// applies the shared webhook workload; only the elected leader runs it.
		err = mgr.Add(leaderElectionRunnable(func(ctx context.Context) error {
			ticker := time.NewTicker(20 * time.Second)
			defer ticker.Stop()

			for {
				if err := controllers.ScopedMaintenanceTick(ctx, reconcileClient, reconciler, dspoNamespace, podName, podUID); err != nil && ctx.Err() == nil {
					setupLog.Error(err, "scoped DSPO maintenance failed")
				}

				select {
				case <-ctx.Done():
					return nil
				case <-ticker.C:
				}
			}
		}))
		if err != nil {
			setupLog.Error(err, "unable to register scoped DSPO maintenance")
			os.Exit(1)
		}
	}

	if err = reconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "DSPAParams")
		os.Exit(1)
	}

	//+kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
