// Command operator runs the parts of the session operator.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // the image brings no zone data of its own that a Schedule could rely on

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/logs"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
	"github.com/szymonrychu/any-agents-session-operator/internal/render"
	"github.com/szymonrychu/any-agents-session-operator/internal/worker"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

func main() {
	component := "operator"
	if len(os.Args) > 1 {
		component = os.Args[1]
	}
	logs.Setup(os.Stderr, component)
	if err := run(os.Args[1:]); err != nil {
		slog.Error("operator failed", "err", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: operator controller|api|mcp-gateway|webhook [flags]")
	}
	switch args[0] {
	case "controller":
		return runController(args[1:])
	case "api":
		return runAPI(args[1:])
	case "mcp-gateway":
		return runGateway(args[1:])
	case "webhook":
		return runWebhook(args[1:])
	}
	return fmt.Errorf("unknown command %q", args[0])
}

// +kubebuilder:rbac:groups=coordination.k8s.io,namespace=system,resources=leases,verbs=get;create;update

func runController(args []string) error {
	flags := flag.NewFlagSet("controller", flag.ContinueOnError)
	flags.SetOutput(io.Discard) // the returned error is logged
	metrics := flags.String("metrics-address", ":8081", "metrics listener")
	health := flags.String("health-address", ":8082", "health listener")
	leader := flags.Bool("leader-elect", true, "elect one active controller")
	proxyImage := flags.String("proxy-image", render.DefaultProxyImage, "iron-proxy image of the sidecar")
	gvisorImage := flags.String("gvisor-image", "", "image with gVisor and its launcher, for Agents with gVisor")
	pullSecret := flags.String("session-pull-secret", "", "image pull secret added to every session pod")
	selector := flags.String("operator-labels", "app.kubernetes.io/name=any-agents-session-operator",
		"labels of the operator's pods; only they may reach session pods")
	gatewayService := flags.String("mcp-gateway", "", "<service>:<port> of the MCP gateway in the operator's namespace")
	chatService := flags.String("chat", "", "<service>:<port> of the chat port in the operator's namespace; empty: the chat is off")
	namespaceList := flags.String("namespaces", "", "comma separated namespaces to manage; empty manages all")
	startTimeout := flags.Duration("start-timeout", 10*time.Minute, "a run not Running by then fails, 0 waits for ever")
	workers := flags.Int("workers", 4, "Sessions cleaned up at once")
	sessionWorkers := flags.Int("session-workers", 4, "Sessions reconciled at once")
	backoff := flags.Duration("start-backoff", 30*time.Second, "pause after a first run whose claude never got ready, doubled each time")
	backoffMax := flags.Duration("start-backoff-max", 30*time.Minute, "longest such pause")
	startRetries := flags.Int("start-retries", 8, "such runs in a row before the Session ends")
	saveInterval := flags.Duration("save-interval", 30*time.Second, "how often the transcript of a running turn is saved")
	historyHours := flags.Int("default-history-hours", 72, "for a Session without a pool; 0 keeps none")
	retention := flags.Duration("dedup-retention", 720*time.Hour, "refuse a repeated event this long after its Session is gone")
	contextGauges := flags.Bool("context-gauges", false, "serve the context of each running session and subagent as metrics, a series each")
	if err := flags.Parse(args); err != nil {
		return err
	}
	// The bounds of SessionPool.spec.historyHours.
	if *historyHours < 0 || *historyHours > 87600 {
		return fmt.Errorf("default-history-hours: want 0 to 87600, got %d", *historyHours)
	}
	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" {
		return errors.New("POD_NAMESPACE is not set")
	}
	operatorLabels, err := labels.ConvertSelectorToLabelsMap(*selector)
	if err != nil || len(operatorLabels) == 0 {
		return fmt.Errorf("operator-labels: want key=value pairs, got %q", *selector)
	}
	gateway, err := mcpGateway("mcp-gateway", *gatewayService, os.Getenv("MCP_GATEWAY_KEY"))
	if err != nil {
		return err
	}
	chat, err := mcpGateway("chat", *chatService, os.Getenv("MCP_GATEWAY_KEY"))
	if err != nil {
		return err
	}
	if err := limitMemory(os.Getenv("MEMORY_LIMIT")); err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)); err != nil {
		return err
	}
	namespaces := strings.FieldsFunc(*namespaceList, func(r rune) bool { return r == ',' })
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is not set")
	}
	history, err := envArchive()
	if err != nil {
		return err
	}
	ctx := ctrl.SetupSignalHandler()
	store, err := openQueue(ctx, *health, dsn)
	if err != nil {
		return err
	}
	defer store.Close()
	options := ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: *metrics},
		HealthProbeBindAddress:  *health,
		LeaderElection:          *leader,
		LeaderElectionID:        "any-agents-session-operator",
		LeaderElectionNamespace: namespace,
	}
	if len(namespaces) > 0 {
		options.Cache.DefaultNamespaces = map[string]cache.Config{}
		for _, ns := range namespaces {
			options.Cache.DefaultNamespaces[ns] = cache.Config{}
		}
	}
	cfg := ctrl.GetConfigOrDie()
	lock, err := elect(&options, cfg)
	if err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(cfg, options)
	if err != nil {
		return err
	}
	if err := errors.Join(
		worker.Setup(mgr, worker.Options{
			Queue: store, Archive: history, Wrapper: &wrapperclient.Client{},
			OperatorNamespace: namespace, OperatorLabels: operatorLabels, ProxyImage: *proxyImage,
			Gateway: gateway, Chat: chat, GVisorImage: *gvisorImage,
			Namespaces: namespaces, StartTimeout: *startTimeout,
			Workers: *workers, DedupRetention: *retention,
			SessionWorkers: *sessionWorkers, SaveInterval: *saveInterval, Backoff: *backoff, BackoffMax: *backoffMax, StartRetries: int32(*startRetries),
			SessionPullSecret:   *pullSecret,
			DefaultHistoryHours: int32(*historyHours),
			Registry:            ctrlmetrics.Registry,
			ContextGauges:       *contextGauges,
		}),
		mgr.AddHealthzCheck("healthz", healthz.Ping),
		mgr.AddReadyzCheck("readyz", healthz.Ping),
	); err != nil {
		return err
	}
	return runManager(ctx, mgr, lock)
}

// mcpGateway is a Service that runs reach with their key, named by the flag; without one none can.
func mcpGateway(flagName, service, key string) (render.Gateway, error) {
	if service == "" {
		return render.Gateway{}, nil
	}
	name, port, err := net.SplitHostPort(service)
	number, perr := strconv.ParseUint(port, 10, 16)
	if err != nil || perr != nil || name == "" || number == 0 {
		return render.Gateway{}, fmt.Errorf("%s: want <service>:<port>, got %q", flagName, service)
	}
	if len(key) < mcpkey.MinSecretLen {
		return render.Gateway{}, fmt.Errorf("MCP_GATEWAY_KEY: want at least %d characters", mcpkey.MinSecretLen)
	}
	return render.Gateway{Service: name, Port: int32(number), Key: []byte(key)}, nil
}
