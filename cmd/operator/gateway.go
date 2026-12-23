package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpgateway"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
)

// unsolicited is the start of the line of net/http, after the time the log package writes. The
// lines of slog have their level there, so what a peer or an agent says cannot hide one.
var unsolicited = regexp.MustCompile(`^\d{4}/\d\d/\d\d \d\d:\d\d:\d\d Unsolicited response received on idle HTTP channel`)

// quietPeers drops the line net/http logs with the bytes a peer sent on an idle connection.
type quietPeers struct{ to io.Writer }

func (q quietPeers) Write(line []byte) (int, error) {
	if unsolicited.Match(line) {
		return len(line), nil
	}
	return q.to.Write(line)
}

// limitMemory keeps the collector below the memory limit of the container, given in bytes.
func limitMemory(bytes string) error {
	if bytes == "" || os.Getenv("GOMEMLIMIT") != "" {
		return nil
	}
	limit, err := strconv.ParseInt(bytes, 10, 64)
	if err != nil || limit <= 0 {
		return fmt.Errorf("MEMORY_LIMIT: want a number of bytes, got %q", bytes)
	}
	debug.SetMemoryLimit(limit / 10 * 9)
	return nil
}

// gatewayServer serves the session pods on every replica.
type gatewayServer struct {
	listen  string
	gateway *mcpgateway.Gateway
	up      atomic.Bool
}

func (*gatewayServer) NeedLeaderElection() bool { return false }

// Start serves until ctx ends, then lets the calls in flight finish.
func (s *gatewayServer) Start(ctx context.Context) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	server := &http.Server{
		Handler: s.gateway, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute,
	}
	server.RegisterOnShutdown(s.gateway.Close)
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }()
	s.up.Store(true)
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	s.up.Store(false)
	shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		slog.Warn("calls cut off by the shutdown", "err", err)
		return server.Close()
	}
	return nil
}

func (s *gatewayServer) ready(*http.Request) error {
	if !s.up.Load() {
		return errors.New("not serving")
	}
	return nil
}

func runGateway(args []string) error {
	flags := flag.NewFlagSet("mcp-gateway", flag.ContinueOnError)
	listen := flags.String("listen", ":8080", "MCP listener of the session pods")
	metricsAddress := flags.String("metrics-address", ":8081", "metrics listener")
	health := flags.String("health-address", ":8082", "health listener")
	leader := flags.Bool("leader-elect", true, "elect one replica for the work only one may do")
	namespaceList := flags.String("namespaces", "", "comma separated namespaces to serve; empty serves all")
	serviceList := flags.String("service-namespaces", "", "comma separated namespaces, besides -namespaces, whose Services may be MCP servers")
	deniedList := flags.String("denied-cidrs", "", "comma separated ranges no MCP server or token endpoint outside the Services may resolve to, such as those of the pods and Services")
	if err := flags.Parse(args); err != nil {
		return err
	}
	key := []byte(os.Getenv("MCP_GATEWAY_KEY"))
	if len(key) < mcpkey.MinSecretLen {
		return fmt.Errorf("MCP_GATEWAY_KEY must hold at least %d characters", mcpkey.MinSecretLen)
	}
	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" && *leader {
		return errors.New("POD_NAMESPACE is not set")
	}
	log.SetOutput(quietPeers{os.Stderr})
	if err := limitMemory(os.Getenv("MEMORY_LIMIT")); err != nil {
		return err
	}
	ctrl.SetLogger(logr.FromSlogHandler(slog.Default().Handler()))
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)); err != nil {
		return err
	}
	comma := func(r rune) bool { return r == ',' }
	namespaces := strings.FieldsFunc(*namespaceList, comma)
	var denied []netip.Prefix
	for _, cidr := range strings.FieldsFunc(*deniedList, comma) {
		prefix, err := netip.ParsePrefix(cidr)
		if err != nil {
			return fmt.Errorf("denied-cidrs: %w", err)
		}
		denied = append(denied, prefix)
	}
	options := ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: *metricsAddress},
		HealthProbeBindAddress:  *health,
		LeaderElection:          *leader,
		LeaderElectionID:        "any-agents-mcp-gateway",
		LeaderElectionNamespace: namespace,
	}
	var serviceNamespaces []string
	if len(namespaces) > 0 {
		options.Cache.DefaultNamespaces = map[string]cache.Config{}
		for _, ns := range namespaces {
			options.Cache.DefaultNamespaces[ns] = cache.Config{}
		}
		serviceNamespaces = append(strings.FieldsFunc(*serviceList, comma), namespaces...)
	}
	ctx := ctrl.SetupSignalHandler()
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), options)
	if err != nil {
		return err
	}
	for _, o := range []client.Object{
		&v1alpha1.Session{}, &v1alpha1.Agent{}, &v1alpha1.AgentMcpServer{}, &v1alpha1.AgentMcpServerToolOverride{},
	} {
		if _, err := mgr.GetCache().GetInformer(ctx, o, cache.BlockUntilSynced(false)); err != nil {
			return err
		}
	}
	// Secrets and Leases are read one at a time, never listed or watched.
	direct, err := client.New(mgr.GetConfig(), client.Options{Scheme: scheme, Mapper: mgr.GetRESTMapper()})
	if err != nil {
		return err
	}
	gateway := mcpgateway.New(mcpgateway.Options{Client: mgr.GetClient(), Direct: direct, Key: key, ServiceNamespaces: serviceNamespaces, DeniedCIDRs: denied})
	server := &gatewayServer{listen: *listen, gateway: gateway}
	servers, err := mgr.GetCache().GetInformer(ctx, &v1alpha1.AgentMcpServer{}, cache.BlockUntilSynced(false))
	if err != nil {
		return err
	}
	if _, err := servers.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		DeleteFunc: func(o any) { go gateway.Forget(o) },
	}); err != nil {
		return err
	}
	if err := errors.Join(
		mcpgateway.SetupDiscovery(mgr, gateway),
		metrics.Registry.Register(gateway.Requests),
		mgr.Add(server),
		mgr.AddHealthzCheck("healthz", healthz.Ping),
		mgr.AddReadyzCheck("readyz", server.ready),
	); err != nil {
		return err
	}
	return mgr.Start(ctx)
}
