package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/webhook"
)

// webhookServer takes events on every replica.
type webhookServer struct {
	listen  string
	handler http.Handler
	up      atomic.Bool
}

func (*webhookServer) NeedLeaderElection() bool { return false }

// Start serves until ctx ends, then lets the requests in flight finish. The manager calls it
// once the caches are read.
func (s *webhookServer) Start(ctx context.Context) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	server := &http.Server{
		Handler: s.handler, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute,
	}
	s.up.Store(true)
	defer context.AfterFunc(ctx, func() { s.up.Store(false) })()
	return serve(ctx, server, listener, drainTime)
}

func (s *webhookServer) ready(*http.Request) error {
	if !s.up.Load() {
		return errors.New("not serving")
	}
	return nil
}

func runWebhook(args []string) error {
	flags := flag.NewFlagSet("webhook", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	listen := flags.String("listen", ":8080", "listener of the senders")
	publicURL := flags.String("public-url", "", "what the address of a Webhook in its status starts with")
	health := flags.String("health-address", ":8082", "health listener")
	leader := flags.Bool("leader-elect", true, "elect one replica to write the status")
	namespaceList := flags.String("namespaces", "", "comma separated namespaces to serve; empty serves all")
	if err := flags.Parse(args); err != nil {
		return err
	}
	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" && *leader {
		return errors.New("POD_NAMESPACE is not set")
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is not set")
	}
	if err := limitMemory(os.Getenv("MEMORY_LIMIT")); err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)); err != nil {
		return err
	}
	options := ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress:  *health,
		LeaderElection:          *leader,
		LeaderElectionID:        "any-agents-webhook",
		LeaderElectionNamespace: namespace,
	}
	if namespaces := strings.FieldsFunc(*namespaceList, func(r rune) bool { return r == ',' }); len(namespaces) > 0 {
		options.Cache.DefaultNamespaces = map[string]cache.Config{}
		for _, ns := range namespaces {
			options.Cache.DefaultNamespaces[ns] = cache.Config{}
		}
	}
	ctx := ctrl.SetupSignalHandler()
	store, err := openQueue(ctx, *health, dsn)
	if err != nil {
		return err
	}
	defer store.Close()
	cfg := ctrl.GetConfigOrDie()
	lock, err := elect(&options, cfg)
	if err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(cfg, options)
	if err != nil {
		return err
	}
	// Registered before the start, so that the server waits for them.
	for _, o := range []client.Object{&v1alpha1.Webhook{}, &v1alpha1.SessionPool{}} {
		if _, err := mgr.GetCache().GetInformer(ctx, o, cache.BlockUntilSynced(false)); err != nil {
			return err
		}
	}
	// Secrets and Leases are read one at a time, never listed or watched.
	direct, err := client.New(mgr.GetConfig(), client.Options{Scheme: scheme, Mapper: mgr.GetRESTMapper()})
	if err != nil {
		return err
	}
	hooks := webhook.New(webhook.Options{
		Client: mgr.GetClient(), Secrets: direct, Queue: store, PublicURL: strings.TrimSuffix(*publicURL, "/"),
	})
	server := &webhookServer{listen: *listen, handler: hooks.Handler()}
	if err := errors.Join(
		hooks.Setup(ctx, mgr),
		mgr.Add(server),
		mgr.AddHealthzCheck("healthz", healthz.Ping),
		mgr.AddReadyzCheck("readyz", server.ready),
	); err != nil {
		return err
	}
	return runManager(ctx, mgr, lock)
}
