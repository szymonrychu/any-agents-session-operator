package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/api"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

func runAPI(args []string) error {
	flags := flag.NewFlagSet("api", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	listen := flags.String("listen", ":8080", "API listener")
	namespaceList := flags.String("namespaces", "", "comma separated namespaces to serve; empty serves all")
	if err := flags.Parse(args); err != nil {
		return err
	}
	dsn, tokenFile := os.Getenv("DATABASE_URL"), os.Getenv("ADMIN_TOKEN_FILE")
	if dsn == "" || tokenFile == "" {
		return errors.New("DATABASE_URL and ADMIN_TOKEN_FILE must be set")
	}
	if err := limitMemory(os.Getenv("MEMORY_LIMIT")); err != nil {
		return err
	}
	namespaces := strings.FieldsFunc(*namespaceList, func(r rune) bool { return r == ',' })
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	history, err := envArchive()
	if err != nil {
		return err
	}
	store, err := openQueue(ctx, *listen, dsn)
	if err != nil {
		return err
	}
	defer store.Close()

	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)); err != nil {
		return err
	}
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	kube, err := cluster.New(cfg, func(o *cluster.Options) {
		o.Scheme = scheme
		if len(namespaces) > 0 {
			o.Cache.DefaultNamespaces = map[string]cache.Config{}
			for _, ns := range namespaces {
				o.Cache.DefaultNamespaces[ns] = cache.Config{}
			}
		}
	})
	if err != nil {
		return err
	}
	for _, o := range []client.Object{&v1alpha1.Session{}, &v1alpha1.SessionPool{}} {
		if _, err := kube.GetCache().GetInformer(ctx, o, cache.BlockUntilSynced(false)); err != nil {
			return err
		}
	}
	failed := make(chan error, 2)
	go func() { failed <- kube.Start(ctx) }()
	if !kube.GetCache().WaitForCacheSync(ctx) {
		return errors.New("the cache did not sync")
	}

	server := &http.Server{
		Addr: *listen,
		Handler: (&api.Server{
			Client: kube.GetClient(), Secrets: kube.GetAPIReader(), Queue: store, Archive: history,
			Wrapper: &wrapperclient.Client{}, AdminTokenFile: tokenFile, Namespaces: namespaces,
		}).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		// Event streams lift the read and write deadlines of their own request.
		ReadTimeout:  30 * time.Second,
		WriteTimeout: time.Minute,
		IdleTimeout:  2 * time.Minute,
		// A signal ends the streams, so Shutdown does not wait for them.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	go func() { failed <- server.ListenAndServe() }()
	select {
	case err := <-failed:
		if ctx.Err() == nil {
			return err
		}
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return server.Shutdown(shutdown)
}
