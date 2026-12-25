package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/api"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpauth"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpkey"
	"github.com/szymonrychu/any-agents-session-operator/internal/mcpserver"
	"github.com/szymonrychu/any-agents-session-operator/internal/wrapperclient"
)

func runAPI(args []string) error {
	flags := flag.NewFlagSet("api", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	listen := flags.String("listen", ":8080", "API listener")
	namespaceList := flags.String("namespaces", "", "comma separated namespaces to serve; empty serves all")
	chatListen := flags.String("chat-listen", "", "chat listener of the session pods; empty serves no chat")
	mcpListen := flags.String("mcp-listen", "", "MCP listener; empty serves no MCP")
	admissionListen := flags.String("admission-listen", "", "TLS listener of the admission webhook; empty serves none")
	admissionCerts := flags.String("admission-cert-dir", "", "directory with tls.crt and tls.key of that listener")
	var login mcpauth.Config
	flags.StringVar(&login.TokenFile, "mcp-token-file", "", "file with the static token of the MCP server")
	flags.StringVar(&login.Issuer, "mcp-oidc-issuer", "", "issuer of the access tokens of the MCP server")
	flags.StringVar(&login.Audience, "mcp-oidc-audience", "", "audience of those tokens")
	flags.StringVar(&login.PublicURL, "mcp-public-url", "", "https://host under which clients reach the MCP server")
	var commands mcpserver.Commands
	flags.BoolVar(&commands.Slash, "mcp-enable-slash-commands", false, "message_send and session_start take /command texts")
	flags.BoolVar(&commands.At, "mcp-enable-at-commands", false, "message_send and session_start take texts with @path or @agent-name")
	flags.BoolVar(&commands.Excl, "mcp-enable-excl-commands", false, "message_send and session_start take !shell texts, which run in the session pod")
	historyHours := flags.Int("default-history-hours", 72, "for a Session without a pool; 0 keeps none")
	if err := flags.Parse(args); err != nil {
		return err
	}
	// The bounds of SessionPool.spec.historyHours.
	if *historyHours < 0 || *historyHours > 87600 {
		return fmt.Errorf("default-history-hours: want 0 to 87600, got %d", *historyHours)
	}
	dsn, tokenFile := os.Getenv("DATABASE_URL"), os.Getenv("ADMIN_TOKEN_FILE")
	if dsn == "" || tokenFile == "" {
		return errors.New("DATABASE_URL and ADMIN_TOKEN_FILE must be set")
	}
	if err := limitMemory(os.Getenv("MEMORY_LIMIT")); err != nil {
		return err
	}
	key := []byte(os.Getenv("MCP_GATEWAY_KEY"))
	if *chatListen != "" && len(key) < mcpkey.MinSecretLen {
		return fmt.Errorf("MCP_GATEWAY_KEY must hold at least %d characters", mcpkey.MinSecretLen)
	}
	namespaces := strings.FieldsFunc(*namespaceList, func(r rune) bool { return r == ',' })
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var auth *mcpauth.Auth
	if *mcpListen != "" {
		var err error
		// The keys of the login server are also fetched while the requests in flight finish.
		if auth, err = mcpauth.New(context.WithoutCancel(ctx), login); err != nil {
			return fmt.Errorf("MCP login (--mcp-token-file, --mcp-oidc-issuer, --mcp-oidc-audience, --mcp-public-url): %w", err)
		}
	}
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
	for _, o := range []client.Object{&v1alpha1.Session{}, &v1alpha1.SessionPool{}, &v1alpha1.AgentsChat{}} {
		if _, err := kube.GetCache().GetInformer(ctx, o, cache.BlockUntilSynced(false)); err != nil {
			return err
		}
	}
	// The cache is read by the requests that finish after the signal.
	alive, end := context.WithCancel(context.WithoutCancel(ctx))
	defer end()
	failed := make(chan error, 6)
	go func() {
		if err := kube.Start(alive); err != nil {
			failed <- err
		}
	}()
	if !kube.GetCache().WaitForCacheSync(ctx) {
		return errors.New("the cache did not sync")
	}

	backend := &api.Server{
		Client: kube.GetClient(), Reader: kube.GetAPIReader(), Queue: store, Archive: history,
		Wrapper: &wrapperclient.Client{}, AdminTokenFile: tokenFile, Namespaces: namespaces,
		DefaultHistoryHours: int32(*historyHours),
	}
	servers := []*http.Server{{
		Addr:              *listen,
		Handler:           backend.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		// Event streams lift the read and write deadlines of their own request.
		ReadTimeout:  30 * time.Second,
		WriteTimeout: time.Minute,
		IdleTimeout:  2 * time.Minute,
	}}
	endStreams(servers[0])
	if auth != nil {
		servers = append(servers, &http.Server{
			Addr:              *mcpListen,
			Handler:           auth.Handler(mcpserver.Handler(backend, commands)),
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			// A call may wait for a place and then run for the time of a tool.
			WriteTimeout:   90 * time.Second,
			MaxHeaderBytes: 64 << 10,
		})
	}
	if *chatListen != "" {
		servers = append(servers, &http.Server{
			Addr:              *chatListen,
			Handler:           backend.ChatHandler(key),
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      time.Minute,
			IdleTimeout:       2 * time.Minute,
			MaxHeaderBytes:    64 << 10,
		})
	}
	if *admissionListen != "" {
		certificate, err := certwatcher.New(filepath.Join(*admissionCerts, "tls.crt"), filepath.Join(*admissionCerts, "tls.key"))
		if err != nil {
			return fmt.Errorf("admission certificate (--admission-cert-dir): %w", err)
		}
		go func() {
			if err := certificate.Start(alive); err != nil {
				failed <- fmt.Errorf("admission certificate: %w", err)
			}
		}()
		servers = append(servers, &http.Server{
			Addr:         *admissionListen,
			Handler:      backend.AdmissionHandler(),
			TLSConfig:    &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: certificate.GetCertificate},
			ReadTimeout:  10 * time.Second,
			WriteTimeout: 30 * time.Second,
			// Above what the API server keeps an idle connection for: it repeats no POST.
			IdleTimeout:    2 * time.Minute,
			MaxHeaderBytes: 64 << 10,
		})
	}
	for _, s := range servers {
		listener, err := smallBuffers(ctx, s.Addr)
		if err != nil {
			return err
		}
		if s.TLSConfig != nil {
			listener = tls.NewListener(listener, s.TLSConfig)
		}
		s.Handler = drained(s.Handler)
		go func() { failed <- serve(ctx, s, listener, drainTime) }()
	}
	var errs []error
	for range servers {
		err := <-failed
		if ctx.Err() == nil {
			return err
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
