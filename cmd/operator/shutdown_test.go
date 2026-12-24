package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func TestAStoppingServerLosesNoRequest(t *testing.T) {
	asked, answer := make(chan struct{}), make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/slow":
			close(asked)
			select {
			case <-answer:
			case <-r.Context().Done():
				w.WriteHeader(http.StatusInternalServerError)
			}
		case "/v1/events":
			w.WriteHeader(http.StatusOK)
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
		}
	})}
	endStreams(server)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, signal := context.WithCancel(context.Background())
	defer signal()
	stopped := make(chan error, 1)
	go func() { stopped <- serve(ctx, server, listener, time.Second) }()

	client := &http.Client{Timeout: time.Minute, Transport: &http.Transport{DisableKeepAlives: true}}
	get := func(path string) *http.Response {
		res, err := client.Get("http://" + listener.Addr().String() + path)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	stream := get("/v1/events")
	defer func() { _ = stream.Body.Close() }()
	slow := make(chan int, 1)
	go func() {
		res, err := client.Get("http://" + listener.Addr().String() + "/slow")
		if err != nil {
			t.Error(err)
			slow <- 0
			return
		}
		_ = res.Body.Close()
		slow <- res.StatusCode
	}()
	<-asked

	signal()
	ready := get("/readyz")
	_ = ready.Body.Close()
	if ready.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("readyz after the signal: %d", ready.StatusCode)
	}
	other := get("/")
	_ = other.Body.Close()
	if other.StatusCode != http.StatusOK || !other.Close {
		t.Errorf("a new request after the signal: %d, close %t", other.StatusCode, other.Close)
	}
	// The stream ends cleanly while the slow request is still in flight.
	if _, err := io.ReadAll(stream.Body); err != nil {
		t.Errorf("the stream: %v", err)
	}
	close(answer)
	if status := <-slow; status != http.StatusOK {
		t.Errorf("the request in flight: %d", status)
	}
	if err := <-stopped; err != nil {
		t.Errorf("serve: %v", err)
	}
}

func TestACleanStopGivesTheLeaseUp(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set: use mise run test")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })

	options := ctrl.Options{
		Metrics: metricsserver.Options{BindAddress: "0"}, LeaderElection: true,
		LeaderElectionID: "stop", LeaderElectionNamespace: "default",
	}
	lock, err := elect(&options, cfg)
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := ctrl.NewManager(cfg, options)
	if err != nil {
		t.Fatal(err)
	}
	kube, err := client.New(cfg, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	holder := func() string {
		var lease coordinationv1.Lease
		if err := kube.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "stop"}, &lease); err != nil {
			t.Error(err)
		}
		if lease.Spec.HolderIdentity == nil {
			return ""
		}
		return *lease.Spec.HolderIdentity
	}
	leading := make(chan struct{})
	var ended atomic.Bool
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		close(leading)
		<-ctx.Done()
		// Work that outlasts the signal: the lease is still held while it runs.
		time.Sleep(time.Second)
		if holder() == "" {
			t.Error("the lease was given up while the leader still worked")
		}
		ended.Store(true)
		return nil
	})); err != nil {
		t.Fatal(err)
	}
	ctx, signal := context.WithCancel(context.Background())
	defer signal()
	stopped := make(chan error, 1)
	go func() { stopped <- runManager(ctx, mgr, lock) }()
	<-leading
	signal()
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if !ended.Load() {
		t.Error("the leader's work had not ended")
	}
	if h := holder(); h != "" {
		t.Errorf("the lease is held by %s", h)
	}
}
