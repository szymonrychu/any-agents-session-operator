package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
)

// What a stop takes; the chart's terminationGracePeriodSeconds is above their sum.
const (
	// drainTime is how long a copy goes on accepting, until the Services have dropped it.
	drainTime = 5 * time.Second
	// finishTime is for what is in flight then: no answer of the API may take longer.
	finishTime = time.Minute
)

// serve runs server on listener. Once ctx ends it is not ready and closes each connection
// after its answer, but goes on accepting for drain; then what is in flight may finish.
func serve(ctx context.Context, server *http.Server, listener net.Listener, drain time.Duration) error {
	next := server.Handler
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ctx.Err() != nil {
			w.Header().Set("Connection", "close")
			if r.URL.Path == "/readyz" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	time.Sleep(drain)
	shutdown, cancel := context.WithTimeout(context.Background(), finishTime)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		slog.Warn("requests cut off by the shutdown", "err", err)
		return server.Close()
	}
	return nil
}

// endStreams has the event streams of server end once it has stopped accepting, so that their
// clients resume on another copy.
func endStreams(server *http.Server) {
	streams, end := context.WithCancel(context.Background())
	next := server.Handler
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/events" {
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			defer context.AfterFunc(streams, cancel)()
			r = r.WithContext(ctx)
		}
		next.ServeHTTP(w, r)
	})
	server.RegisterOnShutdown(end)
}

// elect sets the leader election of options up with a lock that runManager can give up.
// The manager waits for all it runs without a limit: a lease is never given up while some of
// it may go on, and a process that is killed leaves the lease to expire.
func elect(options *ctrl.Options, cfg *rest.Config) (resourcelock.Interface, error) {
	options.GracefulShutdownTimeout = ptr.To(time.Duration(-1))
	if !options.LeaderElection {
		return nil, nil
	}
	host, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("leader election: %w", err)
	}
	lock, err := resourcelock.NewFromKubeconfig(resourcelock.LeasesResourceLock,
		options.LeaderElectionNamespace, options.LeaderElectionID,
		resourcelock.ResourceLockConfig{Identity: host + "_" + string(uuid.NewUUID())}, cfg, 10*time.Second)
	if err != nil {
		return nil, fmt.Errorf("leader election: %w", err)
	}
	options.LeaderElectionResourceLockInterface = lock
	return lock, nil
}

// runManager runs mgr until ctx ends and then gives the lease up, so another copy leads at
// once. Not LeaderElectionReleaseOnCancel: that also releases a lease that could not be
// renewed, while the work of the leader still runs.
func runManager(ctx context.Context, mgr ctrl.Manager, lock resourcelock.Interface) error {
	// It returns nil only after a stop, with everything it ran and its elector ended.
	if err := mgr.Start(ctx); err != nil || lock == nil {
		return err
	}
	release, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	held, _, err := lock.Get(release)
	if err == nil && held.HolderIdentity == lock.Identity() {
		now := metav1.Now()
		err = lock.Update(release, resourcelock.LeaderElectionRecord{
			LeaderTransitions: held.LeaderTransitions, LeaseDurationSeconds: 1, AcquireTime: now, RenewTime: now,
		})
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		slog.Warn("the lease is left to expire", "err", err)
	}
	return nil
}
