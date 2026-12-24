package worker

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
)

// Report is what the follower makes of the archived events of a run.
func Report(ctx context.Context, o Options, ref controller.SessionRef) (controller.RunReport, error) {
	return (&follower{Options: o}).Report(ctx, ref)
}

// Resume is what the dispatcher does with a Session that waits without a place in the queue.
func Resume(ctx context.Context, o Options, s *v1alpha1.Session) error {
	return (&dispatcher{Options: o}).waiting(ctx, s)
}

// Recover is what the follower settles when a run ends.
func Recover(ctx context.Context, o Options, ref controller.SessionRef) (bool, error) {
	return (&follower{Options: o}).Recover(ctx, ref, false)
}

// Cleaner is the reconciler that expires Sessions and erases what deleted ones left.
func Cleaner(o Options, c client.Client) reconcile.Reconciler {
	return &cleaner{Options: o, client: c, reader: c}
}

// EraseDue is one pass of the hourly clean-up of the history.
func EraseDue(ctx context.Context, o Options, c client.Client) error {
	return (&cleaner{Options: o, client: c, reader: c}).eraseDue(ctx)
}
