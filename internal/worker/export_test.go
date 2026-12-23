package worker

import (
	"context"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
)

// Report is what the follower makes of the archived events of a run.
func Report(ctx context.Context, o Options, ref controller.SessionRef) (controller.RunReport, error) {
	return (&follower{Options: o}).Report(ctx, ref)
}

// Resume is what the dispatcher does with an ended Session that has pending messages.
func Resume(ctx context.Context, o Options, s *v1alpha1.Session) error {
	return (&dispatcher{Options: o}).resume(ctx, s)
}

// Recover is what the follower settles when a run ends.
func Recover(ctx context.Context, o Options, ref controller.SessionRef) (bool, error) {
	return (&follower{Options: o}).Recover(ctx, ref, false)
}
