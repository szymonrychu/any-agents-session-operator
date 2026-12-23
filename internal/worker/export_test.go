package worker

import (
	"context"

	"github.com/szymonrychu/any-agents-session-operator/internal/controller"
)

// Report is what the follower makes of the archived events of a run.
func Report(ctx context.Context, o Options, ref controller.SessionRef) (controller.RunReport, error) {
	return (&follower{Options: o}).Report(ctx, ref)
}
