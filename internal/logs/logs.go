// Package logs makes every log line of a process a JSON object.
package logs

import (
	"io"
	"log/slog"

	"github.com/go-logr/logr"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
)

// Setup makes a JSON logger on w the default of slog, of the standard log package, of klog
// and of controller-runtime.
func Setup(w io.Writer, component string) {
	logger := slog.New(slog.NewJSONHandler(w, nil)).With("component", component)
	slog.SetDefault(logger)
	klog.SetSlogLogger(logger)
	ctrl.SetLogger(logr.FromSlogHandler(logger.Handler()))
}
