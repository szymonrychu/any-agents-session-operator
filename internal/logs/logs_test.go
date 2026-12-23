package logs

import (
	"bytes"
	"encoding/json"
	"flag"
	"io"
	"log"
	"log/slog"
	"strings"
	"testing"

	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
)

// The controller-runtime logger takes its sink once per process.
var out bytes.Buffer

func TestEveryLineIsJSON(t *testing.T) {
	out.Reset()
	Setup(&out, "test")

	slog.Info("from slog")
	log.Print("from log")
	klog.Info("from klog")
	ctrl.Log.Info("from controller-runtime")
	flags := flag.NewFlagSet("x", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	slog.Error("failed", "err", flags.Parse([]string{"--nope"}))

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 5 {
		t.Fatalf("want 5 lines, got %d: %s", len(lines), &out)
	}
	for _, line := range lines {
		var got map[string]any
		if err := json.Unmarshal([]byte(line), &got); err != nil {
			t.Fatalf("not JSON: %q", line)
		}
		if got["component"] != "test" {
			t.Errorf("component missing: %s", line)
		}
	}
}
