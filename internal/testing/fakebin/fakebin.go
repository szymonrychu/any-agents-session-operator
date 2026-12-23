// Package fakebin builds the fake claude (internal/testing/fakeclaude) for tests.
package fakebin

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
)

// Build compiles the fake claude into a temp dir and returns its path and a cleanup function.
// Call it from TestMain.
func Build() (path string, cleanup func(), err error) {
	dir, err := os.MkdirTemp("", "fakeclaude-")
	if err != nil {
		return "", nil, err
	}
	cleanup = func() { _ = os.RemoveAll(dir) }
	_, self, _, _ := runtime.Caller(0)
	pkg := filepath.Join(filepath.Dir(self), "..", "fakeclaude")
	path = filepath.Join(dir, "claude")
	cmd := exec.Command("go", "build", "-o", path, ".")
	cmd.Dir = pkg
	if out, err := cmd.CombinedOutput(); err != nil {
		cleanup()
		return "", nil, fmt.Errorf("building fake claude: %w\n%s", err, out)
	}
	return path, cleanup, nil
}
