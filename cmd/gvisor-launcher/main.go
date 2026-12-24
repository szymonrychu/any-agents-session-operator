// Command gvisor-launcher runs the command of its arguments inside gVisor, with the mounts,
// environment, folder, host name and ids it has itself.
package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

const (
	runDir    = "/aaso/run"
	reserved  = "/aaso"
	exitNoRun = 128

	sandbox    = "agent"
	rootFlag   = "--root=" + runDir
	logFile    = runDir + "/runsc.log"
	maxMessage = 1000
)

func main() {
	code, err := run()
	var reason string
	switch {
	case err != nil:
		code, reason = exitNoRun, err.Error()
	case code == exitNoRun:
		// Without an error in the log the code is the command's own.
		log, _ := os.ReadFile(logFile)
		reason = lastError(log)
	}
	if reason != "" {
		report(reason)
	}
	os.Exit(code)
}

func report(reason string) {
	why := hint("/")
	if why == "" && strings.Contains(reason, "the sandbox exited before the container started") {
		why = "check AppArmor, then seccomp, then user namespaces"
	}
	if why != "" {
		why = "; " + why
	}
	const start = "gVisor did not start: "
	reason = reason[:min(len(reason), maxMessage-len(start)-len(why))]
	message := start + strings.ToValidUTF8(reason, "") + why
	_ = os.WriteFile("/dev/termination-log", []byte(message), 0o644)
	slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error(message, "component", "gvisor-launcher")
}

// run starts the sandbox and gives the exit code of runsc.
func run() (int, error) {
	// Before anything else: a stop must not end the launcher while the sandbox is coming up.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)

	self, err := os.Executable()
	if err != nil {
		return 0, err
	}
	bundle := runDir + "/bundle"
	if err := write(bundle); err != nil {
		return 0, err
	}
	runsc := filepath.Join(filepath.Dir(self), "runsc")
	cmd := exec.Command(runsc, rootFlag, "--log="+logFile, "--log-format=json", "--ignore-cgroups",
		"--network=host", "--overlay2=none", "--host-settings=ignore", "run", "--bundle="+bundle, sandbox)
	// Empty, not nil: the Agent's environment is for the sandboxed command and must not change gVisor.
	cmd.Env = []string{}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	ended := make(chan error, 1)
	go func() { ended <- cmd.Wait() }()

	// runsc run passes no signal on, and a signal can come before the sandbox is up.
	var received os.Signal
	var again <-chan time.Time
	for {
		select {
		case received = <-stop:
		case <-again:
		case err := <-ended:
			var exit *exec.ExitError
			if err != nil && !errors.As(err, &exit) {
				return 0, err
			}
			status := cmd.ProcessState.Sys().(syscall.WaitStatus)
			if status.Signaled() {
				return 128 + int(status.Signal()), nil
			}
			return status.ExitStatus(), nil
		}
		again = nil
		kill := exec.Command(runsc, rootFlag, "kill", sandbox, fmt.Sprint(int(received.(syscall.Signal))))
		kill.Env = []string{}
		if kill.Run() != nil {
			again = time.After(100 * time.Millisecond)
		}
	}
}

// write puts the configuration of the sandbox into the bundle folder.
func write(bundle string) error {
	info, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return err
	}
	list, rootReadOnly, err := mounts(string(info))
	if err != nil {
		return err
	}
	if _, err := os.Stat("/tmp"); errors.Is(err, os.ErrNotExist) {
		list = slices.DeleteFunc(list, func(m mount) bool { return m.Destination == "/tmp" })
	}
	p := process{args: os.Args[1:], env: os.Environ(), uid: os.Getuid(), gid: os.Getgid()}
	if p.cwd, err = os.Getwd(); err != nil {
		return err
	}
	if p.hostname, err = os.Hostname(); err != nil {
		return err
	}
	data, err := config(p, list, rootReadOnly)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(bundle, 0o700); err != nil {
		return err
	}
	return os.WriteFile(bundle+"/config.json", data, 0o600)
}
