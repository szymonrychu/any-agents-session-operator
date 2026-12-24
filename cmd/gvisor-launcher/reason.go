package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// lastError is the message of the last error in the log of runsc, "" without one.
func lastError(log []byte) string {
	for _, line := range slices.Backward(bytes.Split(log, []byte("\n"))) {
		var entry struct{ Level, Msg string }
		if json.Unmarshal(line, &entry) == nil && entry.Level == "error" {
			return entry.Msg
		}
	}
	return ""
}

// hint names what of this container and node keeps gVisor from starting, below root ("/"; a
// folder in tests).
func hint(root string) string {
	read := func(name string) string {
		data, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			return ""
		}
		return strings.Trim(string(data), " \n\x00")
	}
	var found []string
	// An SELinux label has the form user:role:type:level.
	if profile := read("proc/self/attr/current"); profile != "" && !strings.HasPrefix(profile, "unconfined") && strings.Count(profile, ":") < 3 {
		name, _, _ := strings.Cut(profile, " (")
		found = append(found, "AppArmor profile "+name+" is on, gVisor needs appArmorProfile Unconfined")
	}
	for line := range strings.Lines(read("proc/self/status")) {
		if fields := strings.Fields(line); len(fields) == 2 && fields[0] == "Seccomp:" && fields[1] == "2" {
			found = append(found, "a seccomp filter is on, gVisor needs seccompProfile Unconfined")
		}
	}
	for _, node := range []struct{ setting, refuses string }{
		{"user.max_user_namespaces", "0"},
		{"kernel.unprivileged_userns_clone", "0"},
		{"kernel.apparmor_restrict_unprivileged_userns", "1"},
	} {
		if read("proc/sys/"+strings.ReplaceAll(node.setting, ".", "/")) == node.refuses {
			found = append(found, "the node refuses user namespaces: "+node.setting+" is "+node.refuses)
		}
	}
	return strings.Join(found, "; ")
}
