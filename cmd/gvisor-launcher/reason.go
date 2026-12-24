package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
)

// lastError is what the log of runsc says went wrong, "" without an error: the first error, which
// has the cause, and the last one. runsc writes no line break between its entries.
func lastError(log []byte) string {
	var first, last string
	entries := json.NewDecoder(bytes.NewReader(log))
	for {
		var entry struct{ Level, Msg string }
		// A broken tail ends the reading and keeps what came before.
		if entries.Decode(&entry) != nil {
			break
		}
		if entry.Level == "error" {
			first, last = cmp.Or(first, entry.Msg), entry.Msg
		}
	}
	if first == last {
		return first
	}
	return first + "; " + last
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
