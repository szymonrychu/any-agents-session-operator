package main

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

type mount struct {
	Destination string   `json:"destination"`
	Type        string   `json:"type"`
	Source      string   `json:"source"`
	Options     []string `json:"options,omitempty"`
}

var unescape = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

// within reports whether path is dir or lies below it.
func within(path, dir string) bool { return path == dir || strings.HasPrefix(path, dir+"/") }

// mounts turns /proc/self/mountinfo into the mounts of the sandbox. rootReadOnly is that of "/".
func mounts(mountinfo string) (list []mount, rootReadOnly bool, err error) {
	var binds []mount
	sharedMemory, temp := false, false
	for line := range strings.Lines(mountinfo) {
		before, after, found := strings.Cut(strings.TrimSuffix(line, "\n"), " - ")
		fields, filesystem := strings.Split(before, " "), strings.Split(after, " ")
		if !found || len(fields) < 6 || len(filesystem) < 3 {
			return nil, false, fmt.Errorf("unreadable line in mountinfo: %q", line)
		}
		path := unescape.Replace(fields[4])
		mode := "rw"
		if slices.Contains(strings.Split(fields[5], ","), "ro") {
			mode = "ro"
		}
		if path == "/" {
			rootReadOnly = mode == "ro"
			continue
		}
		// gVisor has its own of these; /dev/shm is the Agent's unless it is the kubelet's.
		if path == "/dev/shm" && filesystem[1] != "shm" {
			sharedMemory = true
		} else if within(path, "/proc") || within(path, "/sys") || within(path, "/dev") || within(path, reserved) {
			continue
		}
		temp = temp || path == "/tmp"
		binds = append(binds, mount{Destination: path, Type: "bind", Source: path, Options: []string{"rbind", mode}})
	}

	list = []mount{{Destination: "/proc", Type: "proc", Source: "proc"}}
	if !sharedMemory {
		list = append(list, mount{Destination: "/dev/shm", Type: "tmpfs", Source: "tmpfs"})
	}
	// gVisor would mount an empty /tmp of its own over the container's.
	if !temp {
		mode := "rw"
		if rootReadOnly {
			mode = "ro"
		}
		list = append(list, mount{Destination: "/tmp", Type: "bind", Source: "/tmp", Options: []string{"rbind", mode}})
	}
	list = append(list, binds...)
	return append(list, mount{Destination: reserved, Type: "tmpfs", Source: "tmpfs"}), rootReadOnly, nil
}

// process is what the sandboxed command takes over from the launcher.
type process struct {
	args, env     []string
	cwd, hostname string
	uid, gid      int
}

type object = map[string]any

// config is the OCI configuration of the sandbox.
func config(p process, list []mount, rootReadOnly bool) ([]byte, error) {
	var namespaces []object
	for _, kind := range []string{"pid", "ipc", "uts", "mount", "user"} {
		namespaces = append(namespaces, object{"type": kind})
	}
	self := func(id int) []object { return []object{{"containerID": id, "hostID": id, "size": 1}} }
	return json.Marshal(object{
		"ociVersion": "1.0.2",
		"process": object{
			"user":            object{"uid": p.uid, "gid": p.gid},
			"args":            p.args,
			"env":             p.env,
			"cwd":             p.cwd,
			"capabilities":    object{},
			"noNewPrivileges": true,
		},
		"root":     object{"path": "/", "readonly": rootReadOnly},
		"hostname": p.hostname,
		"mounts":   list,
		"linux":    object{"namespaces": namespaces, "uidMappings": self(p.uid), "gidMappings": self(p.gid)},
	})
}
