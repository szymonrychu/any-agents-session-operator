package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const mountinfo = `10 1 0:84 / / rw,relatime - overlay overlay rw
11 10 0:88 / /proc rw,nosuid - proc proc rw
12 11 0:95 / /proc/acpi ro - tmpfs tmpfs ro
13 10 0:90 / /dev rw,nosuid - tmpfs tmpfs rw
14 13 0:82 / /dev/shm rw - tmpfs shm rw
15 13 8:1 /x /dev/termination-log rw - ext4 /dev/sda1 rw
16 10 0:87 / /sys ro - sysfs sysfs ro
17 10 0:81 / /aaso/gvisor ro - overlay overlay rw
18 10 0:83 / /aaso/run rw - tmpfs tmpfs rw
19 10 8:1 /cm /etc/claude-code ro,relatime - ext4 /dev/sda1 rw
20 10 8:2 / /workspace rw - ext4 /dev/rbd0 rw
21 20 8:2 /s /workspace/a\040b ro - ext4 /dev/rbd0 rw
22 10 8:1 /f /usr/local/bin/tool ro - ext4 /dev/sda1 rw
23 10 8:1 /h /etc/hosts rw - ext4 /dev/sda1 rw
24 10 0:80 / /img ro - overlay overlay rw
25 11 0:95 /null /proc/kcore rw - tmpfs tmpfs rw
26 14 8:1 /v /dev/shm/x rw - ext4 /dev/sda1 rw
27 13 0:99 / /dev/x ro - tmpfs tmpfs rw
28 11 8:1 /m /proc/meminfo ro - ext4 /dev/sda1 rw
29 16 8:1 /v /sys/x rw - ext4 /dev/sda1 rw
`

func bind(path, mode string) mount {
	return mount{Destination: path, Type: "bind", Source: path, Options: []string{"rbind", mode}}
}

func TestMounts(t *testing.T) {
	proc := mount{Destination: "/proc", Type: "proc", Source: "proc"}
	hidden := mount{Destination: "/aaso", Type: "tmpfs", Source: "tmpfs"}
	want := []mount{
		proc,
		{Destination: "/dev/shm", Type: "tmpfs", Source: "tmpfs"},
		bind("/tmp", "rw"),
		bind("/etc/claude-code", "ro"),
		bind("/workspace", "rw"),
		bind("/workspace/a b", "ro"),
		bind("/usr/local/bin/tool", "ro"),
		bind("/etc/hosts", "rw"),
		bind("/img", "ro"),
		bind("/dev/shm/x", "rw"),
		bind("/dev/x", "ro"),
		bind("/proc/meminfo", "ro"),
		bind("/sys/x", "rw"),
		hidden,
	}
	got, readOnly, err := mounts(mountinfo)
	if err != nil || readOnly || !reflect.DeepEqual(got, want) {
		t.Errorf("mounts = %+v, root read-only %v, %v\nwant %+v", got, readOnly, err, want)
	}

	got, readOnly, err = mounts(`10 1 0:84 / / ro - overlay overlay rw
20 10 8:1 /t /tmp rw - ext4 /dev/sda1 rw
21 10 8:1 /s /dev/shm rw - ext4 /dev/sda1 rw
`)
	want = []mount{proc, bind("/tmp", "rw"), bind("/dev/shm", "rw"), hidden}
	if err != nil || !readOnly || !reflect.DeepEqual(got, want) {
		t.Errorf("mounts = %+v, root read-only %v, %v\nwant %+v", got, readOnly, err, want)
	}

	if _, _, err := mounts(mountinfo[:strings.Index(mountinfo, "/etc/claude-code")+4]); err == nil {
		t.Error("a line cut in the middle is no error")
	}
}

// runsc writes its entries with no line break between them.
func TestLastError(t *testing.T) {
	const cause, end = `{"msg":"cause","level":"error"}`, `{"msg":"end","level":"error"}`
	for log, want := range map[string]string{
		cause:                             "cause",
		cause + end:                       "cause; end",
		cause + end + `{"msg":"cut","lev`: "cause; end",
	} {
		if got := lastError([]byte(log)); got != want {
			t.Errorf("lastError(%q) = %q, want %q", log, got, want)
		}
	}
}

func TestHint(t *testing.T) {
	root := func(files map[string]string) string {
		dir := t.TempDir()
		for name, text := range files {
			path := filepath.Join(dir, name)
			if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	got := hint(root(map[string]string{
		"proc/self/attr/current":            "cri-containerd.apparmor.d (enforce)\n",
		"proc/self/status":                  "Name:\tlauncher\nSeccomp:\t2\nSeccomp_filters:\t1\n",
		"proc/sys/user/max_user_namespaces": "0\n",
	}))
	want := "AppArmor profile cri-containerd.apparmor.d is on, gVisor needs appArmorProfile Unconfined; " +
		"a seccomp filter is on, gVisor needs seccompProfile Unconfined; " +
		"the node refuses user namespaces: user.max_user_namespaces is 0"
	if got != want {
		t.Errorf("hint = %q, want %q", got, want)
	}
	if got := hint(root(map[string]string{
		"proc/self/attr/current":                                "unconfined\n",
		"proc/self/status":                                      "Seccomp:\t0\n",
		"proc/sys/user/max_user_namespaces":                     "15000\n",
		"proc/sys/kernel/unprivileged_userns_clone":             "1\n",
		"proc/sys/kernel/apparmor_restrict_unprivileged_userns": "0\n",
	})); got != "" {
		t.Errorf("hint = %q, want none", got)
	}
	if got := hint(root(map[string]string{"proc/self/attr/current": "system_u:system_r:container_t:s0:c1,c2\n"})); got != "" {
		t.Errorf("hint for an SELinux label = %q, want none", got)
	}
}
