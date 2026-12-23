//go:build unix

package transcript

import (
	"io/fs"
	"syscall"
)

func inodeOf(st fs.FileInfo) uint64 {
	if sys, ok := st.Sys().(*syscall.Stat_t); ok {
		return sys.Ino
	}
	return 0
}
