//go:build !unix

package transcript

import "io/fs"

// inodeOf has no inode to report here; the tailer then follows the path only.
func inodeOf(fs.FileInfo) uint64 { return 0 }
