//go:build !linux

package pty

// waitExited is not available here: the process group of an exited child is left alone.
func waitExited(int) bool { return false }
