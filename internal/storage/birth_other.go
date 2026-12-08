//go:build !linux && !darwin

package storage

import "syscall"

// birthTime is unknown here: the identity is the inode alone.
func birthTime(string, *syscall.Stat_t) int64 { return 0 }
