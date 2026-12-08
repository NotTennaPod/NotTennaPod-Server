package storage

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// birthTime is the file's birth time from statx (ext4, btrfs, XFS and
// overlayfs over them record one); 0 where the kernel or filesystem gives
// none.
func birthTime(path string, _ *syscall.Stat_t) int64 {
	var sx unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_STATX_SYNC_AS_STAT, unix.STATX_BTIME, &sx); err != nil || sx.Mask&unix.STATX_BTIME == 0 {
		return 0
	}
	return sx.Btime.Sec*1_000_000_000 + int64(sx.Btime.Nsec)
}
