package storage

import "golang.org/x/sys/unix"

// clonePlatform makes dst a copy-on-write clone of src (APFS).
func clonePlatform(src, dst string) error { return unix.Clonefile(src, dst, unix.CLONE_NOFOLLOW) }
