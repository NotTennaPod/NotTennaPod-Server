package storage

import "syscall"

// birthTime is the file's birth time (APFS and HFS+ record one).
func birthTime(_ string, st *syscall.Stat_t) int64 {
	return st.Birthtimespec.Sec*1_000_000_000 + st.Birthtimespec.Nsec
}
