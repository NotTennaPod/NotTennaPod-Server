//go:build !darwin && !linux

package storage

import "errors"

// clonePlatform: no copy-on-write clone here; the caller copies.
func clonePlatform(src, dst string) error {
	return errors.New("storage: no file clones on this platform")
}
