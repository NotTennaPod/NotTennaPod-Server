// Package testseed selects the extra history exercised by a release.
package testseed

import (
	"os"
	"slices"
	"strconv"
)

// WithExtra keeps every fixed seed. The Makefile prints the extra seed so
// the same history can be replayed by setting NTP_EXTRA_SEED on go test.
func WithExtra(fixed ...uint64) []uint64 {
	raw := os.Getenv("NTP_EXTRA_SEED")
	if raw == "" {
		return fixed
	}
	seed, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		panic("NTP_EXTRA_SEED: " + err.Error())
	}
	if slices.Contains(fixed, seed) {
		return fixed
	}
	return append(fixed, seed)
}
