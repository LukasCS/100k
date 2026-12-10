//go:build !unix

package lobby

// FDLimit returns 0 where the system has no per-process limit on open files.
func FDLimit() uint64 { return 0 }

// RaiseFDLimit does nothing where there is no such limit.
func RaiseFDLimit() (soft, hard uint64) { return 0, 0 }
