// Package hist is a lock-free latency histogram with buckets 5 percent wide,
// from 1 microsecond to about 10 minutes.
package hist

import (
	"math"
	"sync/atomic"
	"time"
)

// Buckets is the number of buckets. Bucket i holds values below 1.05^(i+1) microseconds.
const Buckets = 420

var logStep = math.Log(1.05)

// H is a histogram. The zero value is ready to use.
type H struct {
	b [Buckets]atomic.Uint64
}

func index(d time.Duration) int {
	us := float64(d) / float64(time.Microsecond)
	if us < 1 {
		return 0
	}
	i := int(math.Log(us) / logStep)
	if i >= Buckets {
		i = Buckets - 1
	}
	return i
}

// Upper returns the upper edge of bucket i.
func Upper(i int) time.Duration {
	return time.Duration(math.Pow(1.05, float64(i+1)) * float64(time.Microsecond))
}

// Add records one value.
func (h *H) Add(d time.Duration) { h.b[index(d)].Add(1) }

// Take returns the counts and sets them to zero.
func (h *H) Take() []uint64 {
	out := make([]uint64, Buckets)
	for i := range h.b {
		out[i] = h.b[i].Swap(0)
	}
	return out
}

// Snapshot returns the counts without changing them.
func (h *H) Snapshot() []uint64 {
	out := make([]uint64, Buckets)
	for i := range h.b {
		out[i] = h.b[i].Load()
	}
	return out
}

// Merge adds counts into dst (which must have Buckets entries, or be nil).
func Merge(dst, src []uint64) []uint64 {
	if dst == nil {
		dst = make([]uint64, Buckets)
	}
	for i := 0; i < len(src) && i < len(dst); i++ {
		dst[i] += src[i]
	}
	return dst
}

// Count returns the total number of values.
func Count(c []uint64) uint64 {
	var n uint64
	for _, v := range c {
		n += v
	}
	return n
}

// Quantile returns the upper edge of the bucket that holds quantile q (0..1),
// so the true value is at most 5 percent lower. It returns 0 for no data.
func Quantile(c []uint64, q float64) time.Duration {
	n := Count(c)
	if n == 0 {
		return 0
	}
	rank := uint64(math.Ceil(q * float64(n)))
	if rank == 0 {
		rank = 1
	}
	var seen uint64
	for i, v := range c {
		seen += v
		if seen >= rank {
			return Upper(i)
		}
	}
	return Upper(len(c) - 1)
}
