package hist

import (
	"testing"
	"time"
)

func TestQuantilesAreWithinFivePercent(t *testing.T) {
	var h H
	for i := 1; i <= 1000; i++ {
		h.Add(time.Duration(i) * time.Millisecond)
	}
	c := h.Snapshot()
	for _, tc := range []struct {
		q    float64
		want time.Duration
	}{{0.5, 500 * time.Millisecond}, {0.99, 990 * time.Millisecond}, {1, 1000 * time.Millisecond}} {
		got := Quantile(c, tc.q)
		if got < tc.want || float64(got) > float64(tc.want)*1.051 {
			t.Errorf("q %.2f: got %v, want %v to 5%% above it", tc.q, got, tc.want)
		}
	}
}

func TestTakeEmptiesAndMergeAdds(t *testing.T) {
	var h H
	h.Add(time.Millisecond)
	h.Add(2 * time.Millisecond)
	first := h.Take()
	if Count(first) != 2 || Count(h.Snapshot()) != 0 {
		t.Fatalf("take: %d then %d", Count(first), Count(h.Snapshot()))
	}
	h.Add(time.Second)
	all := Merge(Merge(nil, first), h.Take())
	if Count(all) != 3 {
		t.Fatalf("merged count %d", Count(all))
	}
	if Quantile(nil, 0.5) != 0 {
		t.Fatal("empty histogram should give 0")
	}
}
