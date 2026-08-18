package stats

import (
	"sync"
	"testing"
)

func TestCacheRecordIsSafeUnderConcurrentWrites(t *testing.T) {
	c := NewCache()
	const writers = 100
	var wg sync.WaitGroup
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.Record("account", 2)
		}()
	}
	wg.Wait()

	got := c.Get("account")
	if got.CallCount != writers || got.TotalDurationSec != writers*2 {
		t.Fatalf("got %+v, want %d calls and %d seconds", got, writers, writers*2)
	}
}

func TestCacheReplaceRestoresDurableSnapshot(t *testing.T) {
	c := NewCache()
	c.Record("stale", 1)
	c.Replace(map[string]AccountStats{"account": {CallCount: 4, TotalDurationSec: 60}})

	if got := c.Get("account"); got != (AccountStats{CallCount: 4, TotalDurationSec: 60}) {
		t.Fatalf("got %+v", got)
	}
	if got := c.Get("stale"); got != (AccountStats{}) {
		t.Fatalf("stale entry survived: %+v", got)
	}
}
