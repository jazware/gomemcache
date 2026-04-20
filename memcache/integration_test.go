//go:build integration
// +build integration

/*
Copyright 2024 The gomemcache AUTHORS

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package memcache

import (
	"fmt"
	"net"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testAddrs returns the cluster addresses configured via GOMEMCACHE_TEST_ADDRS
// (comma-separated). Skips the test if the env var is unset or any listed
// server is unreachable. These tests exercise the pipelined cross-server
// fan-out, so point GOMEMCACHE_TEST_ADDRS at multiple memcached instances,
// e.g.
//
//	GOMEMCACHE_TEST_ADDRS=localhost:11211,localhost:11212,localhost:11213 \
//	    go test -tags=integration ./memcache/...
func testAddrs(tb testing.TB) []string {
	tb.Helper()
	v := os.Getenv("GOMEMCACHE_TEST_ADDRS")
	if v == "" {
		tb.Skip("set GOMEMCACHE_TEST_ADDRS=host:port[,host:port...] to run integration tests")
	}
	addrs := strings.Split(v, ",")
	reachable := make([]string, 0, len(addrs))
	for _, a := range addrs {
		c, err := net.DialTimeout("tcp", a, 500*time.Millisecond)
		if err != nil {
			continue
		}
		c.Close()
		reachable = append(reachable, a)
	}
	if len(reachable) == 0 {
		tb.Skipf("no reachable memcached servers from %v", addrs)
	}
	if len(reachable) != len(addrs) {
		tb.Fatalf("expected all of %v reachable, only got %v", addrs, reachable)
	}
	return reachable
}

// newClusterClient builds a Client pointed at the 3-node cluster with a
// generous write buffer so large pipelines flush in one go.
func newClusterClient(tb testing.TB) *Client {
	tb.Helper()
	addrs := testAddrs(tb)
	c := New(addrs...)
	c.Timeout = 5 * time.Second
	c.WriteBufferSize = 256 << 10
	c.MaxIdleConns = 16
	return c
}

func flushCluster(tb testing.TB, c *Client) {
	tb.Helper()
	if err := c.FlushAll(); err != nil {
		tb.Fatalf("flush_all: %v", err)
	}
}

// --- Correctness ----------------------------------------------------------

func TestIntegrationBasicOps(t *testing.T) {
	c := newClusterClient(t)
	flushCluster(t, c)

	if err := c.Set(&Item{Key: "basic-k", Value: []byte("hello")}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	it, err := c.Get("basic-k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(it.Value) != "hello" {
		t.Fatalf("value = %q", it.Value)
	}
	if err := c.Delete("basic-k"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := c.Get("basic-k"); err != ErrCacheMiss {
		t.Fatalf("post-delete: want miss, got %v", err)
	}
}

func TestIntegrationPipelineMixedAcrossShards(t *testing.T) {
	c := newClusterClient(t)
	flushCluster(t, c)

	// Enough varied keys to hit all three servers via CRC32 sharding.
	const N = 60
	keys := make([]string, N)
	for i := 0; i < N; i++ {
		keys[i] = fmt.Sprintf("shardy-%d", i)
	}

	// Pre-seed half.
	p0 := c.Pipeline()
	for i := 0; i < N/2; i++ {
		p0.Set(&Item{Key: keys[i], Value: []byte(keys[i])})
	}
	if err := p0.Execute(); err != nil {
		t.Fatalf("seed execute: %v", err)
	}

	// Mixed pipeline: set the rest, get existing, delete a few, touch others,
	// all in one Execute. Drives fan-out across all three shards.
	p := c.Pipeline()
	setRs := make([]*SetResult, 0, N/2)
	for i := N / 2; i < N; i++ {
		setRs = append(setRs, p.Set(&Item{Key: keys[i], Value: []byte(keys[i])}))
	}
	getRs := make([]*GetResult, 0, N/2)
	for i := 0; i < N/2; i++ {
		getRs = append(getRs, p.Get(keys[i]))
	}
	delRs := make([]*DeleteResult, 0, 5)
	for i := 0; i < 5; i++ {
		delRs = append(delRs, p.Delete(keys[i]))
	}
	touchRs := make([]*TouchResult, 0, 5)
	for i := 5; i < 10; i++ {
		touchRs = append(touchRs, p.Touch(keys[i], 120))
	}

	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}

	for i, r := range setRs {
		if err := r.Err(); err != nil {
			t.Errorf("set %d: %v", i, err)
		}
	}
	for i, r := range getRs {
		it, err := r.Result()
		if err != nil {
			t.Errorf("get %d: %v", i, err)
			continue
		}
		if string(it.Value) != keys[i] {
			t.Errorf("get %d: value = %q", i, it.Value)
		}
	}
	for i, r := range delRs {
		if err := r.Err(); err != nil {
			t.Errorf("delete %d: %v", i, err)
		}
	}
	for i, r := range touchRs {
		if err := r.Err(); err != nil {
			t.Errorf("touch %d: %v", i, err)
		}
	}
}

func TestIntegrationPipelineGetMulti(t *testing.T) {
	c := newClusterClient(t)
	flushCluster(t, c)

	const N = 1500
	keys := make([]string, N)
	want := make(map[string]string, N)
	items := make([]*Item, N)
	for i := 0; i < N; i++ {
		k := fmt.Sprintf("gm-%d", i)
		v := fmt.Sprintf("val-%d", i)
		keys[i] = k
		want[k] = v
		items[i] = &Item{Key: k, Value: []byte(v)}
	}
	if err := c.SetMulti(items); err != nil {
		t.Fatalf("SetMulti: %v", err)
	}

	p := c.Pipeline()
	gr := p.GetMulti(append(keys, "absent-1", "absent-2"))
	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}
	m, err := gr.Result()
	if err != nil {
		t.Fatalf("result: %v", err)
	}
	if len(m) != N {
		t.Fatalf("len(m) = %d, want %d", len(m), N)
	}
	for k, v := range want {
		it, ok := m[k]
		if !ok {
			t.Errorf("missing key %q", k)
			continue
		}
		if string(it.Value) != v {
			t.Errorf("%q = %q, want %q", k, it.Value, v)
		}
	}
}

func TestIntegrationBulkWrappers(t *testing.T) {
	c := newClusterClient(t)
	flushCluster(t, c)

	const N = 500
	items := make([]*Item, N)
	keys := make([]string, N)
	for i := 0; i < N; i++ {
		keys[i] = fmt.Sprintf("bulk-%d", i)
		items[i] = &Item{Key: keys[i], Value: []byte(keys[i])}
	}

	if err := c.SetMulti(items); err != nil {
		t.Fatalf("SetMulti: %v", err)
	}
	if err := c.TouchMulti(keys, 120); err != nil {
		t.Fatalf("TouchMulti: %v", err)
	}

	// Seed counters, then IncrementMulti.
	counters := map[string]uint64{}
	ctrOps := map[string]uint64{}
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("ctr-%d", i)
		if err := c.Set(&Item{Key: k, Value: []byte("0")}); err != nil {
			t.Fatalf("seed %s: %v", k, err)
		}
		counters[k] = uint64(i + 1)
		ctrOps[k] = uint64(i + 1)
	}
	out, err := c.IncrementMulti(ctrOps)
	if err != nil {
		t.Fatalf("IncrementMulti: %v", err)
	}
	for k, want := range counters {
		if out[k] != want {
			t.Errorf("%s = %d, want %d", k, out[k], want)
		}
	}

	if err := c.DeleteMulti(keys); err != nil {
		t.Fatalf("DeleteMulti: %v", err)
	}
}

func TestIntegrationConcurrentPipelines(t *testing.T) {
	c := newClusterClient(t)
	flushCluster(t, c)

	const (
		goroutines = 8
		perGo      = 250
	)
	var wg sync.WaitGroup
	var failures atomic.Int64
	for g := 0; g < goroutines; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := c.Pipeline()
			results := make([]*SetResult, perGo)
			for i := 0; i < perGo; i++ {
				results[i] = p.Set(&Item{
					Key:   fmt.Sprintf("conc-%d-%d", g, i),
					Value: []byte(fmt.Sprintf("v-%d-%d", g, i)),
				})
			}
			if err := p.Execute(); err != nil {
				t.Errorf("goroutine %d execute: %v", g, err)
				failures.Add(1)
				return
			}
			for i, r := range results {
				if err := r.Err(); err != nil {
					t.Errorf("goroutine %d set %d: %v", g, i, err)
					failures.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if failures.Load() != 0 {
		t.Fatalf("%d failures", failures.Load())
	}

	// Spot-check a few reads to ensure isolation between goroutines' pipelines.
	p := c.Pipeline()
	sample := []*GetResult{
		p.Get("conc-0-0"),
		p.Get(fmt.Sprintf("conc-%d-%d", goroutines-1, perGo-1)),
	}
	if err := p.Execute(); err != nil {
		t.Fatalf("verify execute: %v", err)
	}
	for i, r := range sample {
		if _, err := r.Result(); err != nil {
			t.Errorf("sample %d: %v", i, err)
		}
	}
}

// --- Performance ----------------------------------------------------------

func TestIntegrationPerformanceComparison(t *testing.T) {
	c := newClusterClient(t)
	flushCluster(t, c)

	n := 10_000
	if s := os.Getenv("GOMEMCACHE_PERF_N"); s != "" {
		var parsed int
		if _, err := fmt.Sscanf(s, "%d", &parsed); err == nil && parsed > 0 {
			n = parsed
		}
	}

	keys := make([]string, n)
	items := make([]*Item, n)
	for i := 0; i < n; i++ {
		keys[i] = fmt.Sprintf("perf-%d", i)
		items[i] = &Item{Key: keys[i], Value: []byte(fmt.Sprintf("payload-%d", i))}
	}

	t.Logf("=== Performance comparison: N=%d keys across %d-node cluster ===", n, len(testAddrs(t)))

	// -- Writes --
	flushCluster(t, c)
	serialSetDur := timeIt(func() {
		for _, it := range items {
			if err := c.Set(it); err != nil {
				t.Fatalf("serial Set: %v", err)
			}
		}
	})

	flushCluster(t, c)
	pipelinedSetDur := timeIt(func() {
		if err := c.SetMulti(items); err != nil {
			t.Fatalf("SetMulti: %v", err)
		}
	})

	reportRow(t, "Set", n, serialSetDur, pipelinedSetDur)

	// -- Reads (serial Get vs GetMulti) --
	// leave cluster populated from the pipelined set above
	serialGetDur := timeIt(func() {
		for _, k := range keys {
			if _, err := c.Get(k); err != nil {
				t.Fatalf("serial Get: %v", err)
			}
		}
	})

	pipelinedGetDur := timeIt(func() {
		got, err := c.GetMulti(keys)
		if err != nil {
			t.Fatalf("GetMulti: %v", err)
		}
		if len(got) != n {
			t.Fatalf("GetMulti returned %d items, want %d", len(got), n)
		}
	})

	reportRow(t, "Get", n, serialGetDur, pipelinedGetDur)

	// -- Reads via Pipeline (one Get per queued cmd; worst case for Pipeline API) --
	pipelinedGetCmdDur := timeIt(func() {
		p := c.Pipeline()
		rs := make([]*GetResult, n)
		for i, k := range keys {
			rs[i] = p.Get(k)
		}
		if err := p.Execute(); err != nil {
			t.Fatalf("Pipeline Get Execute: %v", err)
		}
		for i, r := range rs {
			if _, err := r.Result(); err != nil {
				t.Fatalf("Pipeline Get %d: %v", i, err)
			}
		}
	})

	reportRow(t, "Get (Pipeline, 1 cmd/key)", n, serialGetDur, pipelinedGetCmdDur)

	// -- Deletes --
	serialKeys := keys[:n/2]
	pipelineKeys := keys[n/2:]

	serialDelDur := timeIt(func() {
		for _, k := range serialKeys {
			if err := c.Delete(k); err != nil {
				t.Fatalf("serial Delete: %v", err)
			}
		}
	})

	pipelinedDelDur := timeIt(func() {
		if err := c.DeleteMulti(pipelineKeys); err != nil {
			t.Fatalf("DeleteMulti: %v", err)
		}
	})

	reportRow(t, "Delete", len(serialKeys), serialDelDur, pipelinedDelDur)
}

// Steady-state throughput at batch=100 across the 3-node cluster.
// Each iteration executes one pipeline of 100 keys, so b.N iterations exercise
// b.N × 100 operations. This is the primary benchmark for dialing in
// per-batch overhead (formatting, allocation, syscall).
func BenchmarkIntegrationBatch100Set(b *testing.B) {
	c := newClusterClient(b)
	flushCluster(b, c)
	const batch = 100

	items := make([]*Item, batch)
	for j := 0; j < batch; j++ {
		items[j] = &Item{Key: "", Value: []byte("payload")}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < batch; j++ {
			items[j].Key = fmt.Sprintf("bs-%d-%d", i, j)
		}
		if err := c.SetMulti(items); err != nil {
			b.Fatalf("SetMulti: %v", err)
		}
	}
	b.ReportMetric(float64(batch*b.N)/b.Elapsed().Seconds(), "ops/s")
}

func BenchmarkIntegrationBatch100GetMulti(b *testing.B) {
	c := newClusterClient(b)
	flushCluster(b, c)
	const batch = 100

	// Seed once with keys that will be fetched each iteration.
	seed := make([]*Item, batch)
	keys := make([]string, batch)
	for j := 0; j < batch; j++ {
		keys[j] = fmt.Sprintf("bg-%d", j)
		seed[j] = &Item{Key: keys[j], Value: []byte("payload")}
	}
	if err := c.SetMulti(seed); err != nil {
		b.Fatalf("seed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m, err := c.GetMulti(keys)
		if err != nil {
			b.Fatalf("GetMulti: %v", err)
		}
		if len(m) != batch {
			b.Fatalf("GetMulti returned %d, want %d", len(m), batch)
		}
	}
	b.ReportMetric(float64(batch*b.N)/b.Elapsed().Seconds(), "ops/s")
}

// Measures Pipeline (one Get per cmd) overhead vs. GetMulti's single "gets"
// batch; the delta reflects per-queued-command cost.
func BenchmarkIntegrationBatch100PipelineGet(b *testing.B) {
	c := newClusterClient(b)
	flushCluster(b, c)
	const batch = 100

	seed := make([]*Item, batch)
	keys := make([]string, batch)
	for j := 0; j < batch; j++ {
		keys[j] = fmt.Sprintf("bp-%d", j)
		seed[j] = &Item{Key: keys[j], Value: []byte("payload")}
	}
	if err := c.SetMulti(seed); err != nil {
		b.Fatalf("seed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p := c.Pipeline()
		rs := make([]*GetResult, batch)
		for j, k := range keys {
			rs[j] = p.Get(k)
		}
		if err := p.Execute(); err != nil {
			b.Fatalf("execute: %v", err)
		}
		for j, r := range rs {
			if _, err := r.Result(); err != nil {
				b.Fatalf("get %d: %v", j, err)
			}
		}
	}
	b.ReportMetric(float64(batch*b.N)/b.Elapsed().Seconds(), "ops/s")
}

// --- Large-payload benchmarks: 200-byte keys, 10KB values -----------------
//
// Realistic cache payloads: keys near the 250-byte limit, values sized for
// typical JSON/protobuf blobs. One 100-op batch carries ~1 MB of request
// bytes for Set (1 MB responses for Get). This stresses the bufio.Writer
// auto-flush path and exercises per-connection TCP send buffers.

const (
	largeKeyLen   = 200
	largeValueLen = 10 * 1024
)

func buildLargeKey(prefix string, i, j int) string {
	// Pad with a fixed filler to reach largeKeyLen while keeping the prefix
	// and indices readable and unique.
	base := fmt.Sprintf("%s-%d-%d-", prefix, i, j)
	if len(base) >= largeKeyLen {
		return base[:largeKeyLen]
	}
	pad := strings.Repeat("x", largeKeyLen-len(base))
	return base + pad
}

func largeValue() []byte {
	v := make([]byte, largeValueLen)
	for i := range v {
		v[i] = byte('a' + i%26)
	}
	return v
}

func BenchmarkIntegrationBatch100SetLarge(b *testing.B) {
	c := newClusterClient(b)
	flushCluster(b, c)
	const batch = 100

	val := largeValue()
	items := make([]*Item, batch)
	for j := 0; j < batch; j++ {
		items[j] = &Item{Value: val}
	}

	b.SetBytes(int64(batch * (largeKeyLen + largeValueLen)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < batch; j++ {
			items[j].Key = buildLargeKey("L", i, j)
		}
		if err := c.SetMulti(items); err != nil {
			b.Fatalf("SetMulti: %v", err)
		}
	}
	b.ReportMetric(float64(batch*b.N)/b.Elapsed().Seconds(), "ops/s")
}

func BenchmarkIntegrationBatch100GetMultiLarge(b *testing.B) {
	c := newClusterClient(b)
	flushCluster(b, c)
	const batch = 100

	val := largeValue()
	seed := make([]*Item, batch)
	keys := make([]string, batch)
	for j := 0; j < batch; j++ {
		keys[j] = buildLargeKey("LG", 0, j)
		seed[j] = &Item{Key: keys[j], Value: val}
	}
	if err := c.SetMulti(seed); err != nil {
		b.Fatalf("seed: %v", err)
	}

	b.SetBytes(int64(batch * (largeKeyLen + largeValueLen)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m, err := c.GetMulti(keys)
		if err != nil {
			b.Fatalf("GetMulti: %v", err)
		}
		if len(m) != batch {
			b.Fatalf("GetMulti returned %d", len(m))
		}
	}
	b.ReportMetric(float64(batch*b.N)/b.Elapsed().Seconds(), "ops/s")
}

func BenchmarkIntegrationBatch100SetLargeParallel(b *testing.B) {
	c := newClusterClient(b)
	flushCluster(b, c)
	const batch = 100

	val := largeValue()
	b.SetBytes(int64(batch * (largeKeyLen + largeValueLen)))
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		items := make([]*Item, batch)
		for j := 0; j < batch; j++ {
			items[j] = &Item{Value: val}
		}
		i := 0
		for pb.Next() {
			i++
			for j := 0; j < batch; j++ {
				items[j].Key = buildLargeKey(fmt.Sprintf("LP%d", time.Now().UnixNano()), i, j)
			}
			if err := c.SetMulti(items); err != nil {
				b.Fatalf("SetMulti: %v", err)
			}
		}
	})
	b.ReportMetric(float64(batch*b.N)/b.Elapsed().Seconds(), "ops/s")
}

// TestIntegrationTailLatencyLarge mirrors TestIntegrationTailLatency but with
// 200-byte keys and 10KB values — representative of real cache payloads.
func TestIntegrationTailLatencyLarge(t *testing.T) {
	c := newClusterClient(t)
	flushCluster(t, c)

	iters := 1000
	if s := os.Getenv("GOMEMCACHE_TAIL_ITERS"); s != "" {
		var parsed int
		if _, err := fmt.Sscanf(s, "%d", &parsed); err == nil && parsed > 0 {
			iters = parsed
		}
	}
	const batch = 100
	const warmup = 50

	val := largeValue()
	keys := make([]string, batch)
	items := make([]*Item, batch)
	for j := 0; j < batch; j++ {
		keys[j] = buildLargeKey("tll", 0, j)
		items[j] = &Item{Key: keys[j], Value: val}
	}

	t.Logf("=== Tail latency (batch=%d, key=%dB, value=%dKB, iters=%d, %d-node cluster, %d cores) ===",
		batch, largeKeyLen, largeValueLen/1024, iters, len(testAddrs(t)), runtime.GOMAXPROCS(0))

	// SetMulti per-batch
	setLat := make([]time.Duration, 0, iters)
	for w := 0; w < warmup; w++ {
		for j := 0; j < batch; j++ {
			items[j].Key = buildLargeKey("w", w, j)
		}
		_ = c.SetMulti(items)
	}
	for i := 0; i < iters; i++ {
		for j := 0; j < batch; j++ {
			items[j].Key = buildLargeKey("sl", i, j)
		}
		start := time.Now()
		if err := c.SetMulti(items); err != nil {
			t.Fatalf("SetMulti: %v", err)
		}
		setLat = append(setLat, time.Since(start))
	}
	reportLatency(t, "Pipelined SetMulti large (100 ops × 10KB)", setLat)

	// GetMulti per-batch — seed with the stable set of keys and hit them repeatedly.
	seed := make([]*Item, batch)
	stableKeys := make([]string, batch)
	for j := 0; j < batch; j++ {
		stableKeys[j] = buildLargeKey("tllg", 0, j)
		seed[j] = &Item{Key: stableKeys[j], Value: val}
	}
	if err := c.SetMulti(seed); err != nil {
		t.Fatalf("seed gets: %v", err)
	}
	for w := 0; w < warmup; w++ {
		_, _ = c.GetMulti(stableKeys)
	}
	getLat := make([]time.Duration, 0, iters)
	for i := 0; i < iters; i++ {
		start := time.Now()
		m, err := c.GetMulti(stableKeys)
		if err != nil {
			t.Fatalf("GetMulti: %v", err)
		}
		if len(m) != batch {
			t.Fatalf("GetMulti returned %d", len(m))
		}
		getLat = append(getLat, time.Since(start))
	}
	reportLatency(t, "Pipelined GetMulti large (100 ops × 10KB)", getLat)

	// Parallel SetMulti under contention
	workers := runtime.GOMAXPROCS(0)
	perWorker := iters / workers
	if perWorker < 1 {
		perWorker = 1
	}
	lats := make([][]time.Duration, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		w := w
		lats[w] = make([]time.Duration, 0, perWorker)
		wg.Add(1)
		go func() {
			defer wg.Done()
			workItems := make([]*Item, batch)
			for j := 0; j < batch; j++ {
				workItems[j] = &Item{Value: val}
			}
			for ww := 0; ww < warmup; ww++ {
				for j := 0; j < batch; j++ {
					workItems[j].Key = buildLargeKey(fmt.Sprintf("pllw%d", w), ww, j)
				}
				_ = c.SetMulti(workItems)
			}
			for i := 0; i < perWorker; i++ {
				for j := 0; j < batch; j++ {
					workItems[j].Key = buildLargeKey(fmt.Sprintf("pll%d", w), i, j)
				}
				start := time.Now()
				if err := c.SetMulti(workItems); err != nil {
					t.Errorf("parallel SetMulti large: %v", err)
					return
				}
				lats[w] = append(lats[w], time.Since(start))
			}
		}()
	}
	wg.Wait()
	var allLats []time.Duration
	for _, l := range lats {
		allLats = append(allLats, l...)
	}
	reportLatency(t, fmt.Sprintf("Pipelined SetMulti large parallel (%d workers)", workers), allLats)
}

// Parallel batches: multiple goroutines each running their own Pipeline.
// This stresses connection pooling under concurrent load.
func BenchmarkIntegrationBatch100SetParallel(b *testing.B) {
	c := newClusterClient(b)
	flushCluster(b, c)
	const batch = 100

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		items := make([]*Item, batch)
		for j := 0; j < batch; j++ {
			items[j] = &Item{Value: []byte("payload")}
		}
		i := 0
		for pb.Next() {
			i++
			for j := 0; j < batch; j++ {
				items[j].Key = fmt.Sprintf("bsp-%d-%d-%d", i, j, time.Now().UnixNano())
			}
			if err := c.SetMulti(items); err != nil {
				b.Fatalf("SetMulti: %v", err)
			}
		}
	})
	b.ReportMetric(float64(batch*b.N)/b.Elapsed().Seconds(), "ops/s")
}

// --- Tail latency ---------------------------------------------------------

// TestIntegrationTailLatency measures per-batch latency distributions for
// the pipelined paths at batch=100. Reports p50/p90/p99/p99.9/max for:
//   - Serial Set (per-op, not per-batch — for apples-to-apples comparison)
//   - Pipelined SetMulti (per-batch)
//   - Pipelined GetMulti (per-batch)
//   - Pipelined DeleteMulti (per-batch)
//   - SetMulti under GOMAXPROCS-way parallelism (per-batch, as observed by
//     each goroutine)
//
// Override iteration count with GOMEMCACHE_TAIL_ITERS (default 2000).
func TestIntegrationTailLatency(t *testing.T) {
	c := newClusterClient(t)
	flushCluster(t, c)

	iters := 2000
	if s := os.Getenv("GOMEMCACHE_TAIL_ITERS"); s != "" {
		var parsed int
		if _, err := fmt.Sscanf(s, "%d", &parsed); err == nil && parsed > 0 {
			iters = parsed
		}
	}
	const batch = 100
	const warmup = 100

	keys := make([]string, batch)
	items := make([]*Item, batch)
	for j := 0; j < batch; j++ {
		keys[j] = fmt.Sprintf("tl-%d", j)
		items[j] = &Item{Key: keys[j], Value: []byte("payload")}
	}

	t.Logf("=== Tail latency (batch=%d, iters=%d, %d-node cluster, %d cores) ===",
		batch, iters, len(testAddrs(t)), runtime.GOMAXPROCS(0))

	// --- Serial Set (per-op latency) ---
	// Measure a sample of individual Set latencies rather than all 100·iters
	// ops — the distribution is already clear at ~2000 samples.
	flushCluster(t, c)
	serialSamples := iters
	serialLat := make([]time.Duration, 0, serialSamples)
	// Warmup
	for j := 0; j < warmup; j++ {
		_ = c.Set(&Item{Key: fmt.Sprintf("w-%d", j), Value: []byte("w")})
	}
	for i := 0; i < serialSamples; i++ {
		it := &Item{Key: fmt.Sprintf("ser-%d", i), Value: []byte("payload")}
		start := time.Now()
		if err := c.Set(it); err != nil {
			t.Fatalf("serial Set: %v", err)
		}
		serialLat = append(serialLat, time.Since(start))
	}
	reportLatency(t, "Serial Set (per-op)", serialLat)

	// --- Pipelined SetMulti (per-batch latency) ---
	flushCluster(t, c)
	for w := 0; w < warmup; w++ {
		_ = c.SetMulti(items)
	}
	setLat := make([]time.Duration, 0, iters)
	for i := 0; i < iters; i++ {
		for j := 0; j < batch; j++ {
			items[j].Key = fmt.Sprintf("sl-%d-%d", i, j)
		}
		start := time.Now()
		if err := c.SetMulti(items); err != nil {
			t.Fatalf("SetMulti: %v", err)
		}
		setLat = append(setLat, time.Since(start))
	}
	reportLatency(t, "Pipelined SetMulti (per-batch, 100 ops)", setLat)

	// --- Pipelined GetMulti (per-batch latency) ---
	// Seed keys once.
	seedItems := make([]*Item, batch)
	for j := 0; j < batch; j++ {
		seedItems[j] = &Item{Key: keys[j], Value: []byte("payload")}
	}
	if err := c.SetMulti(seedItems); err != nil {
		t.Fatalf("seed: %v", err)
	}
	for w := 0; w < warmup; w++ {
		_, _ = c.GetMulti(keys)
	}
	getLat := make([]time.Duration, 0, iters)
	for i := 0; i < iters; i++ {
		start := time.Now()
		m, err := c.GetMulti(keys)
		if err != nil {
			t.Fatalf("GetMulti: %v", err)
		}
		if len(m) != batch {
			t.Fatalf("GetMulti returned %d", len(m))
		}
		getLat = append(getLat, time.Since(start))
	}
	reportLatency(t, "Pipelined GetMulti (per-batch, 100 ops)", getLat)

	// --- Pipelined DeleteMulti (per-batch latency) ---
	// Need fresh keys to delete each iteration; seed in bulk up front.
	bigItems := make([]*Item, iters*batch)
	bigKeys := make([][]string, iters)
	for i := 0; i < iters; i++ {
		bigKeys[i] = make([]string, batch)
		for j := 0; j < batch; j++ {
			k := fmt.Sprintf("dl-%d-%d", i, j)
			bigKeys[i][j] = k
			bigItems[i*batch+j] = &Item{Key: k, Value: []byte("x")}
		}
	}
	if err := c.SetMulti(bigItems); err != nil {
		t.Fatalf("seed deletes: %v", err)
	}
	for w := 0; w < warmup && w < iters; w++ {
		_ = c.DeleteMulti(bigKeys[w])
	}
	delLat := make([]time.Duration, 0, iters-warmup)
	for i := warmup; i < iters; i++ {
		start := time.Now()
		if err := c.DeleteMulti(bigKeys[i]); err != nil {
			t.Fatalf("DeleteMulti: %v", err)
		}
		delLat = append(delLat, time.Since(start))
	}
	reportLatency(t, "Pipelined DeleteMulti (per-batch, 100 ops)", delLat)

	// --- Pipelined SetMulti under parallelism ---
	flushCluster(t, c)
	workers := runtime.GOMAXPROCS(0)
	perWorker := iters / workers
	if perWorker < 1 {
		perWorker = 1
	}
	lats := make([][]time.Duration, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		w := w
		lats[w] = make([]time.Duration, 0, perWorker)
		wg.Add(1)
		go func() {
			defer wg.Done()
			workItems := make([]*Item, batch)
			for j := 0; j < batch; j++ {
				workItems[j] = &Item{Value: []byte("payload")}
			}
			for w2 := 0; w2 < warmup; w2++ {
				for j := 0; j < batch; j++ {
					workItems[j].Key = fmt.Sprintf("pw-%d-%d-%d", w, w2, j)
				}
				_ = c.SetMulti(workItems)
			}
			for i := 0; i < perWorker; i++ {
				for j := 0; j < batch; j++ {
					workItems[j].Key = fmt.Sprintf("pl-%d-%d-%d", w, i, j)
				}
				start := time.Now()
				if err := c.SetMulti(workItems); err != nil {
					t.Errorf("parallel SetMulti: %v", err)
					return
				}
				lats[w] = append(lats[w], time.Since(start))
			}
		}()
	}
	wg.Wait()
	var allLats []time.Duration
	for _, l := range lats {
		allLats = append(allLats, l...)
	}
	reportLatency(t,
		fmt.Sprintf("Pipelined SetMulti parallel (%d workers, per-batch)", workers),
		allLats)
}

// reportLatency sorts the samples in place and logs percentile markers.
func reportLatency(tb testing.TB, label string, samples []time.Duration) {
	tb.Helper()
	if len(samples) == 0 {
		tb.Logf("%-56s  (no samples)", label)
		return
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	p := func(q float64) time.Duration {
		idx := int(float64(len(samples)-1) * q)
		return samples[idx]
	}
	tb.Logf("%-56s  n=%d  p50=%s  p90=%s  p99=%s  p99.9=%s  max=%s",
		label, len(samples),
		p(0.50).Round(time.Microsecond),
		p(0.90).Round(time.Microsecond),
		p(0.99).Round(time.Microsecond),
		p(0.999).Round(time.Microsecond),
		samples[len(samples)-1].Round(time.Microsecond),
	)
}

func timeIt(fn func()) time.Duration {
	start := time.Now()
	fn()
	return time.Since(start)
}

func reportRow(tb testing.TB, label string, n int, serial, pipelined time.Duration) {
	tb.Helper()
	serialRate := float64(n) / serial.Seconds()
	pipelinedRate := float64(n) / pipelined.Seconds()
	speedup := float64(serial) / float64(pipelined)
	tb.Logf("%-28s  serial=%8s (%9.0f ops/s)  pipelined=%8s (%9.0f ops/s)  speedup=%5.2fx",
		label,
		serial.Round(time.Microsecond),
		serialRate,
		pipelined.Round(time.Microsecond),
		pipelinedRate,
		speedup,
	)
}
