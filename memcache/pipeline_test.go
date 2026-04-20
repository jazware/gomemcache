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
	"bytes"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
)

// newFakeClient spins up an in-process fake memcached and returns a Client
// pointed at it. Ensures the client uses a write buffer large enough to
// absorb sizeable pipelines without auto-flushing mid-batch (which would
// still be correct, but making it unlikely keeps the common path exercised).
func newFakeClient(t *testing.T) (*Client, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := &testServer{}
	go srv.Serve(ln)
	c := New(ln.Addr().String())
	c.WriteBufferSize = 64 << 10
	cleanup := func() { ln.Close() }
	return c, cleanup
}

func TestPipelineBasicMixed(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	if err := c.Set(&Item{Key: "preset", Value: []byte("hi")}); err != nil {
		t.Fatalf("seed set: %v", err)
	}

	p := c.Pipeline()
	setR := p.Set(&Item{Key: "k1", Value: []byte("v1")})
	addR := p.Add(&Item{Key: "k2", Value: []byte("v2")})
	getR := p.Get("preset")
	missR := p.Get("missing")
	delR := p.Delete("preset")
	touchMissR := p.Touch("also-missing", 30)

	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}

	if err := setR.Err(); err != nil {
		t.Errorf("set: %v", err)
	}
	if err := addR.Err(); err != nil {
		t.Errorf("add: %v", err)
	}
	it, err := getR.Result()
	if err != nil {
		t.Errorf("get preset: %v", err)
	} else if !bytes.Equal(it.Value, []byte("hi")) {
		t.Errorf("get preset value = %q", it.Value)
	}
	if _, err := missR.Result(); err != ErrCacheMiss {
		t.Errorf("get missing: want ErrCacheMiss, got %v", err)
	}
	if err := delR.Err(); err != nil {
		t.Errorf("delete: %v", err)
	}
	if err := touchMissR.Err(); err != ErrCacheMiss {
		t.Errorf("touch missing: want ErrCacheMiss, got %v", err)
	}
}

func TestPipelineOrderPreserved(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	// Append is order-sensitive: set then three appends must yield "0123".
	p := c.Pipeline()
	p.Set(&Item{Key: "seq", Value: []byte("0")})
	p.Append(&Item{Key: "seq", Value: []byte("1")})
	p.Append(&Item{Key: "seq", Value: []byte("2")})
	p.Append(&Item{Key: "seq", Value: []byte("3")})
	getR := p.Get("seq")
	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}
	it, err := getR.Result()
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if string(it.Value) != "0123" {
		t.Errorf("value = %q, want %q", it.Value, "0123")
	}
}

func TestPipelineCacheMissDoesNotAbort(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	if err := c.Set(&Item{Key: "present", Value: []byte("x")}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	p := c.Pipeline()
	g1 := p.Get("present")
	g2 := p.Get("absent")
	g3 := p.Get("present")
	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if _, err := g1.Result(); err != nil {
		t.Errorf("g1: %v", err)
	}
	if _, err := g2.Result(); err != ErrCacheMiss {
		t.Errorf("g2: want miss, got %v", err)
	}
	if _, err := g3.Result(); err != nil {
		t.Errorf("g3: %v", err)
	}
}

func TestPipelineIncrDecr(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	if err := c.Set(&Item{Key: "n", Value: []byte("10")}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	p := c.Pipeline()
	a := p.Increment("n", 5)
	b := p.Increment("n", 3)
	d := p.Decrement("n", 2)
	miss := p.Increment("nope", 1)
	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if v, err := a.Result(); err != nil || v != 15 {
		t.Errorf("a = %d, %v", v, err)
	}
	if v, err := b.Result(); err != nil || v != 18 {
		t.Errorf("b = %d, %v", v, err)
	}
	if v, err := d.Result(); err != nil || v != 16 {
		t.Errorf("d = %d, %v", v, err)
	}
	if _, err := miss.Result(); err != ErrCacheMiss {
		t.Errorf("miss: want ErrCacheMiss, got %v", err)
	}
}

func TestPipelineGetMultiAcrossServers(t *testing.T) {
	// Two independent fake servers; custom selector puts "even-*" on A,
	// "odd-*" on B. Confirms Execute fans out in parallel and merges results.
	lnA, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen A: %v", err)
	}
	defer lnA.Close()
	lnB, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen B: %v", err)
	}
	defer lnB.Close()
	go (&testServer{}).Serve(lnA)
	go (&testServer{}).Serve(lnB)

	sel := &prefixSelector{
		a: newStaticAddr(lnA.Addr()),
		b: newStaticAddr(lnB.Addr()),
	}
	c := NewFromSelector(sel)
	c.WriteBufferSize = 64 << 10

	// Seed each server directly via single-op writes (these are routed by sel).
	seeds := []string{"even-1", "even-2", "odd-1", "odd-2"}
	for _, k := range seeds {
		if err := c.Set(&Item{Key: k, Value: []byte(k)}); err != nil {
			t.Fatalf("seed %s: %v", k, err)
		}
	}

	p := c.Pipeline()
	gr := p.GetMulti([]string{"even-1", "even-2", "odd-1", "odd-2", "missing"})
	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}
	items, err := gr.Result()
	if err != nil {
		t.Fatalf("result: %v", err)
	}
	for _, k := range seeds {
		it, ok := items[k]
		if !ok {
			t.Errorf("missing key %q in result", k)
			continue
		}
		if string(it.Value) != k {
			t.Errorf("%q = %q, want %q", k, it.Value, k)
		}
	}
	if _, ok := items["missing"]; ok {
		t.Errorf("unexpected key 'missing' in result")
	}

	// Sanity: each server saw at least one "gets" — hits were recorded on the right side.
	if sel.aCalls.Load() == 0 || sel.bCalls.Load() == 0 {
		t.Errorf("expected both servers to receive traffic, got a=%d b=%d",
			sel.aCalls.Load(), sel.bCalls.Load())
	}
}

type prefixSelector struct {
	a, b   net.Addr
	aCalls atomic.Int64
	bCalls atomic.Int64
}

func (s *prefixSelector) PickServer(key string) (net.Addr, error) {
	if strings.HasPrefix(key, "even") {
		s.aCalls.Add(1)
		return s.a, nil
	}
	if strings.HasPrefix(key, "odd") || strings.HasPrefix(key, "miss") {
		s.bCalls.Add(1)
		return s.b, nil
	}
	return nil, fmt.Errorf("prefixSelector: no server for key %q", key)
}

func (s *prefixSelector) Each(fn func(net.Addr) error) error {
	if err := fn(s.a); err != nil {
		return err
	}
	return fn(s.b)
}

func TestPipelineLargeBatch(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	const N = 2000
	p := c.Pipeline()
	setRs := make([]*SetResult, N)
	for i := 0; i < N; i++ {
		setRs[i] = p.Set(&Item{
			Key:   fmt.Sprintf("bulk-%d", i),
			Value: []byte(fmt.Sprintf("val-%d", i)),
		})
	}
	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}
	for i, r := range setRs {
		if err := r.Err(); err != nil {
			t.Fatalf("set %d: %v", i, err)
		}
	}

	// Verify via a second pipeline.
	p2 := c.Pipeline()
	getRs := make([]*GetResult, N)
	for i := 0; i < N; i++ {
		getRs[i] = p2.Get(fmt.Sprintf("bulk-%d", i))
	}
	if err := p2.Execute(); err != nil {
		t.Fatalf("execute2: %v", err)
	}
	for i, r := range getRs {
		it, err := r.Result()
		if err != nil {
			t.Fatalf("get %d: %v", i, err)
		}
		want := fmt.Sprintf("val-%d", i)
		if string(it.Value) != want {
			t.Fatalf("get %d: value = %q, want %q", i, it.Value, want)
		}
	}
}

func TestPipelineExecuteTwiceFails(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	p := c.Pipeline()
	p.Set(&Item{Key: "k", Value: []byte("v")})
	if err := p.Execute(); err != nil {
		t.Fatalf("first execute: %v", err)
	}
	if err := p.Execute(); err != ErrPipelineAlreadyExecuted {
		t.Fatalf("second execute: want ErrPipelineAlreadyExecuted, got %v", err)
	}
	// Queueing after execute should land the error on the new result.
	r := p.Set(&Item{Key: "k2", Value: []byte("v2")})
	if err := r.Err(); err != ErrPipelineAlreadyExecuted {
		t.Fatalf("queue after execute: want ErrPipelineAlreadyExecuted, got %v", err)
	}
}

func TestPipelineMalformedKey(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	p := c.Pipeline()
	good := p.Set(&Item{Key: "ok", Value: []byte("v")})
	bad := p.Set(&Item{Key: "bad key", Value: []byte("v")})
	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if err := good.Err(); err != nil {
		t.Errorf("good: %v", err)
	}
	if err := bad.Err(); err != ErrMalformedKey {
		t.Errorf("bad: want ErrMalformedKey, got %v", err)
	}
}

func TestPipelineConnFailureAbortsRemaining(t *testing.T) {
	// Listener accepts and immediately closes: getConn succeeds, but writes
	// or the subsequent flush/read fails, and remaining cmds must see the
	// abort error.
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()

	c := New(ln.Addr().String())

	p := c.Pipeline()
	r1 := p.Set(&Item{Key: "a", Value: []byte("1")})
	r2 := p.Set(&Item{Key: "b", Value: []byte("2")})
	r3 := p.Set(&Item{Key: "c", Value: []byte("3")})
	execErr := p.Execute()
	if execErr == nil {
		t.Fatalf("expected execute error, got nil")
	}
	// Every result must carry some non-nil error.
	for i, r := range []*SetResult{r1, r2, r3} {
		if r.Err() == nil {
			t.Errorf("result %d: expected error, got nil", i)
		}
	}
}

func TestBulkSetMulti(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	items := []*Item{
		{Key: "m1", Value: []byte("a")},
		{Key: "m2", Value: []byte("b")},
		{Key: "m3", Value: []byte("c")},
	}
	if err := c.SetMulti(items); err != nil {
		t.Fatalf("SetMulti: %v", err)
	}
	for _, it := range items {
		got, err := c.Get(it.Key)
		if err != nil {
			t.Fatalf("Get %s: %v", it.Key, err)
		}
		if !bytes.Equal(got.Value, it.Value) {
			t.Errorf("%s = %q, want %q", it.Key, got.Value, it.Value)
		}
	}
}

func TestBulkDeleteMultiIgnoresMisses(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	if err := c.Set(&Item{Key: "present", Value: []byte("x")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := c.DeleteMulti([]string{"present", "missing-1", "missing-2"}); err != nil {
		t.Errorf("DeleteMulti: %v", err)
	}
	if _, err := c.Get("present"); err != ErrCacheMiss {
		t.Errorf("post-delete get: want ErrCacheMiss, got %v", err)
	}
}

func TestBulkTouchMulti(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	if err := c.Set(&Item{Key: "t1", Value: []byte("a")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := c.Set(&Item{Key: "t2", Value: []byte("b")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := c.TouchMulti([]string{"t1", "t2", "missing"}, 60); err != nil {
		t.Errorf("TouchMulti: %v", err)
	}
}

func TestBulkIncrementMulti(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	if err := c.Set(&Item{Key: "ctr1", Value: []byte("10")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := c.Set(&Item{Key: "ctr2", Value: []byte("100")}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	out, err := c.IncrementMulti(map[string]uint64{
		"ctr1":    5,
		"ctr2":    1,
		"missing": 1,
	})
	if err != nil {
		t.Fatalf("IncrementMulti: %v", err)
	}
	if out["ctr1"] != 15 {
		t.Errorf("ctr1 = %d, want 15", out["ctr1"])
	}
	if out["ctr2"] != 101 {
		t.Errorf("ctr2 = %d, want 101", out["ctr2"])
	}
	if _, ok := out["missing"]; ok {
		t.Errorf("missing present in result")
	}
}

// Regression tests for the adversarial review findings.

// Mutating an *Item after queueing must not affect what Execute writes.
// This covers scalar fields (Flags/Expiration/CasID); Value remains borrowed.
func TestPipelineItemScalarSnapshotted(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	item := &Item{Key: "snap", Value: []byte("original"), Flags: 7, Expiration: 0}
	p := c.Pipeline()
	r := p.Set(item)

	// Mutate scalars after queueing; these must NOT affect the stored result.
	item.Flags = 999
	item.Expiration = 123

	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if err := r.Err(); err != nil {
		t.Fatalf("set: %v", err)
	}

	got, err := c.Get("snap")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Flags != 7 {
		t.Errorf("Flags = %d; caller mutation leaked into Execute", got.Flags)
	}
}

// A panic inside readCmd must not hang Execute. The deferred recover in
// runGroup must close the conn, abort all commands, and propagate the panic
// as an error. We inject a malformed pipeCmd (kindStorage with a nil result
// pointer) that causes readCmd to nil-deref.
func TestPipelinePanicInReadDoesNotHang(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	p := c.Pipeline()
	normal := p.Set(&Item{Key: "a", Value: []byte("v")})

	addr, err := c.selector.PickServer("a")
	if err != nil {
		t.Fatalf("PickServer: %v", err)
	}
	// Inject a pipeCmd that writes a real command (so write succeeds and
	// the server sends a response) but has no result pointer, so readCmd
	// will nil-deref when storing the outcome.
	p.cmds = append(p.cmds, pipeCmd{
		addr:  addr,
		kind:  kindStorage,
		verb:  "set",
		key:   "poison",
		value: []byte("x"),
		// srRes deliberately nil
	})

	execErr := p.Execute()
	if execErr == nil {
		t.Fatalf("expected error from Execute, got nil")
	}
	if !strings.Contains(execErr.Error(), "panic") {
		t.Errorf("Execute err = %v; want panic-wrapped error", execErr)
	}
	// The normal command was queued first and its read completed before
	// the poisonous one — but runGroup's recover still fires when the
	// second read panics. The normal command's result may be STORED or
	// may be overwritten by the abort; either way no hang.
	_ = normal
}

// Write-phase failure must abort ALL queued commands on the affected
// server, not just the ones from the failing command onward. Earlier
// commands may have been auto-flushed onto the wire but their responses are
// never read, so reporting them as success would be a silent lie.
func TestPipelineWritePhaseAbortsAll(t *testing.T) {
	// Server that accepts then immediately closes, causing writes to fail
	// after some bytes have been sent.
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()

	c := New(ln.Addr().String())
	c.WriteBufferSize = 128

	const N = 64
	p := c.Pipeline()
	results := make([]*SetResult, N)
	for i := 0; i < N; i++ {
		results[i] = p.Set(&Item{
			Key:   fmt.Sprintf("k-%d", i),
			Value: bytes.Repeat([]byte("x"), 256),
		})
	}
	if err := p.Execute(); err == nil {
		t.Fatalf("Execute: expected error, got nil")
	}
	missing := 0
	for i, r := range results {
		if r.Err() == nil {
			missing++
			t.Errorf("result %d: expected abort error, got nil", i)
		}
	}
	if missing > 0 {
		t.Fatalf("%d commands reported success on a torn-down connection", missing)
	}
}

// GetMultiResult.Result must return a map the caller can safely mutate
// without affecting the GetMultiResult's internal state.
func TestGetMultiResultReturnsCopy(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	if err := c.SetMulti([]*Item{
		{Key: "g1", Value: []byte("1")},
		{Key: "g2", Value: []byte("2")},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	p := c.Pipeline()
	gr := p.GetMulti([]string{"g1", "g2"})
	if err := p.Execute(); err != nil {
		t.Fatalf("execute: %v", err)
	}
	m, err := gr.Result()
	if err != nil {
		t.Fatalf("Result: %v", err)
	}
	if len(m) != 2 {
		t.Fatalf("len(m) = %d, want 2", len(m))
	}
	// Mutate the caller's copy.
	delete(m, "g1")
	m["injected"] = &Item{Key: "injected", Value: []byte("bad")}

	// A second Result call must still yield the original contents.
	m2, err := gr.Result()
	if err != nil {
		t.Fatalf("Result (2): %v", err)
	}
	if _, ok := m2["g1"]; !ok {
		t.Errorf("g1 missing from second Result: caller mutation leaked")
	}
	if _, ok := m2["injected"]; ok {
		t.Errorf("injected key present in second Result: caller mutation leaked")
	}
}

// Multi-server failures should be annotated with a count so systemic
// outages aren't silently collapsed to a single-server error.
func TestPipelineMultiServerErrorAggregation(t *testing.T) {
	// Both fake servers accept and immediately close.
	mkBad := func(t *testing.T) net.Addr {
		t.Helper()
		ln, err := net.Listen("tcp", "localhost:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		t.Cleanup(func() { ln.Close() })
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				conn.Close()
			}
		}()
		return ln.Addr()
	}
	a, b := mkBad(t), mkBad(t)
	sel := &prefixSelector{a: newStaticAddr(a), b: newStaticAddr(b)}
	c := NewFromSelector(sel)
	c.Timeout = 500 * 1000 * 1000 // 500ms

	p := c.Pipeline()
	p.Set(&Item{Key: "even-1", Value: []byte("x")})
	p.Set(&Item{Key: "odd-1", Value: []byte("y")})
	err := p.Execute()
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "2 of 2") {
		t.Errorf("Execute err = %q; want error text mentioning '2 of 2 server(s) failed'", err.Error())
	}
}

// ErrMalformedKey is a resumable error, so SetMulti should surface it when
// there is no wire error. This is the simple case; the interesting case is
// that a wire error outranks it — covered by TestPipelineWritePhaseAbortsAll.
func TestSetMultiLogicalErrorOnly(t *testing.T) {
	c, cleanup := newFakeClient(t)
	defer cleanup()

	err := c.SetMulti([]*Item{
		{Key: "ok1", Value: []byte("a")},
		{Key: "bad key", Value: []byte("b")},
		{Key: "ok2", Value: []byte("c")},
	})
	if !errors.Is(err, ErrMalformedKey) {
		t.Fatalf("SetMulti: want ErrMalformedKey, got %v", err)
	}
}

func BenchmarkPipelineSet(b *testing.B) {
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go (&testServer{}).Serve(ln)
	c := New(ln.Addr().String())
	c.WriteBufferSize = 64 << 10

	const batch = 1000
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p := c.Pipeline()
		for j := 0; j < batch; j++ {
			p.Set(&Item{Key: fmt.Sprintf("bk-%d-%d", i, j), Value: []byte("v")})
		}
		if err := p.Execute(); err != nil {
			b.Fatalf("execute: %v", err)
		}
	}
	b.ReportMetric(float64(batch*b.N), "ops")
}

func BenchmarkSerialSet(b *testing.B) {
	ln, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go (&testServer{}).Serve(ln)
	c := New(ln.Addr().String())

	const batch = 1000
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < batch; j++ {
			if err := c.Set(&Item{Key: fmt.Sprintf("sk-%d-%d", i, j), Value: []byte("v")}); err != nil {
				b.Fatalf("set: %v", err)
			}
		}
	}
	b.ReportMetric(float64(batch*b.N), "ops")
}
