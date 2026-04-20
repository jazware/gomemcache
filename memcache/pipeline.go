/*
Copyright 2011 The gomemcache AUTHORS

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
	"bufio"
	"fmt"
	"net"
	"strconv"
	"sync"
)

// Pipeline queues multiple memcache commands and sends them over a single
// connection per server, reading responses back in order. This amortizes
// network round-trips for high-throughput workloads.
//
// A Pipeline is not safe for concurrent use by multiple goroutines; queue
// commands from one goroutine and then call Execute. Results can be read
// from any goroutine once Execute returns.
//
// Execute groups queued commands by server, dispatches one goroutine per
// server, and writes all commands for that server back-to-back before reading
// responses. Because we block on writes before reading any responses, the
// total bytes of request+response for a single server should comfortably fit
// within kernel send/receive buffers (typically ~64KB each). For very large
// batches, split the work into multiple Pipelines.
//
// Each queue method returns a typed result handle. After Execute returns,
// callers inspect each handle's Err() or Result() to retrieve per-command
// outcomes. Per-command logical errors (cache miss, not stored, CAS conflict)
// are surfaced only on the individual result — they do not abort other
// commands. Wire-level I/O or protocol errors abort the remaining commands
// on the affected server connection; their results report the abort error.
type Pipeline struct {
	c        *Client
	cmds     []pipeCmd
	executed bool
}

// cmdKind tags a pipeCmd with its protocol shape so runGroup can dispatch
// without per-command closures.
type cmdKind uint8

const (
	kindInvalid cmdKind = iota
	kindStorage         // set/add/replace/cas/append/prepend
	kindGets            // gets k1 k2 … (covers single Get and GetMulti buckets)
	kindGat             // gat
	kindDelete
	kindTouch
	kindIncr
	kindDecr
)

// pipeCmd is stored by value in Pipeline.cmds so queueing an N-command batch
// allocates only the backing array (plus one typed result per command), not a
// heap object per command. The write/read dispatch is a switch on `kind`.
type pipeCmd struct {
	addr  net.Addr
	kind  cmdKind
	verb  string   // storage verb: "set"/"add"/"replace"/"cas"/"append"/"prepend"
	key   string   // single-key commands
	keys  []string // kindGets bucket (len 1 for Pipeline.Get)
	value []byte   // storage value (borrowed from caller's *Item)
	flags uint32
	exp   int32
	casID uint64
	delta uint64

	// At most one of these is non-nil, determined by kind. runGroup writes
	// the per-command outcome into whichever is set.
	srRes  *SetResult
	grRes  *GetResult
	gmrRes *GetMultiResult
	drRes  *DeleteResult
	trRes  *TouchResult
	irRes  *IncrResult
}

// Pipeline returns a new empty Pipeline bound to this client.
func (c *Client) Pipeline() *Pipeline {
	return &Pipeline{c: c}
}

// Len returns the number of commands currently queued.
func (p *Pipeline) Len() int {
	return len(p.cmds)
}

// --- Result handles --------------------------------------------------------

// SetResult is returned from the storage queue methods (Set/Add/Replace/
// CompareAndSwap/Append/Prepend).
type SetResult struct{ err error }

// Err returns any error from the storage operation, including ErrNotStored,
// ErrCASConflict, ErrCacheMiss (Replace), ErrMalformedKey, or a wire error.
func (r *SetResult) Err() error { return r.err }

// GetResult is returned from Pipeline.Get.
type GetResult struct {
	item *Item
	err  error
}

// Result returns the fetched item and any error. A cache miss is reported as
// ErrCacheMiss.
func (r *GetResult) Result() (*Item, error) {
	if r.err != nil {
		return nil, r.err
	}
	if r.item == nil {
		return nil, ErrCacheMiss
	}
	return r.item, nil
}

// Err returns the result's error. A cache miss is reported as ErrCacheMiss.
func (r *GetResult) Err() error {
	_, err := r.Result()
	return err
}

// GetMultiResult is returned from Pipeline.GetMulti.
type GetMultiResult struct {
	mu      sync.Mutex
	items   map[string]*Item
	err     error
	errAddr net.Addr
	nErrs   int
}

// Result returns the map of fetched items (missing keys are absent) and any
// wire-level error encountered across the servers touched. The returned map
// is a shallow copy owned by the caller; mutating it does not affect the
// GetMultiResult's internal state.
func (r *GetMultiResult) Result() (map[string]*Item, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]*Item, len(r.items))
	for k, v := range r.items {
		out[k] = v
	}
	return out, r.err
}

// Err returns any wire-level error from the multi-get.
func (r *GetMultiResult) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

// Errors returns a count of server goroutines that reported an error and the
// address of the one whose error is returned by Result/Err. Zero count means
// either no errors or a queue-time error that was not associated with a
// specific server.
func (r *GetMultiResult) Errors() (count int, firstAddr net.Addr) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nErrs, r.errAddr
}

func (r *GetMultiResult) recordErr(addr net.Addr, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nErrs++
	if r.err == nil {
		r.err = err
		r.errAddr = addr
	}
}

// DeleteResult is returned from Pipeline.Delete.
type DeleteResult struct{ err error }

// Err returns any error, including ErrCacheMiss if the key was absent.
func (r *DeleteResult) Err() error { return r.err }

// TouchResult is returned from Pipeline.Touch.
type TouchResult struct{ err error }

// Err returns any error, including ErrCacheMiss if the key was absent.
func (r *TouchResult) Err() error { return r.err }

// IncrResult is returned from Pipeline.Increment and Pipeline.Decrement.
type IncrResult struct {
	val uint64
	err error
}

// Result returns the post-op value and any error.
func (r *IncrResult) Result() (uint64, error) { return r.val, r.err }

// Err returns any error.
func (r *IncrResult) Err() error { return r.err }

// --- Queue methods ---------------------------------------------------------

// resolveKey validates and picks a server for a key.
func (p *Pipeline) resolveKey(key string) (net.Addr, error) {
	if !legalKey(key) {
		return nil, ErrMalformedKey
	}
	return p.c.selector.PickServer(key)
}

func (p *Pipeline) queueStorage(verb string, item *Item) *SetResult {
	r := &SetResult{}
	if p.executed {
		r.err = ErrPipelineAlreadyExecuted
		return r
	}
	addr, err := p.resolveKey(item.Key)
	if err != nil {
		r.err = err
		return r
	}
	p.cmds = append(p.cmds, pipeCmd{
		addr:  addr,
		kind:  kindStorage,
		verb:  verb,
		key:   item.Key,
		value: item.Value,
		flags: item.Flags,
		exp:   item.Expiration,
		casID: item.CasID,
		srRes: r,
	})
	return r
}

// Set queues an unconditional write of item.
func (p *Pipeline) Set(item *Item) *SetResult { return p.queueStorage("set", item) }

// Add queues an add: only stored if the key is absent.
func (p *Pipeline) Add(item *Item) *SetResult { return p.queueStorage("add", item) }

// Replace queues a replace: only stored if the key exists.
func (p *Pipeline) Replace(item *Item) *SetResult { return p.queueStorage("replace", item) }

// CompareAndSwap queues a cas write using item.CasID.
func (p *Pipeline) CompareAndSwap(item *Item) *SetResult { return p.queueStorage("cas", item) }

// Append queues an append of item.Value to the existing value.
func (p *Pipeline) Append(item *Item) *SetResult { return p.queueStorage("append", item) }

// Prepend queues a prepend of item.Value to the existing value.
func (p *Pipeline) Prepend(item *Item) *SetResult { return p.queueStorage("prepend", item) }

// Get queues a single-key get.
func (p *Pipeline) Get(key string) *GetResult {
	r := &GetResult{}
	if p.executed {
		r.err = ErrPipelineAlreadyExecuted
		return r
	}
	addr, err := p.resolveKey(key)
	if err != nil {
		r.err = err
		return r
	}
	// Single-key gets use the `key` field (no []string allocation). writeCmd
	// treats kindGets with keys==nil as a one-key variant.
	p.cmds = append(p.cmds, pipeCmd{
		addr:  addr,
		kind:  kindGets,
		key:   key,
		grRes: r,
	})
	return r
}

// GetMulti queues a batched get across all servers the keys hash to. Keys
// that hash to the same server are packed into a single "gets" command.
func (p *Pipeline) GetMulti(keys []string) *GetMultiResult {
	r := &GetMultiResult{items: make(map[string]*Item)}
	if p.executed {
		r.err = ErrPipelineAlreadyExecuted
		return r
	}
	byAddr := make(map[net.Addr][]string)
	for _, k := range keys {
		addr, err := p.resolveKey(k)
		if err != nil {
			r.err = err
			return r
		}
		byAddr[addr] = append(byAddr[addr], k)
	}
	for addr, ks := range byAddr {
		p.cmds = append(p.cmds, pipeCmd{
			addr:   addr,
			kind:   kindGets,
			keys:   ks,
			gmrRes: r,
		})
	}
	return r
}

// GetAndTouch queues a gat command: fetch the item and reset its expiration.
func (p *Pipeline) GetAndTouch(key string, seconds int32) *GetResult {
	r := &GetResult{}
	if p.executed {
		r.err = ErrPipelineAlreadyExecuted
		return r
	}
	addr, err := p.resolveKey(key)
	if err != nil {
		r.err = err
		return r
	}
	p.cmds = append(p.cmds, pipeCmd{
		addr:  addr,
		kind:  kindGat,
		key:   key,
		exp:   seconds,
		grRes: r,
	})
	return r
}

// Delete queues a delete of key.
func (p *Pipeline) Delete(key string) *DeleteResult {
	r := &DeleteResult{}
	if p.executed {
		r.err = ErrPipelineAlreadyExecuted
		return r
	}
	addr, err := p.resolveKey(key)
	if err != nil {
		r.err = err
		return r
	}
	p.cmds = append(p.cmds, pipeCmd{
		addr:  addr,
		kind:  kindDelete,
		key:   key,
		drRes: r,
	})
	return r
}

// Touch queues a TTL update for key.
func (p *Pipeline) Touch(key string, seconds int32) *TouchResult {
	r := &TouchResult{}
	if p.executed {
		r.err = ErrPipelineAlreadyExecuted
		return r
	}
	addr, err := p.resolveKey(key)
	if err != nil {
		r.err = err
		return r
	}
	p.cmds = append(p.cmds, pipeCmd{
		addr:  addr,
		kind:  kindTouch,
		key:   key,
		exp:   seconds,
		trRes: r,
	})
	return r
}

func (p *Pipeline) queueIncrDecr(kind cmdKind, key string, delta uint64) *IncrResult {
	r := &IncrResult{}
	if p.executed {
		r.err = ErrPipelineAlreadyExecuted
		return r
	}
	addr, err := p.resolveKey(key)
	if err != nil {
		r.err = err
		return r
	}
	p.cmds = append(p.cmds, pipeCmd{
		addr:  addr,
		kind:  kind,
		key:   key,
		delta: delta,
		irRes: r,
	})
	return r
}

// Increment queues an incr of key by delta.
func (p *Pipeline) Increment(key string, delta uint64) *IncrResult {
	return p.queueIncrDecr(kindIncr, key, delta)
}

// Decrement queues a decr of key by delta.
func (p *Pipeline) Decrement(key string, delta uint64) *IncrResult {
	return p.queueIncrDecr(kindDecr, key, delta)
}

// --- Execute ---------------------------------------------------------------

// Execute dispatches all queued commands. It groups them by server, issues
// one goroutine per server, writes all of that server's commands back-to-back
// over a single pooled connection, and reads responses in order. The returned
// error is the first wire-level error encountered across servers (nil if
// every connection completed cleanly); when more than one server fails, the
// error is annotated with the failure count. Per-command outcomes are always
// available on each queued command's result handle regardless of the
// top-level error.
//
// A Pipeline can be Executed at most once; subsequent calls return
// ErrPipelineAlreadyExecuted.
func (p *Pipeline) Execute() error {
	if p.executed {
		return ErrPipelineAlreadyExecuted
	}
	p.executed = true
	if len(p.cmds) == 0 {
		return nil
	}

	// Group by addr, preserving insertion order both across and within groups.
	// net.Addr is usable as a map key because ServerList returns the same
	// *staticAddr pointer for the same server on every PickServer call.
	type group struct {
		addr net.Addr
		idxs []int
	}
	groups := make(map[net.Addr]*group, 3)
	var order []net.Addr
	for i := range p.cmds {
		addr := p.cmds[i].addr
		g, ok := groups[addr]
		if !ok {
			g = &group{addr: addr}
			groups[addr] = g
			order = append(order, addr)
		}
		g.idxs = append(g.idxs, i)
	}

	// Fast path: single-server pipeline runs inline, skipping the goroutine
	// spawn + channel round-trip. This is the common case for uniformly
	// hashed small batches and shaves real latency on localhost.
	if len(order) == 1 {
		g := groups[order[0]]
		return p.runGroup(g.addr, g.idxs)
	}

	errs := make(chan error, len(order))
	for _, a := range order {
		g := groups[a]
		go func(g *group) {
			errs <- p.runGroup(g.addr, g.idxs)
		}(g)
	}
	var firstErr error
	nErrs := 0
	for range order {
		if e := <-errs; e != nil {
			nErrs++
			if firstErr == nil {
				firstErr = e
			}
		}
	}
	if nErrs > 1 {
		return fmt.Errorf("memcache: pipeline: %d of %d server(s) failed; first: %w", nErrs, len(order), firstErr)
	}
	return firstErr
}

// runGroup executes one server's batch on a single connection. See the
// Pipeline type comment for abort/panic semantics.
func (p *Pipeline) runGroup(addr net.Addr, idxs []int) (retErr error) {
	cn, err := p.c.getConn(addr)
	if err != nil {
		for _, i := range idxs {
			p.cmds[i].abort(err)
		}
		return err
	}

	var done bool
	defer func() {
		if rec := recover(); rec != nil {
			perr := fmt.Errorf("memcache: panic in pipeline runGroup: %v", rec)
			for _, i := range idxs {
				p.cmds[i].abort(perr)
			}
			if !done {
				cn.nc.Close()
			}
			retErr = perr
		}
	}()

	rw := cn.rw

	for _, i := range idxs {
		if werr := writeCmd(rw.Writer, &p.cmds[i]); werr != nil {
			// Earlier commands may have auto-flushed to the server; their
			// outcomes are unknowable. Fail the whole batch honestly.
			for _, j := range idxs {
				p.cmds[j].abort(werr)
			}
			cn.nc.Close()
			done = true
			return werr
		}
	}
	cn.extendDeadline()
	if ferr := rw.Flush(); ferr != nil {
		for _, i := range idxs {
			p.cmds[i].abort(ferr)
		}
		cn.nc.Close()
		done = true
		return ferr
	}
	for k, i := range idxs {
		if rerr := readCmd(rw.Reader, cn, &p.cmds[i]); rerr != nil {
			for _, j := range idxs[k+1:] {
				p.cmds[j].abort(rerr)
			}
			cn.nc.Close()
			done = true
			return rerr
		}
	}
	cn.release()
	done = true
	return nil
}

// --- writeCmd / readCmd / abort --------------------------------------------

// writeCmd emits the wire bytes for a single queued command. It does NOT
// flush; runGroup does a single Flush after all commands are written.
//
// Uses bufio.Writer.AvailableBuffer() as a zero-allocation scratch area —
// we append into the bufio's own internal buffer space, then w.Write copies
// it back (a near-free intra-buffer memcpy) and advances the write cursor.
// This avoids the heap escape of a stack-array scratch buffer, which
// escape-analysis can't prove safe across bufio.Write.
func writeCmd(w *bufio.Writer, c *pipeCmd) error {
	switch c.kind {
	case kindStorage:
		buf := w.AvailableBuffer()
		buf = append(buf, c.verb...)
		buf = append(buf, ' ')
		buf = append(buf, c.key...)
		buf = append(buf, ' ')
		buf = strconv.AppendUint(buf, uint64(c.flags), 10)
		buf = append(buf, ' ')
		buf = strconv.AppendInt(buf, int64(c.exp), 10)
		buf = append(buf, ' ')
		buf = strconv.AppendInt(buf, int64(len(c.value)), 10)
		if c.verb == "cas" {
			buf = append(buf, ' ')
			buf = strconv.AppendUint(buf, c.casID, 10)
		}
		buf = append(buf, '\r', '\n')
		if _, err := w.Write(buf); err != nil {
			return err
		}
		if _, err := w.Write(c.value); err != nil {
			return err
		}
		_, err := w.Write(crlf)
		return err

	case kindGets:
		if c.keys == nil {
			buf := w.AvailableBuffer()
			buf = append(buf, "gets "...)
			buf = append(buf, c.key...)
			buf = append(buf, '\r', '\n')
			_, err := w.Write(buf)
			return err
		}
		if _, err := w.WriteString("gets"); err != nil {
			return err
		}
		for _, k := range c.keys {
			if err := w.WriteByte(' '); err != nil {
				return err
			}
			if _, err := w.WriteString(k); err != nil {
				return err
			}
		}
		_, err := w.Write(crlf)
		return err

	case kindGat:
		buf := w.AvailableBuffer()
		buf = append(buf, "gat "...)
		buf = strconv.AppendInt(buf, int64(c.exp), 10)
		buf = append(buf, ' ')
		buf = append(buf, c.key...)
		buf = append(buf, '\r', '\n')
		_, err := w.Write(buf)
		return err

	case kindDelete:
		buf := w.AvailableBuffer()
		buf = append(buf, "delete "...)
		buf = append(buf, c.key...)
		buf = append(buf, '\r', '\n')
		_, err := w.Write(buf)
		return err

	case kindTouch:
		buf := w.AvailableBuffer()
		buf = append(buf, "touch "...)
		buf = append(buf, c.key...)
		buf = append(buf, ' ')
		buf = strconv.AppendInt(buf, int64(c.exp), 10)
		buf = append(buf, '\r', '\n')
		_, err := w.Write(buf)
		return err

	case kindIncr, kindDecr:
		buf := w.AvailableBuffer()
		if c.kind == kindIncr {
			buf = append(buf, "incr "...)
		} else {
			buf = append(buf, "decr "...)
		}
		buf = append(buf, c.key...)
		buf = append(buf, ' ')
		buf = strconv.AppendUint(buf, c.delta, 10)
		buf = append(buf, '\r', '\n')
		_, err := w.Write(buf)
		return err
	}
	return fmt.Errorf("memcache: writeCmd: unknown kind %d", c.kind)
}

// readCmd consumes this command's response(s) from r. Per-command logical
// errors are stored on the result and returned as nil (pipeline continues);
// wire-level errors are returned to abort the remaining batch.
func readCmd(r *bufio.Reader, cn *conn, c *pipeCmd) error {
	cn.extendDeadline()
	switch c.kind {
	case kindStorage:
		err := readStorageResp(r)
		c.srRes.err = err
		if err != nil && !resumableError(err) {
			return err
		}
		return nil

	case kindGets:
		// Single-key Get or multi-key GetMulti bucket — same protocol.
		if c.grRes != nil {
			err := parseGetResponse(r, cn, func(it *Item) {
				c.grRes.item = it
			})
			return err
		}
		addr := c.addr
		gmr := c.gmrRes
		err := parseGetResponse(r, cn, func(it *Item) {
			gmr.mu.Lock()
			gmr.items[it.Key] = it
			gmr.mu.Unlock()
		})
		if err != nil {
			gmr.recordErr(addr, err)
		}
		return err

	case kindGat:
		// gat returns either VALUE ... END or END on miss; same as get.
		err := parseGetResponse(r, cn, func(it *Item) {
			c.grRes.item = it
		})
		return err

	case kindDelete:
		err := readDeleteResp(r)
		c.drRes.err = err
		if err != nil && !resumableError(err) {
			return err
		}
		return nil

	case kindTouch:
		err := readTouchResp(r)
		c.trRes.err = err
		if err != nil && !resumableError(err) {
			return err
		}
		return nil

	case kindIncr, kindDecr:
		v, err := readIncrDecrResp(r)
		c.irRes.val = v
		c.irRes.err = err
		if err != nil && !resumableError(err) {
			return err
		}
		return nil
	}
	return fmt.Errorf("memcache: readCmd: unknown kind %d", c.kind)
}

// abort delivers err to this command's result handle when the pipeline could
// not (or did not) read the command's response. Every result type records
// "first error wins" so aborting twice is harmless. Nil-tolerant on each
// result pointer so a recovered panic in runGroup can safely call abort on
// every cmd without risking a second panic.
func (c *pipeCmd) abort(err error) {
	switch c.kind {
	case kindStorage:
		if c.srRes != nil && c.srRes.err == nil {
			c.srRes.err = err
		}
	case kindGets:
		if c.grRes != nil {
			if c.grRes.err == nil {
				c.grRes.err = err
			}
		} else if c.gmrRes != nil {
			c.gmrRes.recordErr(c.addr, err)
		}
	case kindGat:
		if c.grRes != nil && c.grRes.err == nil {
			c.grRes.err = err
		}
	case kindDelete:
		if c.drRes != nil && c.drRes.err == nil {
			c.drRes.err = err
		}
	case kindTouch:
		if c.trRes != nil && c.trRes.err == nil {
			c.trRes.err = err
		}
	case kindIncr, kindDecr:
		if c.irRes != nil && c.irRes.err == nil {
			c.irRes.err = err
		}
	}
}
