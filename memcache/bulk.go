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

// Bulk convenience wrappers built on Pipeline. Each groups commands by
// server, writes them back-to-back over one connection per server, and reads
// responses in order. Use these when you have many items to act on at once
// and don't need per-op result handles.

// SetMulti unconditionally stores every item. If any server connection hit a
// wire-level error, that error is returned in preference to per-item logical
// errors (ErrNotStored / ErrCASConflict / ErrMalformedKey), since a wire
// failure indicates systemic trouble whereas a logical error is a legitimate
// per-item outcome. If no wire error occurred, the first logical error is
// returned. All queued sets are attempted regardless of earlier errors.
func (c *Client) SetMulti(items []*Item) error {
	if len(items) == 0 {
		return nil
	}
	p := c.Pipeline()
	p.cmds = make([]pipeCmd, 0, len(items))
	results := make([]*SetResult, len(items))
	for i, it := range items {
		results[i] = p.Set(it)
	}
	execErr := p.Execute()
	if execErr != nil {
		return execErr
	}
	var firstItemErr error
	for _, r := range results {
		if err := r.Err(); err != nil {
			if !resumableError(err) {
				return err
			}
			if firstItemErr == nil {
				firstItemErr = err
			}
		}
	}
	return firstItemErr
}

// DeleteMulti deletes every key. Per-key cache misses are ignored. A
// wire-level error is returned in preference to any per-key error.
func (c *Client) DeleteMulti(keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	p := c.Pipeline()
	p.cmds = make([]pipeCmd, 0, len(keys))
	results := make([]*DeleteResult, len(keys))
	for i, k := range keys {
		results[i] = p.Delete(k)
	}
	if execErr := p.Execute(); execErr != nil {
		return execErr
	}
	for _, r := range results {
		if err := r.Err(); err != nil && err != ErrCacheMiss {
			return err
		}
	}
	return nil
}

// TouchMulti updates the TTL of every key to seconds. Per-key cache misses
// are ignored. A wire-level error is returned in preference to any per-key
// error.
func (c *Client) TouchMulti(keys []string, seconds int32) error {
	if len(keys) == 0 {
		return nil
	}
	p := c.Pipeline()
	p.cmds = make([]pipeCmd, 0, len(keys))
	results := make([]*TouchResult, len(keys))
	for i, k := range keys {
		results[i] = p.Touch(k, seconds)
	}
	if execErr := p.Execute(); execErr != nil {
		return execErr
	}
	for _, r := range results {
		if err := r.Err(); err != nil && err != ErrCacheMiss {
			return err
		}
	}
	return nil
}

// IncrementMulti atomically increments every key by its mapped delta. The
// returned map contains the post-increment value for each key that existed
// and was successfully updated. On a wire-level error the returned map is
// partial in an indeterminate way — keys that were aborted due to a conn
// failure are absent from the map the same way as keys that were missing
// from the cache. A wire error is returned in preference to per-key errors.
func (c *Client) IncrementMulti(ops map[string]uint64) (map[string]uint64, error) {
	return c.incrDecrMulti("incr", ops)
}

// DecrementMulti atomically decrements every key by its mapped delta. See
// IncrementMulti for error and map-partiality semantics.
func (c *Client) DecrementMulti(ops map[string]uint64) (map[string]uint64, error) {
	return c.incrDecrMulti("decr", ops)
}

func (c *Client) incrDecrMulti(verb string, ops map[string]uint64) (map[string]uint64, error) {
	out := make(map[string]uint64, len(ops))
	if len(ops) == 0 {
		return out, nil
	}
	p := c.Pipeline()
	p.cmds = make([]pipeCmd, 0, len(ops))
	keys := make([]string, 0, len(ops))
	results := make([]*IncrResult, 0, len(ops))
	for k, d := range ops {
		keys = append(keys, k)
		if verb == "incr" {
			results = append(results, p.Increment(k, d))
		} else {
			results = append(results, p.Decrement(k, d))
		}
	}
	execErr := p.Execute()
	for i, r := range results {
		v, err := r.Result()
		if err == nil {
			out[keys[i]] = v
		}
	}
	if execErr != nil {
		return out, execErr
	}
	for _, r := range results {
		if err := r.Err(); err != nil && err != ErrCacheMiss {
			return out, err
		}
	}
	return out, nil
}
