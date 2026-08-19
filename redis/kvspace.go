package redis

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/array2d/kvspace-go"
	goredis "github.com/redis/go-redis/v9"
)

// ── helpers ─────────────────────────────────────────────────────────────────────

// ── Get ───────────────────────────────────────────────────────────────────────

func (r *redisImpl) Get(prefix string, keys []string) []kvspace.XValue {
	ctx := bg
	assertDir(prefix)
	prefix = r.resolvePath(ctx, prefix)

	var extT string
	if data, err := r.rdb.Get(ctx, prefix).Bytes(); err == nil {
		head := kvspace.DecodeXValueHead(data)
		if head.Kind == kvspace.KindExtIndex {
			extT = kvspace.DecodeExtIndex(head.Raw).ExtPath()
		}
	}

	results := make([]kvspace.XValue, len(keys))
	for i, k := range keys {
		full := kvspace.JoinPath(prefix, k)

		if isDir(full) {
			results[i] = r.getDir(ctx, full)
			continue
		}

		data, err := r.rdb.Get(ctx, full).Bytes()
		if err == nil {
			results[i] = kvspace.DecodeXValueHead(data).Decode()
			continue
		}
		if err != goredis.Nil {
			panic(fmt.Errorf("%w: key=%s err=%v", kvspace.ErrGet, full, err))
		}

		if extT != "" {
			targetKey := kvspace.JoinPath(extT, k)
			data, err := r.rdb.Get(ctx, targetKey).Bytes()
			if err == nil {
				results[i] = kvspace.DecodeXValueHead(data).Decode()
				continue
			}
			if err != goredis.Nil {
				panic(fmt.Errorf("%w: ext fallback key=%s err=%v", kvspace.ErrGet, targetKey, err))
			}
		}
		results[i] = kvspace.None{}
	}
	return results
}

func (r *redisImpl) getDir(ctx context.Context, dir string) kvspace.XValue {
	data, err := r.rdb.Get(ctx, dir).Bytes()
	if err != nil {
		if err == goredis.Nil {
			return kvspace.None{}
		}
		panic(fmt.Errorf("%w: getDir %s err=%v", kvspace.ErrGet, dir, err))
	}
	return kvspace.DecodeXValueHead(data).Decode()
}

// ── 目录 index 读写 ────────────────────────────────────────────────────────────

func (r *redisImpl) readDirIndex(ctx context.Context, dir string) []string {
	data, err := r.rdb.Get(ctx, dir).Bytes()
	if err != nil {
		if err == goredis.Nil {
			return nil
		}
		panic(fmt.Errorf("%w: readDirIndex %s err=%v", kvspace.ErrGet, dir, err))
	}
	v := kvspace.DecodeXValueHead(data).Decode()
	if kvspace.IsNone(v) {
		return nil
	}
	switch v := v.(type) {
	case kvspace.Index:
		c := v.Children()
		if len(c) == 1 && c[0] == "" {
			return nil
		}
		return c
	case kvspace.ExtIndex:
		return v.Children()
	default:
		panic(fmt.Sprintf("readDirIndex: unexpected kind %s", v.Kind()))
	}
}

func (r *redisImpl) addChild(ctx context.Context, pipe goredis.Pipeliner, parent, name string) {
	data, err := r.rdb.Get(ctx, parent).Bytes()
	if err != nil {
		if err == goredis.Nil {
			pipe.Set(ctx, parent, kvspace.NewIndex([]string{name}).Encode(), 0)
			return
		}
		panic(fmt.Errorf("%w: addChild %s err=%v", kvspace.ErrGet, parent, err))
	}
	v := kvspace.DecodeXValueHead(data).Decode()
	switch v := v.(type) {
	case kvspace.Index:
		nodes := v.Children()
		if len(nodes) == 1 && nodes[0] == "" {
			nodes = nil
		}
		for _, n := range nodes {
			if n == name {
				return
			}
		}
		nodes = append(nodes, name)
		pipe.Set(ctx, parent, kvspace.NewIndex(nodes).Encode(), 0)
	case kvspace.ExtIndex:
		for _, c := range v.Children() {
			if c == name {
				return
			}
		}
		childs := append(v.Children(), name)
		pipe.Set(ctx, parent, kvspace.NewExtIndex(childs, v.ExtPath()).Encode(), 0)
	default:
		panic(fmt.Sprintf("addChild: unexpected kind %s", v.Kind()))
	}
}

func (r *redisImpl) removeChild(ctx context.Context, pipe goredis.Pipeliner, parent, name string) {
	data, err := r.rdb.Get(ctx, parent).Bytes()
	if err != nil {
		if err == goredis.Nil {
			return
		}
		panic(fmt.Errorf("%w: removeChild %s/%s err=%v", kvspace.ErrGet, parent, name, err))
	}
	v := kvspace.DecodeXValueHead(data).Decode()
	switch v := v.(type) {
	case kvspace.Index:
		nodes := v.Children()
		if len(nodes) == 1 && nodes[0] == "" {
			nodes = nil
		}
		filtered := make([]string, 0, len(nodes))
		for _, n := range nodes {
			if n != name && n != name+kvspace.DirIndexSuf {
				filtered = append(filtered, n)
			}
		}
		pipe.Set(ctx, parent, kvspace.NewIndex(filtered).Encode(), 0)
	case kvspace.ExtIndex:
		filtered := make([]string, 0, len(v.Children()))
		for _, c := range v.Children() {
			if c != name && c != name+kvspace.DirIndexSuf {
				filtered = append(filtered, c)
			}
		}
		pipe.Set(ctx, parent, kvspace.NewExtIndex(filtered, v.ExtPath()).Encode(), 0)
	default:
		panic(fmt.Sprintf("removeChild: unexpected kind %s", v.Kind()))
	}
}

// ── Mkindex ───────────────────────────────────────────────────────────────────

func (r *redisImpl) Mkindex(path string) error {
	ctx := bg
	if !isDir(path) {
		return fmt.Errorf("%w: Mkindex %s", kvspace.ErrDirMustEndWithSlash, path)
	}
	resolved := r.resolvePath(ctx, path)

	parts := strings.Split(strings.Trim(resolved, kvspace.PathSep), kvspace.PathSep)
	cur := kvspace.PathSep
	for _, p := range parts {
		cur = kvspace.JoinPath(cur, p) + kvspace.DirIndexSuf
		if r.readDirIndex(ctx, cur) != nil {
			continue
		}
		parent, name := parentName(cur)
		pipe := r.rdb.Pipeline()
		r.addChild(ctx, pipe, parent, name+kvspace.DirIndexSuf)
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("%w: Mkindex %s err=%v", kvspace.ErrPipeExec, cur, err)
		}
	}
	return nil
}

// ── Set ───────────────────────────────────────────────────────────────────────

func (r *redisImpl) Set(pairs []kvspace.KVPair) error {
	ctx := bg
	pipe := r.rdb.Pipeline()

	type childEntry struct{ parent, name string }
	var children []childEntry

	for _, p := range pairs {
		key, val := p.Key, p.Val
		resolved := r.resolvePath(ctx, key)

		if strings.Contains(resolved, "//") {
			panic(fmt.Errorf("Set: double-slash in key %q", resolved))
		}
		switch val.(type) {
		case kvspace.Index, kvspace.ExtIndex:
			if !isDir(resolved) {
				panic(fmt.Errorf("Set: index/extindex value at non-directory key %q", resolved))
			}
		}

		if isDir(resolved) {
			parent, name := parentName(resolved)
			kvspace.MkIndexRecursive(r, parent)
			pipe.Set(ctx, resolved, val.Encode(), 0)
			children = append(children, childEntry{parent, name + kvspace.DirIndexSuf})
		} else {
			parent, name := parentName(resolved)
			kvspace.MkIndexRecursive(r, parent)

			if data, err := r.rdb.Get(ctx, parent).Bytes(); err == nil {
				head := kvspace.DecodeXValueHead(data)
				if head.Kind == kvspace.KindExtIndex {
					extT := kvspace.DecodeExtIndex(head.Raw).ExtPath()
					localNodes := r.readDirIndex(ctx, parent)
					localExists := false
					for _, n := range localNodes {
						if n == name {
							localExists = true
							break
						}
					}
					if !localExists {
						extNodes := r.readDirIndex(ctx, extT)
						for _, n := range extNodes {
							if n == name {
								panic(fmt.Errorf("%w: %s", kvspace.ErrExtWrite, resolved))
							}
						}
					}
				}
			}

			pipe.Set(ctx, resolved, val.Encode(), 0)
			children = append(children, childEntry{parent, name})
		}
	}

	parentChildren := make(map[string][]string, len(children))
	for _, c := range children {
		parentChildren[c.parent] = append(parentChildren[c.parent], c.name)
	}
	for parent, names := range parentChildren {
		data, err := r.rdb.Get(ctx, parent).Bytes()
		if err != nil && err != goredis.Nil {
			panic(fmt.Errorf("%w: addChild %s err=%v", kvspace.ErrGet, parent, err))
		}
		var nodes []string
		var extpath string
		isExt := false
		if err != goredis.Nil {
			v := kvspace.DecodeXValueHead(data).Decode()
			switch v := v.(type) {
			case kvspace.Index:
				nodes = v.Children()
				if len(nodes) == 1 && nodes[0] == "" {
					nodes = nil
				}
			case kvspace.ExtIndex:
				nodes = v.Children()
				extpath = v.ExtPath()
				isExt = true
			default:
				panic(fmt.Sprintf("Set parentChildren: unexpected kind %s", v.Kind()))
			}
		}
		seen := make(map[string]bool, len(nodes)+len(names))
		for _, n := range nodes {
			seen[n] = true
		}
		for _, n := range names {
			if !seen[n] {
				nodes = append(nodes, n)
				seen[n] = true
			}
		}
		if isExt {
			pipe.Set(ctx, parent, kvspace.NewExtIndex(nodes, extpath).Encode(), 0)
		} else {
			pipe.Set(ctx, parent, kvspace.NewIndex(nodes).Encode(), 0)
		}
	}

	_, err := pipe.Exec(ctx)
	return err
}

// incrScript: one EVAL mkdir-p of ancestors, increments the Char counter
// as a decimal string, and merges each path segment into its parent index.
// Dirs are checked before the counter write. Returns the new value as a
// string so int64 stays exact.
//
// KEYS[1]=counter KEYS[2]=parent KEYS[3]=grandparent ... KEYS[#]=/
// ARGV[i] = name of KEYS[i] inside KEYS[i+1]
const incrScript = `
local function u32le(n)
  local b1 = n % 256; n = math.floor(n / 256)
  local b2 = n % 256; n = math.floor(n / 256)
  local b3 = n % 256; n = math.floor(n / 256)
  return string.char(b1, b2, b3, n % 256)
end
local function read_u32le(s, off)
  local b1, b2, b3, b4 = string.byte(s, off, off + 3)
  return b1 + b2 * 256 + b3 * 65536 + b4 * 16777216
end
local function tlv_encode(kind, raw, al)
  return string.char(#kind) .. kind .. u32le(al) .. u32le(#raw) .. raw
end
local function tlv_decode(data)
  if not data or #data < 9 then return nil end
  local klen = string.byte(data, 1)
  if #data < 1 + klen + 8 then return nil end
  local kind = string.sub(data, 2, 1 + klen)
  local rawlen = read_u32le(data, 6 + klen)
  local raw = string.sub(data, 10 + klen, 9 + klen + rawlen)
  return kind, raw
end
local function is_digits(s)
  if not s or #s == 0 then return false end
  for i = 1, #s do
    local c = string.byte(s, i)
    if c < 48 or c > 57 then return false end
  end
  return true
end
local function inc_digits(s)
  local t = {string.byte(s, 1, #s)}
  local carry = 1
  for i = #t, 1, -1 do
    local d = t[i] - 48 + carry
    if d >= 10 then
      t[i] = 48
      carry = 1
    else
      t[i] = 48 + d
      carry = 0
      break
    end
  end
  if carry == 1 then
    return '1' .. string.char(unpack(t))
  end
  return string.char(unpack(t))
end
local function has_child(raw, name)
  if raw == '' then return false end
  for part in string.gmatch(raw, '[^\n]+') do
    if part == name then return true end
  end
  return false
end

local function strip_zeros(s)
  while #s > 1 and string.sub(s, 1, 1) == '0' do
    s = string.sub(s, 2)
  end
  return s
end
local function merge(dir, name)
  local data = redis.call('GET', dir)
  if not data then
    redis.call('SET', dir, tlv_encode('index', name, 1))
    return
  end
  local kind, raw = tlv_decode(data)
  if kind ~= 'index' and kind ~= 'extindex' then
    return redis.error_reply('incr parent is not a directory')
  end
  if has_child(raw, name) then return end
  if raw == '' then
    redis.call('SET', dir, tlv_encode(kind, name, 1))
  else
    redis.call('SET', dir, tlv_encode(kind, raw .. '\n' .. name, 1))
  end
end

for i = #KEYS, 2, -1 do
  local data = redis.call('GET', KEYS[i])
  if data then
    local kind = tlv_decode(data)
    if kind ~= 'index' and kind ~= 'extindex' then
      return redis.error_reply('incr parent is not a directory')
    end
  else
    redis.call('SET', KEYS[i], tlv_encode('index', '', 1))
  end
end

local key = KEYS[1]
local data = redis.call('GET', key)
local body
if not data then
  body = '1'
else
  local kind, raw = tlv_decode(data)
  if kind ~= 'string' or not is_digits(raw) then
    return redis.error_reply('incr target is not an integer')
  end
  raw = strip_zeros(raw)
  if #raw > 19 or (#raw == 19 and raw >= '9223372036854775807') then
    return redis.error_reply('incr overflow')
  end
  body = inc_digits(raw)
end
redis.call('SET', key, tlv_encode('string', body, #body))

for i = 1, #ARGV do
  merge(KEYS[i + 1], ARGV[i])
end
return body
`

func (r *redisImpl) Incr(key string) (int64, error) {
	ctx := bg
	if err := kvspace.ValidAbsPath(key); err != nil {
		return 0, err
	}
	if isDir(key) {
		return 0, fmt.Errorf("%w: %s", kvspace.ErrDirMustEndWithSlash, key)
	}
	resolved := r.resolvePath(ctx, key)
	parent, name := parentName(resolved)
	if err := r.refuseExtOnly(ctx, parent, name, resolved); err != nil {
		return 0, err
	}

	keys := []string{resolved}
	args := []any{}
	cur := resolved
	for {
		p, n := parentName(cur)
		if isDir(cur) {
			n += kvspace.DirIndexSuf
		}
		keys = append(keys, p)
		args = append(args, n)
		if p == kvspace.PathSep {
			break
		}
		cur = p
	}

	raw, err := r.rdb.Eval(ctx, incrScript, keys, args...).Text()
	if err != nil {
		if strings.Contains(err.Error(), "not an integer") {
			return 0, fmt.Errorf("incr %s: %w", resolved, kvspace.ErrNotInteger)
		}
		if strings.Contains(err.Error(), "not a directory") {
			return 0, fmt.Errorf("incr %s: %w", resolved, kvspace.ErrNotDir)
		}
		if strings.Contains(err.Error(), "overflow") {
			return 0, fmt.Errorf("incr %s: %w", resolved, kvspace.ErrIncrOverflow)
		}
		return 0, fmt.Errorf("incr %s: %w", resolved, err)
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("incr %s: %w", resolved, err)
	}
	return n, nil
}

func (r *redisImpl) Expire(key string, d time.Duration) error {
	ctx := bg
	if err := kvspace.ValidAbsPath(key); err != nil {
		return err
	}
	if isDir(key) {
		return fmt.Errorf("%w: %s", kvspace.ErrDirMustEndWithSlash, key)
	}
	if d <= 0 {
		return kvspace.ErrExpireTTL
	}
	resolved := r.resolvePath(ctx, key)
	n, err := r.rdb.Exists(ctx, resolved).Result()
	if err != nil {
		return fmt.Errorf("expire %s: %w", resolved, err)
	}
	if n == 0 {
		return kvspace.ErrExpireMissing
	}
	if err := r.rdb.PExpire(ctx, resolved, d).Err(); err != nil {
		return fmt.Errorf("expire %s: %w", resolved, err)
	}
	parent, name := parentName(resolved)
	pipe := r.rdb.Pipeline()
	r.removeChildExact(ctx, pipe, parent, name)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("expire %s: %w", resolved, err)
	}
	return nil
}

func (r *redisImpl) removeChildExact(ctx context.Context, pipe goredis.Pipeliner, parent, name string) {
	data, err := r.rdb.Get(ctx, parent).Bytes()
	if err != nil {
		if err == goredis.Nil {
			return
		}
		panic(fmt.Errorf("%w: removeChildExact %s/%s err=%v", kvspace.ErrGet, parent, name, err))
	}
	v := kvspace.DecodeXValueHead(data).Decode()
	switch v := v.(type) {
	case kvspace.Index:
		nodes := v.Children()
		if len(nodes) == 1 && nodes[0] == "" {
			nodes = nil
		}
		filtered := make([]string, 0, len(nodes))
		for _, n := range nodes {
			if n != name {
				filtered = append(filtered, n)
			}
		}
		pipe.Set(ctx, parent, kvspace.NewIndex(filtered).Encode(), 0)
	case kvspace.ExtIndex:
		filtered := make([]string, 0, len(v.Children()))
		for _, c := range v.Children() {
			if c != name {
				filtered = append(filtered, c)
			}
		}
		pipe.Set(ctx, parent, kvspace.NewExtIndex(filtered, v.ExtPath()).Encode(), 0)
	default:
		panic(fmt.Sprintf("removeChildExact: unexpected kind %s", v.Kind()))
	}
}

func (r *redisImpl) refuseExtOnly(ctx context.Context, parent, name, resolved string) error {
	data, err := r.rdb.Get(ctx, parent).Bytes()
	if err != nil {
		return nil
	}
	head := kvspace.DecodeXValueHead(data)
	if head.Kind != kvspace.KindExtIndex {
		return nil
	}
	if _, err := r.rdb.Get(ctx, resolved).Bytes(); err == nil {
		return nil
	}
	extT := kvspace.DecodeExtIndex(head.Raw).ExtPath()
	for _, n := range r.readDirIndex(ctx, parent) {
		if n == name {
			return nil
		}
	}
	for _, n := range r.readDirIndex(ctx, extT) {
		if n == name {
			return fmt.Errorf("%w: %s", kvspace.ErrExtWrite, resolved)
		}
	}
	return nil
}

// ── List ──────────────────────────────────────────────────────────────────────

func (r *redisImpl) List(prefix string, expandExt bool) []string {
	ctx := bg
	assertDir(prefix)
	resolved := r.resolvePath(ctx, prefix)
	if !isDir(resolved) {
		return nil
	}

	members := r.readDirIndex(ctx, resolved)

	var extMembers []string
	if expandExt {
		if data, err := r.rdb.Get(ctx, resolved).Bytes(); err == nil {
			head := kvspace.DecodeXValueHead(data)
			if head.Kind == kvspace.KindExtIndex {
				extT := kvspace.DecodeExtIndex(head.Raw).ExtPath()
				extMembers = r.readDirIndex(ctx, extT)
			}
		}
	}

	localSet := make(map[string]bool, len(members))
	var result []string
	for _, m := range members {
		localSet[m] = true
		result = append(result, m)
	}
	for _, m := range extMembers {
		if localSet[m] {
			continue
		}
		result = append(result, m)
	}
	return result
}

// ── Del ───────────────────────────────────────────────────────────────────────

func (r *redisImpl) Del(keys ...string) error {
	ctx := bg
	pipe := r.rdb.Pipeline()

	for _, key := range keys {
		resolved := r.resolveParent(ctx, key)
		parent, name := parentName(resolved)

		if data, err := r.rdb.Get(ctx, parent).Bytes(); err == nil {
			head := kvspace.DecodeXValueHead(data)
			if head.Kind == kvspace.KindExtIndex {
				extT := kvspace.DecodeExtIndex(head.Raw).ExtPath()
				localNodes := r.readDirIndex(ctx, parent)
				localExists := false
				for _, n := range localNodes {
					if n == name {
						localExists = true
						break
					}
				}
				if !localExists {
					extNodes := r.readDirIndex(ctx, extT)
					for _, n := range extNodes {
						if n == name {
							panic(fmt.Errorf("%w: %s", kvspace.ErrExtDel, resolved))
						}
					}
				}
			}
		}

		if isDir(resolved) {
			linkKey := resolved[:len(resolved)-len(kvspace.DirIndexSuf)]
			pipe.Del(ctx, linkKey)
			pipe.Del(ctx, resolved)
		} else {
			pipe.Del(ctx, resolved)
		}
		r.removeChild(ctx, pipe, parent, name)
	}

	_, err := pipe.Exec(ctx)
	return err
}

// ── DelTree ───────────────────────────────────────────────────────────────────

func (r *redisImpl) DelTree(prefix string) error {
	ctx := bg

	linkKey := prefix
	if isDir(linkKey) && linkKey != kvspace.PathSep {
		linkKey = linkKey[:len(linkKey)-len(kvspace.DirIndexSuf)]
	}
	data, err := r.rdb.Get(ctx, linkKey).Bytes()
	if err == nil {
		head := kvspace.DecodeXValueHead(data)
		if head.Kind == kvspace.KindLinkIndex {
			return r.Del(prefix)
		}
	} else if err != goredis.Nil {
		panic(fmt.Errorf("%w: DelTree %s err=%v", kvspace.ErrGet, prefix, err))
	}

	resolved := r.resolvePath(ctx, prefix)
	keys := r.collectKeys(ctx, resolved)

	pipe := r.rdb.Pipeline()
	pipe.Del(ctx, resolved)
	for _, k := range keys {
		pipe.Del(ctx, k)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}

	parent, name := parentName(resolved)
	pipe = r.rdb.Pipeline()
	r.removeChild(ctx, pipe, parent, name)
	_, err = pipe.Exec(ctx)
	return err
}

// ── Notify / Watch ────────────────────────────────────────────────────────────

func (r *redisImpl) Notify(key string, val kvspace.XValue) error {
	ctx := bg
	resolved := r.resolvePath(ctx, key)
	return r.rdb.LPush(ctx, notifyPrefix+resolved, val.Encode()).Err()
}

func (r *redisImpl) Watch(key string, timeout time.Duration) kvspace.XValue {
	_, v := r.WatchAny([]string{key}, timeout)
	return v
}

func (r *redisImpl) WatchAny(keys []string, timeout time.Duration) (string, kvspace.XValue) {
	if len(keys) == 0 {
		panic("kvspace: WatchAny requires at least one key")
	}
	ctx := bg
	rkeys := make([]string, 0, len(keys))
	back := make(map[string]string, len(keys))
	seen := map[string]bool{}
	for _, k := range keys {
		if err := kvspace.ValidAbsPath(k); err != nil {
			panic(err)
		}
		rk := notifyPrefix + r.resolvePath(ctx, k)
		if seen[rk] {
			continue
		}
		seen[rk] = true
		rkeys = append(rkeys, rk)
		back[rk] = k
	}
	results, err := r.rdb.BLPop(ctx, timeout, rkeys...).Result()
	if err != nil || len(results) < 2 {
		return "", kvspace.None{}
	}
	return back[results[0]], kvspace.DecodeXValueHead([]byte(results[1])).Decode()
}

// ── Link ──────────────────────────────────────────────────────────────────────

func (r *redisImpl) Link(target, linkpath string) error {
	ctx := bg

	if isDir(target) != isDir(linkpath) {
		return fmt.Errorf("%w: %s → %s", kvspace.ErrLinkTypeMismatch, target, linkpath)
	}

	resolved := r.resolveParent(ctx, linkpath)

	storeKey := resolved
	if isDir(storeKey) {
		storeKey = storeKey[:len(storeKey)-len(kvspace.DirIndexSuf)]
	}

	parent, name := parentName(resolved)
	kvspace.MkIndexRecursive(r, parent)

	pipe := r.rdb.Pipeline()
	pipe.Set(ctx, storeKey, kvspace.NewLinkIndex(target).Encode(), 0)
	if isDir(resolved) {
		name += kvspace.DirIndexSuf
	}
	r.addChild(ctx, pipe, parent, name)
	_, err := pipe.Exec(ctx)
	return err
}

// ── ExtIndex ──────────────────────────────────────────────────────────────────

func (r *redisImpl) ExtIndex(path, extpath string) error {
	ctx := bg
	if !isDir(path) || !isDir(extpath) {
		return fmt.Errorf("%w: ExtIndex path=%s extpath=%s", kvspace.ErrDirMustEndWithSlash, path, extpath)
	}

	if data, err := r.rdb.Get(ctx, extpath).Bytes(); err == nil {
		head := kvspace.DecodeXValueHead(data)
		if head.Kind == kvspace.KindExtIndex {
			return fmt.Errorf("%w: %s", kvspace.ErrExtCascade, extpath)
		}
	} else if err != goredis.Nil {
		panic(fmt.Errorf("%w: ExtIndex extpath=%s err=%v", kvspace.ErrGet, extpath, err))
	}

	resolved := r.resolveParent(ctx, path)
	parent, name := parentName(resolved)
	kvspace.MkIndexRecursive(r, parent)

	pipe := r.rdb.Pipeline()
	pipe.Set(ctx, resolved, kvspace.NewExtIndex(nil, extpath).Encode(), 0)
	r.addChild(ctx, pipe, parent, name+kvspace.DirIndexSuf)
	_, err := pipe.Exec(ctx)
	return err
}

// ── UnLink ────────────────────────────────────────────────────────────────────

func (r *redisImpl) UnLink(path string) error {
	ctx := bg
	resolved := r.resolveParent(ctx, path)

	linkKey := resolved
	if isDir(linkKey) {
		linkKey = linkKey[:len(linkKey)-len(kvspace.DirIndexSuf)]
	}
	data, err := r.rdb.Get(ctx, linkKey).Bytes()
	if err == nil {
		head := kvspace.DecodeXValueHead(data)
		if head.Kind == kvspace.KindLinkIndex {
			pipe := r.rdb.Pipeline()
			pipe.Del(ctx, linkKey)
			parent, name := parentName(resolved)
			r.removeChild(ctx, pipe, parent, name)
			_, err = pipe.Exec(ctx)
			return err
		}
	} else if err != goredis.Nil {
		panic(fmt.Errorf("%w: UnLink %s err=%v", kvspace.ErrGet, path, err))
	}

	pipe := r.rdb.Pipeline()
	pipe.Del(ctx, resolved)
	parent, name := parentName(resolved)
	r.removeChild(ctx, pipe, parent, name)
	_, err = pipe.Exec(ctx)
	return err
}

// ── Clear / DisConn ───────────────────────────────────────────────────────────

func (r *redisImpl) Clear() error   { return r.rdb.FlushDB(bg).Err() }
func (r *redisImpl) DisConn() error { return r.rdb.Close() }
