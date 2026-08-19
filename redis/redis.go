// Package redis 提供 kvspace.KVSpace 的 Redis 实现。
package redis

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/array2d/kvspace-go"
	goredis "github.com/redis/go-redis/v9"
)

func init() { kvspace.Register("redis", ConnPool) }

var bg = context.Background()

var redisLogLv = func() int {
	if v, _ := strconv.Atoi(os.Getenv("KVSPACE_REDIS_LOG")); v > 0 {
		return v
	}
	return 0
}()

const notifyPrefix = "__notify:"

func Conn(dsn string) kvspace.KVSpace { return ConnPool(dsn) }

func ConnPool(dsn string) kvspace.KVSpace {
	poolSize := 16
	rdb := goredis.NewClient(&goredis.Options{
		Addr: dsn, PoolSize: poolSize,
		MinIdleConns: 4,
		PoolTimeout:  10 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second,
	})
	return &redisImpl{rdb: rdb}
}

// ── 实现体 ────────────────────────────────────────────────────────────────────

type redisImpl struct {
	rdb *goredis.Client
}

var _ kvspace.KVSpace = (*redisImpl)(nil)

// ── 目录与路径工具 ────────────────────────────────────────────────────────────

func isDir(path string) bool { return strings.HasSuffix(path, kvspace.DirIndexSuf) }

func assertDir(path string) {
	if path != kvspace.PathSep && !isDir(path) {
		panic(fmt.Errorf("%w: %s", kvspace.ErrDirMustEndWithSlash, path))
	}
}

func parentName(path string) (string, string) {
	if isDir(path) && path != kvspace.PathSep {
		path = path[:len(path)-len(kvspace.DirIndexSuf)]
	}
	parent, last := kvspace.SepPath(path)
	if parent != kvspace.PathSep {
		parent += kvspace.DirIndexSuf
	}
	return parent, last
}

// resolvePath 解析路径中所有 link，直接 panic 于异常。
func (r *redisImpl) resolvePath(ctx context.Context, path string) string {
	for {
		resolved, changed := r.resolveOne(ctx, path)
		if !changed {
			return resolved
		}
		path = resolved
	}
}

// resolveParent 解析父路径中的 link（末段不解析）。
func (r *redisImpl) resolveParent(ctx context.Context, path string) string {
	dirSuf := isDir(path) && path != kvspace.PathSep
	clean := path
	if dirSuf {
		clean = path[:len(path)-len(kvspace.DirIndexSuf)]
	}
	parent, last := kvspace.SepPath(clean)
	if parent == clean {
		return path
	}
	resolved := r.resolvePath(ctx, parent)
	result := kvspace.JoinPath(resolved, last)
	if dirSuf {
		result += kvspace.DirIndexSuf
	}
	return result
}

func (r *redisImpl) resolveOne(ctx context.Context, path string) (string, bool) {
	if path == kvspace.PathSep {
		return path, false
	}
	parts := strings.Split(strings.Trim(path, kvspace.PathSep), kvspace.PathSep)
	cur := kvspace.PathSep
	for i, p := range parts {
		cur = kvspace.JoinPath(cur, p)
		data, err := r.rdb.Get(ctx, cur).Bytes()
		if err == goredis.Nil {
			continue
		}
		if err != nil {
			panic(fmt.Errorf("%w: %s err=%v", kvspace.ErrResolve, cur, err))
		}
		v := kvspace.DecodeXValueHead(data).Decode()
		if li, ok := v.(kvspace.LinkIndex); ok {
			target := li.Target()
			if i+1 < len(parts) {
				return kvspace.JoinPath(target, strings.Join(parts[i+1:], kvspace.PathSep)), true
			}
			return target, true
		}
	}
	return path, false
}

func (r *redisImpl) collectKeys(ctx context.Context, prefix string) []string {
	pattern := prefix + "*"
	var keys []string
	var cursor uint64
	for {
		var batch []string
		var err error
		batch, cursor, err = r.rdb.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			panic(fmt.Errorf("%w: pattern=%s err=%v", kvspace.ErrScan, pattern, err))
		}
		keys = append(keys, batch...)
		if cursor == 0 {
			break
		}
	}
	return keys
}
