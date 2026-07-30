// Package kvspace 抽象 KV 存储。
package kvspace

import "time"

// KVPair 用于批量写入，顺序确定（非 map）。
type KVPair struct {
	Key string
	Val XValue
}

// KVSpace 是支持目录、链接和通知的路径 KV 接口。
type KVSpace interface {
	Get(prefix string, keys []string) []XValue      // 读直接子项（key 无 /）；缺失为 None
	Set(pairs []KVPair) error                       // 顺序写入；失败不回滚
	List(prefix string, expandExt bool) []string    // 列子项；expandExt 合并扩展层
	Del(keys ...string) error                       // 顺序删除；末端链接不穿透；失败不回滚
	DelTree(prefix string) error                    // 删精确 key 和 / 子树；末端链接不穿透
	Notify(key string, val XValue) error            // 投递瞬时值，不写存储
	Watch(key string, timeout time.Duration) XValue // 等待通知；超时返回 None
	Mkindex(path string) error                      // 递归建目录；path 以 / 结尾
	Link(target, linkpath string) error             // 创建路径映射
	ExtIndex(path, extpath string) error            // 创建本地写层和只读扩展层
	UnLink(path string) error                       // 移除 link 或 extindex
	Clear() error                                   // Redis 实现会 FLUSHDB
	DisConn() error
}
