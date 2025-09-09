package ctprocessor

import "sync"

// lruEntry represents a node in the doubly linked LRU list.
type lruEntry struct {
    key   string
    value regCacheEntry
    prev  *lruEntry
    next  *lruEntry
}

// lruCache is a simple, goroutine-safe, size-bounded LRU cache for regCacheEntry.
type lruCache struct {
    mu       sync.Mutex
    cap      int
    m        map[string]*lruEntry
    head     *lruEntry // most-recent
    tail     *lruEntry // least-recent
    size     int
}

func newLRU(capacity int) *lruCache {
    if capacity < 0 {
        capacity = 0
    }
    return &lruCache{
        cap:  capacity,
        m:    make(map[string]*lruEntry, capacity),
        head: nil,
        tail: nil,
        size: 0,
    }
}

func (c *lruCache) Capacity() int { c.mu.Lock(); defer c.mu.Unlock(); return c.cap }
func (c *lruCache) Len() int      { c.mu.Lock(); defer c.mu.Unlock(); return c.size }

func (c *lruCache) Get(key string) (regCacheEntry, bool) {
    c.mu.Lock()
    defer c.mu.Unlock()
    if c.cap == 0 { return regCacheEntry{}, false }
    if e, ok := c.m[key]; ok {
        c.moveToFront(e)
        return e.value, true
    }
    return regCacheEntry{}, false
}

func (c *lruCache) Set(key string, val regCacheEntry) {
    c.mu.Lock()
    defer c.mu.Unlock()
    if c.cap == 0 { return }
    if e, ok := c.m[key]; ok {
        e.value = val
        c.moveToFront(e)
        return
    }
    // insert new
    e := &lruEntry{key: key, value: val}
    c.m[key] = e
    c.addToFront(e)
    c.size++
    if c.size > c.cap {
        c.evictTail()
    }
}

func (c *lruCache) addToFront(e *lruEntry) {
    e.prev = nil
    e.next = c.head
    if c.head != nil {
        c.head.prev = e
    }
    c.head = e
    if c.tail == nil {
        c.tail = e
    }
}

func (c *lruCache) moveToFront(e *lruEntry) {
    if c.head == e { return }
    // unlink
    if e.prev != nil { e.prev.next = e.next }
    if e.next != nil { e.next.prev = e.prev }
    if c.tail == e { c.tail = e.prev }
    // link at front
    e.prev = nil
    e.next = c.head
    if c.head != nil { c.head.prev = e }
    c.head = e
    if c.tail == nil { c.tail = e }
}

func (c *lruCache) evictTail() {
    if c.tail == nil { return }
    e := c.tail
    // unlink
    if e.prev != nil { e.prev.next = nil }
    c.tail = e.prev
    if c.tail == nil { c.head = nil }
    delete(c.m, e.key)
    c.size--
}

