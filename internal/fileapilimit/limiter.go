// Package fileapilimit controls HTTP request admission to OpenList mounts.
package fileapilimit

import (
	"container/list"
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

var ErrUnmounted = errors.New("storage unmounted while waiting for file API quota")

// Limiter admits requests in FIFO order at each mount. A request that needs
// several mounts takes a token from all of them at the same instant.
type Limiter struct {
	mu     sync.Mutex
	mounts map[uint]*mount
}

type mount struct {
	id      uint
	bucket  *rate.Limiter
	queue   list.List
	removed bool
}

type waiter struct {
	wake  chan struct{}
	slots []queueSlot
}

type queueSlot struct {
	mount *mount
	node  *list.Element
}

func New() *Limiter {
	return &Limiter{mounts: make(map[uint]*mount)}
}

// SetRate updates the mounted service's effective rate without resetting a
// live bucket. An absent or nonpositive rate leaves the mount unrestricted.
func (l *Limiter) SetRate(id uint, qps float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	m := l.mounts[id]
	if !(qps > 0) || math.IsInf(qps, 0) {
		if m != nil && m.bucket != nil {
			m.bucket = nil
			wakeQueue(m)
			l.forgetIdle(m)
		}
		return
	}
	if m == nil {
		m = &mount{id: id}
		l.mounts[id] = m
	}
	if m.bucket == nil {
		m.bucket = rate.NewLimiter(rate.Limit(qps), 1)
		wakeFront(m)
	} else if m.bucket.Limit() != rate.Limit(qps) {
		m.bucket.SetLimitAt(time.Now(), rate.Limit(qps))
		wakeFront(m)
	}
}

func (l *Limiter) Unmount(id uint) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if m := l.mounts[id]; m != nil {
		delete(l.mounts, id)
		m.removed = true
		wakeQueue(m)
	}
}

func (l *Limiter) Wait(ctx context.Context, ids ...uint) error {
	l.mu.Lock()
	w := l.enqueue(ids)
	l.mu.Unlock()
	if w == nil {
		return nil
	}
	defer func() {
		l.mu.Lock()
		l.dequeue(w)
		l.mu.Unlock()
	}()
	for {
		l.mu.Lock()
		granted, delay, err := l.admit(ctx, w, time.Now())
		l.mu.Unlock()
		if granted || err != nil {
			return err
		}
		wait(ctx, w.wake, delay)
	}
}

func (l *Limiter) enqueue(ids []uint) *waiter {
	var w *waiter
	seen := make(map[uint]bool, len(ids))
	for _, id := range ids {
		m := l.mounts[id]
		if m == nil || m.bucket == nil || seen[id] {
			continue
		}
		seen[id] = true
		if w == nil {
			w = &waiter{wake: make(chan struct{}, 1)}
		}
		w.slots = append(w.slots, queueSlot{mount: m, node: m.queue.PushBack(w)})
	}
	return w
}

// admit is called under mu. A non-head waiter wakes on queue changes. A head
// waiter also uses a timer for the next possible grant. The timer never grants
// a token itself, so overdue timers cannot cause a burst.
func (l *Limiter) admit(ctx context.Context, w *waiter, now time.Time) (bool, time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	for _, slot := range w.slots {
		if slot.mount.removed {
			return false, 0, ErrUnmounted
		}
	}
	var delay time.Duration
	for _, slot := range w.slots {
		m := slot.mount
		if m.bucket == nil {
			continue
		}
		if m.queue.Front() != slot.node {
			return false, 0, nil
		}
		if missing := 1 - m.bucket.TokensAt(now); missing > 0 {
			ns := math.Ceil(missing / float64(m.bucket.Limit()) * float64(time.Second))
			if ns >= float64(math.MaxInt64) {
				delay = time.Duration(math.MaxInt64)
			} else {
				delay = max(delay, time.Duration(ns), time.Nanosecond)
			}
		}
	}
	if delay != 0 {
		return false, delay, nil
	}
	for _, slot := range w.slots {
		if b := slot.mount.bucket; b != nil {
			b.AllowN(now, 1)
		}
	}
	return true, 0, nil
}

func (l *Limiter) dequeue(w *waiter) {
	for _, slot := range w.slots {
		m := slot.mount
		wasFront := m.queue.Front() == slot.node
		m.queue.Remove(slot.node)
		if wasFront {
			wakeFront(m)
		}
		l.forgetIdle(m)
	}
}

func (l *Limiter) forgetIdle(m *mount) {
	if m.bucket == nil && m.queue.Len() == 0 && l.mounts[m.id] == m {
		delete(l.mounts, m.id)
	}
}

func wakeFront(m *mount) {
	if node := m.queue.Front(); node != nil {
		wake(node.Value.(*waiter))
	}
}

func wakeQueue(m *mount) {
	for node := m.queue.Front(); node != nil; node = node.Next() {
		wake(node.Value.(*waiter))
	}
}

func wake(w *waiter) {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func wait(ctx context.Context, wake <-chan struct{}, delay time.Duration) {
	if delay == 0 {
		select {
		case <-ctx.Done():
		case <-wake:
		}
		return
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-wake:
	case <-timer.C:
	}
}
