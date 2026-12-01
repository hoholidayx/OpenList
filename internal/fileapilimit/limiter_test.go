package fileapilimit

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func startWait(l *Limiter, ctx context.Context, ids ...uint) <-chan error {
	done := make(chan error, 1)
	go func() { done <- l.Wait(ctx, ids...) }()
	synctest.Wait()
	return done
}

func requireWaiting(t *testing.T, done <-chan error) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-done:
		t.Fatalf("admitted early with error %v", err)
	default:
	}
}

func requireResult(t *testing.T, done <-chan error, want error) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-done:
		if !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	default:
		t.Fatalf("still waiting, want %v", want)
	}
}

func TestFIFOAndFractionalRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := New()
		l.SetRate(1, 0.5)
		requireResult(t, startWait(l, t.Context(), 1), nil)
		first := startWait(l, t.Context(), 1)
		second := startWait(l, t.Context(), 1, 1)

		time.Sleep(2*time.Second - time.Millisecond)
		requireWaiting(t, first)
		requireWaiting(t, second)
		time.Sleep(time.Millisecond)
		requireResult(t, first, nil)
		requireWaiting(t, second)
		time.Sleep(2 * time.Second)
		requireResult(t, second, nil)
	})
}

func TestMountSetIsAtomicAndOtherMountsStayIndependent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := New()
		l.SetRate(1, 1)
		l.SetRate(2, 0.5)
		l.SetRate(3, 1)
		requireResult(t, startWait(l, t.Context(), 2), nil)
		both := startWait(l, t.Context(), 1, 2)
		later := startWait(l, t.Context(), 1)
		requireResult(t, startWait(l, t.Context(), 3, 4), nil)
		requireWaiting(t, both)
		requireWaiting(t, later)
		if got := l.mounts[1].bucket.TokensAt(time.Now()); got != 1 {
			t.Fatalf("waiting on the second mount consumed the first mount's token: %g", got)
		}

		time.Sleep(2 * time.Second)
		requireResult(t, both, nil)
		requireWaiting(t, later)
		time.Sleep(time.Second)
		requireResult(t, later, nil)
	})
}

func TestCancellationAndUnmountReleaseMountQueues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := New()
		l.SetRate(1, 1)
		l.SetRate(2, 1)
		requireResult(t, startWait(l, t.Context(), 1), nil)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		both := startWait(l, ctx, 1, 2)
		next := startWait(l, t.Context(), 2)
		requireWaiting(t, next)
		cancel()
		requireResult(t, both, context.Canceled)
		requireResult(t, next, nil)

		expiring, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer stop()
		timedOut := startWait(l, expiring, 1)
		time.Sleep(20 * time.Millisecond)
		requireResult(t, timedOut, context.DeadlineExceeded)
		unmounted := startWait(l, t.Context(), 1, 2)
		l.Unmount(1)
		requireResult(t, unmounted, ErrUnmounted)
		l.SetRate(1, 1)
		requireResult(t, startWait(l, t.Context(), 1), nil)
	})
}

func TestLiveRateUpdatePreservesTheBucket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := New()
		l.SetRate(1, 1)
		requireResult(t, startWait(l, t.Context(), 1), nil)
		queued := startWait(l, t.Context(), 1)
		l.SetRate(1, 2)
		requireWaiting(t, queued)
		time.Sleep(499 * time.Millisecond)
		requireWaiting(t, queued)
		time.Sleep(time.Millisecond)
		requireResult(t, queued, nil)

		queued = startWait(l, t.Context(), 1)
		l.SetRate(1, 0)
		requireResult(t, queued, nil)
		requireResult(t, startWait(l, t.Context(), 1), nil)
		if _, ok := l.mounts[1]; ok {
			t.Fatal("idle mount without a quota stayed in memory")
		}
	})
}
