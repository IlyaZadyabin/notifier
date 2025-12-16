package notifier

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNotifyNonBlockingEnqueue(t *testing.T) {
	blockCh := make(chan struct{})
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(blockCh) }) }
	t.Cleanup(unblock)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		<-blockCh
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	c, err := New(Config{
		URL:         srv.URL,
		Concurrency: 1,
		QueueSize:   1000,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	const n = 200
	start := time.Now()
	for range n {
		if err := c.Notify("msg"); err != nil {
			t.Fatalf("Notify: %v", err)
		}
	}
	if took := time.Since(start); took > 250*time.Millisecond {
		t.Fatalf("Notify took too long: %s", took)
	}

	unblock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	for range c.Failures() {
		t.Fatalf("unexpected failure")
	}
}

func TestConcurrencyLimit(t *testing.T) {
	const concurrency = 4

	releaseCh := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)

	var inFlight int32
	var maxInFlight int32
	enteredCh := make(chan struct{}, 1024)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()

		current := atomic.AddInt32(&inFlight, 1)
		for {
			prev := atomic.LoadInt32(&maxInFlight)
			if current <= prev {
				break
			}
			if atomic.CompareAndSwapInt32(&maxInFlight, prev, current) {
				break
			}
		}
		select {
		case enteredCh <- struct{}{}:
		default:
		}

		defer atomic.AddInt32(&inFlight, -1)
		<-releaseCh
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	c, err := New(Config{
		URL:         srv.URL,
		Concurrency: concurrency,
		QueueSize:   100,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	for i := range 50 {
		if err := c.Notify(fmt.Sprintf("m%d", i)); err != nil {
			t.Fatalf("Notify: %v", err)
		}
	}

	for range concurrency {
		select {
		case <-enteredCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for requests to start")
		}
	}

	if got := atomic.LoadInt32(&maxInFlight); got > concurrency {
		t.Fatalf("max concurrency exceeded: got %d want <= %d", got, concurrency)
	}
	if got := atomic.LoadInt32(&maxInFlight); got != concurrency {
		t.Fatalf("did not reach expected concurrency: got %d want %d", got, concurrency)
	}

	release()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	for range c.Failures() {
		t.Fatalf("unexpected failure")
	}
}

func TestQueueFull(t *testing.T) {
	blockCh := make(chan struct{})
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(blockCh) }) }
	t.Cleanup(unblock)

	startedCh := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		select {
		case startedCh <- struct{}{}:
		default:
		}
		<-blockCh
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	c, err := New(Config{
		URL:         srv.URL,
		Concurrency: 1,
		QueueSize:   1,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := c.Notify("one"); err != nil {
		t.Fatalf("Notify(one): %v", err)
	}
	select {
	case <-startedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for first request to start")
	}
	if err := c.Notify("two"); err != nil {
		t.Fatalf("Notify(two): %v", err)
	}

	start := time.Now()
	err = c.Notify("three")
	if err != ErrQueueFull {
		t.Fatalf("Notify(three) error: got %v want %v", err, ErrQueueFull)
	}
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Fatalf("Notify(three) took too long: %s", took)
	}

	unblock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	for range c.Failures() {
		t.Fatalf("unexpected failure")
	}
}

func TestFailureReportingNon2xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()

		if strings.HasPrefix(string(body), "bad") {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("nope"))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	c, err := New(Config{
		URL:         srv.URL,
		Concurrency: 2,
		QueueSize:   10,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	msgs := []string{"ok1", "bad1", "ok2", "bad2"}
	for _, m := range msgs {
		if err := c.Notify(m); err != nil {
			t.Fatalf("Notify(%q): %v", m, err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	var failures []Failure
	for f := range c.Failures() {
		failures = append(failures, f)
	}
	if len(failures) != 2 {
		t.Fatalf("failures: got %d want %d", len(failures), 2)
	}
	for _, f := range failures {
		if f.StatusCode != http.StatusInternalServerError {
			t.Fatalf("StatusCode: got %d want %d", f.StatusCode, http.StatusInternalServerError)
		}
		if f.Err == nil {
			t.Fatalf("Err: got nil")
		}
		if !strings.HasPrefix(f.Message, "bad") {
			t.Fatalf("Message: got %q want prefix %q", f.Message, "bad")
		}
	}
}

func TestShutdownDrainsAndClosesFailures(t *testing.T) {
	var received int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
		atomic.AddInt32(&received, 1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	const n = 100
	c, err := New(Config{
		URL:         srv.URL,
		Concurrency: 4,
		QueueSize:   n,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	for i := range n {
		if err := c.Notify(fmt.Sprintf("m%d", i)); err != nil {
			t.Fatalf("Notify: %v", err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	if got := atomic.LoadInt32(&received); got != n {
		t.Fatalf("received: got %d want %d", got, n)
	}
	for range c.Failures() {
		t.Fatalf("unexpected failure")
	}
}
