package notifier

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Config struct {
	URL         string
	Concurrency int
	QueueSize   int
}

// A failed notification attempt
type Failure struct {
	Message    string // the message that failed
	Err        error  // network error
	StatusCode int    // HTTP status code if response received, else 0
}

type Client struct {
	targetURL  string
	httpClient *http.Client

	queue    chan string
	failures chan Failure

	sendMu sync.RWMutex

	closed atomic.Bool

	workersWG    sync.WaitGroup
	shutdownOnce sync.Once
	shutdownDone chan struct{}
}

const (
	defaultConcurrency    = 8
	defaultQueueSize      = 1024
	defaultRequestTimeout = 10 * time.Second
)

func New(cfg Config) (*Client, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("notifier: URL is required")
	}
	parsed, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("notifier: invalid URL: %w", err)
	}
	if parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("notifier: invalid URL: must include scheme and host")
	}

	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		concurrency = defaultConcurrency
	}
	queueSize := cfg.QueueSize
	if queueSize <= 0 {
		queueSize = defaultQueueSize
	}

	httpClient := &http.Client{}

	c := &Client{
		targetURL:    cfg.URL,
		httpClient:   httpClient,
		queue:        make(chan string, queueSize),
		failures:     make(chan Failure, queueSize),
		shutdownDone: make(chan struct{}),
	}

	c.workersWG.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go c.worker()
	}

	return c, nil
}

// It is non-blocking and will return ErrQueueFull if the internal queue is full.
func (c *Client) Notify(msg string) error {
	if c.closed.Load() {
		return ErrClosed
	}

	c.sendMu.RLock()
	defer c.sendMu.RUnlock()
	if c.closed.Load() {
		return ErrClosed
	}
	select {
	case c.queue <- msg:
		return nil
	default:
		return ErrQueueFull
	}
}

func (c *Client) Failures() <-chan Failure {
	return c.failures
}

// Shutdown stops accepting new messages, drains queued messages, and waits for
// in-flight requests to complete, or returns ctx.Err() if ctx is done first.
func (c *Client) Shutdown(ctx context.Context) error {
	c.shutdownOnce.Do(func() {
		c.closed.Store(true)
		c.sendMu.Lock()
		close(c.queue)
		c.sendMu.Unlock()

		go func() {
			c.workersWG.Wait()
			close(c.failures)
			close(c.shutdownDone)
		}()
	})

	select {
	case <-c.shutdownDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) worker() {
	defer c.workersWG.Done()
	for msg := range c.queue {
		c.post(msg)
	}
}

func (c *Client) post(msg string) {
	reqCtx, cancel := context.WithTimeout(context.Background(), defaultRequestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.targetURL, strings.NewReader(msg))
	if err != nil {
		c.reportFailure(msg, err, 0)
		return
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.reportFailure(msg, err, 0)
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		c.reportFailure(msg, fmt.Errorf("notifier: unexpected status %s", resp.Status), resp.StatusCode)
		return
	}
}

func (c *Client) reportFailure(msg string, err error, statusCode int) {
	f := Failure{
		Message:    msg,
		Err:        err,
		StatusCode: statusCode,
	}
	c.failures <- f
}
