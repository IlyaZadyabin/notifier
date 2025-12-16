package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"time"

	"example.com/notifier/notifier"
)

const (
	defaultInterval      = 5 * time.Second
	defaultLinesBufSize  = 1024
	maxScannerLineLength = 1024 * 1024
	shutdownTimeout      = 10 * time.Second
)

func main() {
	os.Exit(run())
}

func run() int {
	var (
		targetURL string
		interval  time.Duration
	)

	flag.StringVar(&targetURL, "url", "", "notification target URL (required)")
	flag.DurationVar(&interval, "interval", defaultInterval, "send interval (e.g. 5s)")
	flag.DurationVar(&interval, "i", defaultInterval, "alias for -interval")
	flag.Parse()

	if targetURL == "" {
		fmt.Fprintln(os.Stderr, "error: --url is required")
		flag.Usage()
		return 2
	}
	if interval <= 0 {
		fmt.Fprintln(os.Stderr, "error: interval must be > 0")
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	client, err := notifier.New(notifier.Config{URL: targetURL})
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: creating notifier client: %v\n", err)
		return 1
	}

	failuresDone := make(chan struct{})
	go func() {
		defer close(failuresDone)
		for f := range client.Failures() {
			if f.StatusCode != 0 {
				fmt.Fprintf(os.Stderr, "notify failure status=%d err=%v msg=%q\n", f.StatusCode, f.Err, f.Message)
				continue
			}
			fmt.Fprintf(os.Stderr, "notify failure err=%v msg=%q\n", f.Err, f.Message)
		}
	}()

	linesCh := make(chan string, defaultLinesBufSize)
	readErrCh := make(chan error, 1)
	go readLines(ctx, os.Stdin, linesCh, readErrCh)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			ticker.Stop()
			drainBufferedLines(linesCh, client)
			return shutdownAndWait(client, failuresDone)
		case err := <-readErrCh:
			if err != nil {
				fmt.Fprintf(os.Stderr, "stdin read error: %v\n", err)
			}
		case <-ticker.C:
			select {
			case line, ok := <-linesCh:
				if !ok {
					ticker.Stop()
					return shutdownAndWait(client, failuresDone)
				}
				if err := client.Notify(line); err != nil {
					if errors.Is(err, notifier.ErrQueueFull) {
						fmt.Fprintln(os.Stderr, "notify queue full; dropping message")
						continue
					}
					if errors.Is(err, notifier.ErrClosed) {
						continue
					}
					fmt.Fprintf(os.Stderr, "notify error: %v\n", err)
				}
			default:
			}
		}
	}
}

func drainBufferedLines(linesCh <-chan string, client *notifier.Client) {
	for {
		select {
		case line, ok := <-linesCh:
			if !ok {
				return
			}
			if err := client.Notify(line); err != nil {
				if errors.Is(err, notifier.ErrQueueFull) {
					fmt.Fprintln(os.Stderr, "notify queue full during shutdown; dropping message")
					continue
				}
				return
			}
		default:
			return
		}
	}
}

func readLines(ctx context.Context, r io.Reader, out chan<- string, errCh chan<- error) {
	defer close(out)

	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxScannerLineLength)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				select {
				case errCh <- err:
				default:
				}
			}
			return
		}

		line := scanner.Text()
		select {
		case out <- line:
		case <-ctx.Done():
			return
		}
	}
}

func shutdownAndWait(client *notifier.Client, failuresDone <-chan struct{}) int {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := client.Shutdown(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "shutdown error: %v\n", err)
		return 1
	}
	<-failuresDone
	return 0
}
