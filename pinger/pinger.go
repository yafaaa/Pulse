	package pinger

	import (
		"io"
		"net/http"
		"sync"
		"time"
	)

	// Result holds the outcome of a single ping.
	type Result struct {
		URL        string
		PingNum    int
		StatusCode int
		LatencyMs  float64
		Err        error
		Timestamp  time.Time
	}

	// Client hides its internals so callers cannot mutate the HTTP client
	// or bypass the concurrency semaphore.
	type Client struct {
		httpClient *http.Client
		sem        chan struct{}
	}

	// New enforces safe defaults at construction time.
	func New(timeout time.Duration, maxConcurrent int) *Client {
		if maxConcurrent <= 0 {
			maxConcurrent = 5
		}
		return &Client{
			httpClient: &http.Client{Timeout: timeout},
			sem:        make(chan struct{}, maxConcurrent),
		}
	}

	// PingURL sends one rate-limited HTTP GET request.
	func (c *Client) PingURL(url string) Result {
		c.sem <- struct{}{}
		defer func() { <-c.sem }()

		return c.pingOnce(url)
	}

	// CheckURL runs multiple pings for a single URL under one semaphore slot.
	func (c *Client) CheckURL(url string, count int, wg *sync.WaitGroup, results chan<- Result) {
		defer wg.Done()

		c.sem <- struct{}{}
		defer func() { <-c.sem }()

		for i := 1; i <= count; i++ {
			res := c.pingOnce(url)
			res.PingNum = i
			results <- res
		}
	}

	// pingOnce is unexported so callers cannot bypass the semaphore.
	func (c *Client) pingOnce(url string) Result {
		start := time.Now()
		resp, err := c.httpClient.Get(url)
		latencyMs := float64(time.Since(start).Microseconds()) / 1000.0

		if err != nil {
			return Result{
				URL:       url,
				LatencyMs: latencyMs,
				Err:       err,
				Timestamp: start,
			}
		}

		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)

		return Result{
			URL:        url,
			StatusCode: resp.StatusCode,
			LatencyMs:  latencyMs,
			Timestamp:  start,
		}
	}