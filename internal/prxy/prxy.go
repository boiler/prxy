// Package prxy provides the core implementation of the reverse proxy server.
//
// It encapsulates the logic for creating an HTTP server that uses a
// reverse proxy to forward requests to a designated target URL. The key
// feature is its ability to route all outgoing traffic through a specified
// external HTTP proxy. The package handles the setup of the server, transport,
// and request rewriting, as well as managing the server's lifecycle.
//
// Upstream rate-limit and transient server responses (HTTP 429 and 5xx) are
// retried transparently before any response is written to the client.

package prxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Madh93/prxy/internal/config"
	"github.com/Madh93/prxy/internal/logging"
)

const (
	retryMinDelay      = 250 * time.Millisecond
	retryMaxDelay      = 2 * time.Second
	retryJitterMax     = 150 * time.Millisecond
	retryErrorLogLimit = 240
	maxRetryBodyBytes  = 64 * 1024
)

var (
	retryBudget    = 4 * time.Minute
	errRetryStatus = errors.New("retryable upstream response")
)

type retryContextKey struct{}

type retryState struct {
	retried    bool
	statusCode int
	status     string
	header     http.Header
	body       []byte
	delay      time.Duration
}

// Prxy holds all the dependencies for the HTTP server.
type Prxy struct {
	logger *logging.Logger
	server *http.Server
}

// New creates and configures a new Prxy instance.
func New(cfg *config.Config, logger *logging.Logger) (*Prxy, error) {
	// 0. Ensure to parse URLs
	parsedTargetURL, err := url.Parse(cfg.Target)
	if err != nil {
		return nil, fmt.Errorf("invalid target URL %q: %w", cfg.Target, err)
	}
	parsedProxyURL, err := url.Parse(cfg.Proxy)
	if err != nil {
		return nil, fmt.Errorf("invalid proxy URL %q: %w", cfg.Proxy, err)
	}

	// 1. Creates Reverse Proxy Handler
	reverseProxyHandler := httputil.NewSingleHostReverseProxy(parsedTargetURL)

	// 1.1 Use the outbound HTTP Proxy for the transport
	transport := &http.Transport{
		Proxy: http.ProxyURL(parsedProxyURL),
	}
	reverseProxyHandler.Transport = transport

	// 1.2 Ensure the Host header is rewritten to the target's host.
	originalDirector := reverseProxyHandler.Director
	reverseProxyHandler.Director = func(req *http.Request) {
		originalDirector(req)
		req.Host = parsedTargetURL.Host
	}

	// 1.3 Intercept retryable upstream responses before they are relayed.
	reverseProxyHandler.ModifyResponse = func(resp *http.Response) error {
		if !isRetryableStatus(resp.StatusCode) {
			return nil
		}
		state, ok := resp.Request.Context().Value(retryContextKey{}).(*retryState)
		if !ok || state == nil {
			return nil
		}

		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxRetryBodyBytes))
		if closeErr := resp.Body.Close(); closeErr != nil {
			logger.Debug("Failed to close retryable response body", "error", closeErr)
		}
		if readErr != nil {
			logger.Debug("Failed to read retryable response body", "error", readErr)
		}

		state.retried = true
		state.statusCode = resp.StatusCode
		state.status = resp.Status
		state.header = resp.Header.Clone()
		state.body = body
		state.delay = retryDelay(resp.Header, body)
		return errRetryStatus
	}

	// 1.4 Custom error handler for better logging and response.
	reverseProxyHandler.ErrorHandler = func(rw http.ResponseWriter, req *http.Request, err error) {
		state, _ := req.Context().Value(retryContextKey{}).(*retryState)
		if errors.Is(err, errRetryStatus) && state != nil && state.retried {
			return
		}
		logger.Error("Reverse proxy error", "url", req.URL.String(), "error", err)
		http.Error(rw, "Proxy Error: "+err.Error(), http.StatusBadGateway)
	}

	// 2. Retry handler replays the request body when the upstream reports a
	// retryable status, keeping the client connection unaware of the retries.
	retryHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, err := readRequestBody(r)
		if err != nil {
			logger.Error("Failed to read request body", "url", r.URL.String(), "error", err)
			http.Error(w, "Proxy Error: "+err.Error(), http.StatusBadGateway)
			return
		}

		started := time.Now()
		for attempt := 1; ; attempt++ {
			state := &retryState{}
			ctx := context.WithValue(r.Context(), retryContextKey{}, state)
			attemptReq := r.Clone(ctx)
			attemptReq.Body = http.NoBody
			attemptReq.ContentLength = 0
			if len(bodyBytes) > 0 {
				attemptReq.Body = io.NopCloser(bytes.NewReader(bodyBytes))
				attemptReq.ContentLength = int64(len(bodyBytes))
				attemptReq.GetBody = func() (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(bodyBytes)), nil
				}
			}

			reverseProxyHandler.ServeHTTP(w, attemptReq)
			if !state.retried {
				return
			}
			if r.Context().Err() != nil {
				return
			}

			elapsed := time.Since(started)
			if elapsed >= retryBudget {
				logger.Warn(
					"Retry budget exhausted",
					"url", r.URL.String(),
					"attempts", attempt,
					"status", state.statusCode,
					"elapsed", elapsed.String(),
					"error", errorSnippet(state.body),
				)
				writeBufferedResponse(w, state)
				return
			}

			logger.Warn(
				"Retrying upstream response",
				"url", r.URL.String(),
				"attempt", attempt+1,
				"status", state.statusCode,
				"delay", state.delay.String(),
				"error", errorSnippet(state.body),
			)
			timer := time.NewTimer(state.delay)
			select {
			case <-r.Context().Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	})

	// 3. Creates HTTP httpServer
	httpServer := &http.Server{
		Addr:    net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Handler: retryHandler,
	}

	// Create main Prxy struct.
	prxy := &Prxy{
		logger: logger,
		server: httpServer,
	}

	return prxy, nil
}

func readRequestBody(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	defer func() { _ = r.Body.Close() }()
	return io.ReadAll(r.Body)
}

func isRetryableStatus(status int) bool {
	return status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

func retryDelay(headers http.Header, body []byte) time.Duration {
	seconds := 0.5
	if value := strings.TrimSpace(headers.Get("Retry-After")); value != "" {
		if parsed, err := strconv.ParseFloat(value, 64); err == nil {
			seconds = parsed
		}
	} else if parsed, ok := retryAfterFromBody(body); ok {
		seconds = parsed
	}
	if seconds < retryMinDelay.Seconds() {
		seconds = retryMinDelay.Seconds()
	}
	if seconds > retryMaxDelay.Seconds() {
		seconds = retryMaxDelay.Seconds()
	}
	delay := time.Duration(seconds * float64(time.Second))
	return delay + time.Duration(rand.Float64()*float64(retryJitterMax))
}

func retryAfterFromBody(body []byte) (float64, bool) {
	var payload struct {
		Error struct {
			Metadata struct {
				RetryAfterSeconds *float64 `json:"retry_after_seconds"`
			} `json:"metadata"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return 0, false
	}
	if payload.Error.Metadata.RetryAfterSeconds == nil {
		return 0, false
	}
	return *payload.Error.Metadata.RetryAfterSeconds, true
}

func errorSnippet(body []byte) string {
	text := strings.TrimSpace(string(body))
	if text == "" {
		return ""
	}
	var payload struct {
		Error struct {
			Message  string `json:"message"`
			Metadata struct {
				Raw string `json:"raw"`
			} `json:"metadata"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err == nil {
		if payload.Error.Metadata.Raw != "" {
			text = payload.Error.Metadata.Raw
		} else if payload.Error.Message != "" {
			text = payload.Error.Message
		}
	}
	text = strings.Join(strings.Fields(text), " ")
	if len(text) > retryErrorLogLimit {
		return text[:retryErrorLogLimit] + "..."
	}
	return text
}

func writeBufferedResponse(w http.ResponseWriter, state *retryState) {
	for key, values := range state.header {
		if isHopByHopHeader(key) || strings.EqualFold(key, "Content-Length") {
			continue
		}
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(state.statusCode)
	_, _ = w.Write(state.body)
}

func isHopByHopHeader(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
		"te", "trailer", "transfer-encoding", "upgrade":
		return true
	default:
		return false
	}
}

// Run starts the HTTP server and blocks until it exits.
func (s Prxy) Run() error {
	// This method always returns a non-nil error. When Shutdown() is called,
	// it returns http.ErrServerClosed.
	return s.server.ListenAndServe()
}

// Shutdown gracefully shuts down the server.
func (s Prxy) Shutdown(ctx context.Context) error {
	s.logger.Debug("Shutting down HTTP server...")
	return s.server.Shutdown(ctx)
}

// Addr returns the network address the server is listening on.
// Returns an empty string if the server is not running.
func (s Prxy) Addr() string {
	return s.server.Addr
}
