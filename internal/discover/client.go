// Package discover implements Elasticsearch cluster discovery and data collection.
package discover

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// AuthMethod specifies how to authenticate to the Elasticsearch cluster.
type AuthMethod string

const (
	AuthNone   AuthMethod = "none"
	AuthBasic  AuthMethod = "basic"
	AuthAPIKey AuthMethod = "apikey"
	AuthCert   AuthMethod = "cert"
)

// ClientConfig holds configuration for creating an ES client.
type ClientConfig struct {
	Host string
	Auth AuthMethod

	// Basic auth
	Username string
	Password string

	// API key auth
	APIKey string

	// Certificate auth (mTLS)
	CertFile string
	KeyFile  string

	// TLS
	CAFile             string
	InsecureSkipVerify bool

	// Behavior
	Timeout    time.Duration
	MaxRetries int
	RetryDelay time.Duration

	// VCR (record/replay)
	RecordFile string // If set, append all responses to this JSONL file
	ReplayFile string // If set, read responses from this JSONL file instead of making HTTP calls
}

// Client is an HTTP client for communicating with an Elasticsearch cluster.
type Client struct {
	httpClient     *http.Client
	baseURL        string
	auth           AuthMethod
	username       string
	password       string
	apiKey         string
	maxRetries     int
	retryDelay     time.Duration
	recordFile     *os.File              // JSONL file for recording
	replayByPath   map[string][][]byte   // method+path → ordered list of response bodies
	replayIndex    map[string]*int       // method+path → current index into the list
	ReplayDuration time.Duration         // Duration from recording header (public for CLI access)
}

// NewClient creates a new Elasticsearch client from the given configuration.
func NewClient(cfg ClientConfig) (*Client, error) {
	if cfg.Host == "" {
		return nil, fmt.Errorf("host is required")
	}

	// Validate auth configuration
	switch cfg.Auth {
	case AuthBasic:
		if cfg.Username == "" || cfg.Password == "" {
			return nil, fmt.Errorf("basic auth requires --user and --pass")
		}
	case AuthAPIKey:
		if cfg.APIKey == "" {
			return nil, fmt.Errorf("apikey auth requires --apikey")
		}
	case AuthCert:
		// cert validation happens below
	case AuthNone, "":
		cfg.Auth = AuthNone
	default:
		return nil, fmt.Errorf("unknown auth method %q: use basic, apikey, cert, or none", string(cfg.Auth))
	}

	if cfg.Timeout == 0 {
		cfg.Timeout = 30 * time.Second
	}
	// MaxRetries: 0 means no retries (1 attempt). Caller must set explicitly for retries.
	// Default of 3 is applied in the CLI layer, not here.
	if cfg.RetryDelay == 0 {
		cfg.RetryDelay = 1 * time.Second
	}

	tlsConfig := &tls.Config{
		InsecureSkipVerify: cfg.InsecureSkipVerify,
	}

	// Load custom CA if specified
	if cfg.CAFile != "" {
		caCert, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("reading CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caCert) {
			return nil, fmt.Errorf("failed to parse CA certificate")
		}
		tlsConfig.RootCAs = pool
	}

	// Load client certificate for mTLS
	if cfg.Auth == AuthCert {
		if cfg.CertFile == "" || cfg.KeyFile == "" {
			return nil, fmt.Errorf("cert auth requires both cert and key files")
		}
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("loading client certificate: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}

	transport := &http.Transport{
		TLSClientConfig:     tlsConfig,
		MaxIdleConns:        10,
		MaxIdleConnsPerHost: 10,
		IdleConnTimeout:     90 * time.Second,
	}

	// Open record file if specified and write header
	var recordFile *os.File
	if cfg.RecordFile != "" {
		f, err := os.Create(cfg.RecordFile)
		if err != nil {
			return nil, fmt.Errorf("creating record file: %w", err)
		}
		recordFile = f
	}

	// Load replay file if specified (supports .jsonl and .jsonl.gz)
	var replayByPath map[string][][]byte
	var replayIndex map[string]*int
	var replayDuration time.Duration
	if cfg.ReplayFile != "" {
		f, err := os.Open(cfg.ReplayFile)
		if err != nil {
			return nil, fmt.Errorf("opening replay file: %w", err)
		}
		defer f.Close()

		var reader io.Reader = f
		if strings.HasSuffix(cfg.ReplayFile, ".gz") {
			gz, err := gzip.NewReader(f)
			if err != nil {
				return nil, fmt.Errorf("decompressing replay file: %w", err)
			}
			defer gz.Close()
			reader = gz
		}

		data, err := io.ReadAll(reader)
		if err != nil {
			return nil, fmt.Errorf("reading replay file: %w", err)
		}

		replayByPath = make(map[string][][]byte)
		replayIndex = make(map[string]*int)
		for _, line := range strings.Split(string(data), "\n") {
			if line == "" {
				continue
			}
			// Check if this is a header line
			if strings.Contains(line, `"type":"header"`) {
				var header jsonlHeader
				if err := json.Unmarshal([]byte(line), &header); err == nil {
					if d, err := time.ParseDuration(header.Duration); err == nil {
						replayDuration = d
					}
				}
				continue
			}
			var entry jsonlEntry
			if err := json.Unmarshal([]byte(line), &entry); err != nil {
				continue
			}
			// Use path if available, otherwise use path_key
			path := entry.Path
			if path == "" {
				path = entry.PathKey
			}
			key := entry.Method + " " + path
			replayByPath[key] = append(replayByPath[key], entry.Body)
		}
		for key := range replayByPath {
			idx := 0
			replayIndex[key] = &idx
		}
	}

	return &Client{
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   cfg.Timeout,
		},
		baseURL:        cfg.Host,
		auth:           cfg.Auth,
		username:       cfg.Username,
		password:       cfg.Password,
		apiKey:         cfg.APIKey,
		maxRetries:     cfg.MaxRetries,
		retryDelay:     cfg.RetryDelay,
		recordFile:     recordFile,
		replayByPath:   replayByPath,
		replayIndex:    replayIndex,
		ReplayDuration: replayDuration,
	}, nil
}

// Get performs a GET request to the given path and returns the response body.
func (c *Client) Get(ctx context.Context, path string) ([]byte, error) {
	return c.do(ctx, http.MethodGet, path, nil)
}

// Post performs a POST request to the given path with a JSON body.
func (c *Client) Post(ctx context.Context, path string, body io.Reader) ([]byte, error) {
	return c.do(ctx, http.MethodPost, path, body)
}

// Put performs a PUT request to the given path with a body.
func (c *Client) Put(ctx context.Context, path string, body io.Reader) ([]byte, error) {
	return c.do(ctx, http.MethodPut, path, body)
}

// Delete performs a DELETE request to the given path and returns the response body.
func (c *Client) Delete(ctx context.Context, path string) ([]byte, error) {
	return c.do(ctx, http.MethodDelete, path, nil)
}

// Request is one HTTP request for Send. Header values override the JSON defaults.
type Request struct {
	Method string
	Path   string // Path with query string
	Body   []byte
	Header http.Header
	Close  bool // Send Connection: close and don't reuse the connection
}

// Response is the status and body of a request sent with Send.
type Response struct {
	Status int
	Body   []byte
}

// Send performs exactly one attempt, without retries, and returns any HTTP status as a Response
// rather than an error. Callers that log each request sent (such as a ground-truth log) need
// both: a retry would put an extra request on the wire that the caller never saw.
func (c *Client) Send(ctx context.Context, r Request) (*Response, error) {
	if c.replayByPath != nil {
		return nil, fmt.Errorf("Send is not supported in replay mode")
	}
	var body io.Reader
	if r.Body != nil {
		body = bytes.NewReader(r.Body)
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, c.baseURL+r.Path, body)
	if err != nil {
		return nil, fmt.Errorf("creating request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	for k, v := range r.Header {
		req.Header[k] = v
	}
	req.Close = r.Close
	c.applyAuth(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("executing request: %w", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}
	return &Response{Status: resp.StatusCode, Body: respBody}, nil
}

// GetJSON performs a GET request and unmarshals the response into dest.
func (c *Client) GetJSON(ctx context.Context, path string, dest interface{}) error {
	data, err := c.Get(ctx, path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dest)
}

// PostJSON performs a POST request and unmarshals the response into dest.
func (c *Client) PostJSON(ctx context.Context, path string, body io.Reader, dest interface{}) error {
	data, err := c.Post(ctx, path, body)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dest)
}

func (c *Client) do(ctx context.Context, method, path string, body io.Reader) ([]byte, error) {
	// Replay mode: read from path-indexed map
	if c.replayByPath != nil {
		return c.replayResponse(method, path)
	}

	url := c.baseURL + path

	// Buffer the body so a retry sends it again rather than an exhausted reader.
	var payload []byte
	if body != nil {
		var err error
		if payload, err = io.ReadAll(body); err != nil {
			return nil, fmt.Errorf("reading request body: %w", err)
		}
	}

	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(c.retryDelay * time.Duration(attempt)):
			}
		}

		var reqBody io.Reader
		if body != nil {
			reqBody = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, method, url, reqBody)
		if err != nil {
			return nil, fmt.Errorf("creating request: %w", err)
		}

		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		c.applyAuth(req)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("executing request: %w", err)
			continue
		}

		respBody, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			lastErr = fmt.Errorf("reading response body: %w", err)
			continue
		}

		if resp.StatusCode >= 500 {
			lastErr = &APIError{StatusCode: resp.StatusCode, Body: string(respBody)}
			continue
		}

		if resp.StatusCode >= 400 {
			return nil, &APIError{StatusCode: resp.StatusCode, Body: string(respBody)}
		}

		// Record mode: append to JSONL file
		if c.recordFile != nil {
			c.recordResponse(method, path, respBody)
		}

		return respBody, nil
	}

	return nil, fmt.Errorf("request failed after %d attempts: %w", c.maxRetries+1, lastErr)
}

// jsonlHeader is the first line of a recording file with metadata.
type jsonlHeader struct {
	Type      string            `json:"type"`      // "header"
	StartedAt string           `json:"started_at"`
	Duration  string            `json:"duration"`
	Host      string            `json:"host"`
	Params    map[string]interface{} `json:"params,omitempty"`
}

// jsonlEntry represents a single recorded API response.
type jsonlEntry struct {
	Method  string          `json:"method"`
	Path    string          `json:"path"`
	PathKey string          `json:"path_key"` // Legacy: sanitized path from old format
	Body    json.RawMessage `json:"body"`
}

func (c *Client) recordResponse(method, path string, body []byte) {
	entry := jsonlEntry{
		Method: method,
		Path:   path,
		Body:   body,
	}
	line, err := json.Marshal(entry)
	if err != nil {
		return
	}
	c.recordFile.Write(append(line, '\n'))
}

func (c *Client) replayResponse(method, path string) ([]byte, error) {
	// Try exact path first
	key := method + " " + path
	if responses, ok := c.replayByPath[key]; ok && len(responses) > 0 {
		return c.consumeReplay(key, responses)
	}

	// Try sanitized path (for legacy recordings that used path_key)
	sanitized := sanitizePath(path)
	key = method + " " + sanitized
	if responses, ok := c.replayByPath[key]; ok && len(responses) > 0 {
		return c.consumeReplay(key, responses)
	}

	// Path never recorded — return empty object (graceful for optional endpoints)
	return []byte("{}"), nil
}

func (c *Client) consumeReplay(key string, responses [][]byte) ([]byte, error) {
	idx := c.replayIndex[key]
	if *idx >= len(responses) {
		// All recorded responses consumed — signal exhaustion
		return nil, &ReplayExhaustedError{Key: key}
	}
	body := responses[*idx]
	*idx++
	return body, nil
}

// ReplayExhaustedError signals that all recorded responses for a path have been consumed.
type ReplayExhaustedError struct {
	Key string
}

func (e *ReplayExhaustedError) Error() string {
	return fmt.Sprintf("replay exhausted for %s", e.Key)
}

func sanitizePath(path string) string {
	name := strings.ReplaceAll(path, "/", "_")
	name = strings.ReplaceAll(name, "?", "_")
	name = strings.ReplaceAll(name, "&", "_")
	name = strings.ReplaceAll(name, "=", "_")
	name = strings.ReplaceAll(name, "*", "_")
	name = strings.ReplaceAll(name, ".", "_")
	name = strings.TrimLeft(name, "_")
	if name == "" {
		name = "root"
	}
	return name
}

// WriteRecordHeader writes the metadata header line to the recording file.
func (c *Client) WriteRecordHeader(duration time.Duration, params map[string]interface{}) {
	if c.recordFile == nil {
		return
	}
	header := jsonlHeader{
		Type:      "header",
		StartedAt: time.Now().UTC().Format(time.RFC3339),
		Duration:  duration.String(),
		Host:      c.baseURL,
		Params:    params,
	}
	line, _ := json.Marshal(header)
	c.recordFile.Write(append(line, '\n'))
}

// Close closes the record file if open.
func (c *Client) Close() {
	if c.recordFile != nil {
		c.recordFile.Close()
	}
}

func (c *Client) applyAuth(req *http.Request) {
	switch c.auth {
	case AuthBasic:
		req.SetBasicAuth(c.username, c.password)
	case AuthAPIKey:
		req.Header.Set("Authorization", "ApiKey "+c.apiKey)
	case AuthCert:
		// mTLS is handled at the transport level
	case AuthNone:
		// No auth
	}
}

// APIError represents a non-2xx response from Elasticsearch.
type APIError struct {
	StatusCode int
	Body       string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("elasticsearch API error (status %d): %s", e.StatusCode, e.Body)
}

// IsNotFound returns true if the error is a 404 response.
func IsNotFound(err error) bool {
	if apiErr, ok := err.(*APIError); ok {
		return apiErr.StatusCode == 404
	}
	return false
}
