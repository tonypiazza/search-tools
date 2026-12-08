package discover

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestNewClient_RequiresHost(t *testing.T) {
	_, err := NewClient(ClientConfig{})
	if err == nil {
		t.Fatal("expected error for empty host")
	}
}

func TestNewClient_CertAuthRequiresBothFiles(t *testing.T) {
	_, err := NewClient(ClientConfig{
		Host: "http://localhost:9200",
		Auth: AuthCert,
	})
	if err == nil {
		t.Fatal("expected error when cert/key files missing")
	}
}

func TestNewClient_Defaults(t *testing.T) {
	c, err := NewClient(ClientConfig{Host: "http://localhost:9200"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c.maxRetries != 0 {
		t.Errorf("expected maxRetries=0 (no default), got %d", c.maxRetries)
	}
	if c.retryDelay != time.Second {
		t.Errorf("expected retryDelay=1s, got %v", c.retryDelay)
	}
}

func TestClient_GetJSON(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/test" {
			http.NotFound(w, r)
			return
		}
		json.NewEncoder(w).Encode(map[string]string{"hello": "world"})
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{Host: srv.URL, MaxRetries: 0})

	var result map[string]string
	err := c.GetJSON(context.Background(), "/test", &result)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result["hello"] != "world" {
		t.Errorf("expected hello=world, got %v", result)
	}
}

func TestClient_BasicAuth(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{
		Host:     srv.URL,
		Auth:     AuthBasic,
		Username: "user",
		Password: "pass",
	})

	c.Get(context.Background(), "/")
	if gotAuth == "" {
		t.Fatal("expected Authorization header")
	}
	if gotAuth != "Basic dXNlcjpwYXNz" {
		t.Errorf("unexpected auth header: %s", gotAuth)
	}
}

func TestClient_APIKeyAuth(t *testing.T) {
	var gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{
		Host:   srv.URL,
		Auth:   AuthAPIKey,
		APIKey: "my-api-key",
	})

	c.Get(context.Background(), "/")
	if gotAuth != "ApiKey my-api-key" {
		t.Errorf("expected 'ApiKey my-api-key', got %q", gotAuth)
	}
}

func TestClient_Retries5xx(t *testing.T) {
	attempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts < 3 {
			w.WriteHeader(503)
			w.Write([]byte(`{"error":"unavailable"}`))
			return
		}
		w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{
		Host:       srv.URL,
		MaxRetries: 3,
		RetryDelay: 10 * time.Millisecond,
	})

	_, err := c.Get(context.Background(), "/")
	if err != nil {
		t.Fatalf("expected success after retries, got: %v", err)
	}
	if attempts != 3 {
		t.Errorf("expected 3 attempts, got %d", attempts)
	}
}

func TestClient_4xxNoRetry(t *testing.T) {
	attempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		w.WriteHeader(404)
		w.Write([]byte(`{"error":"not found"}`))
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{
		Host:       srv.URL,
		MaxRetries: 3,
		RetryDelay: 10 * time.Millisecond,
	})

	_, err := c.Get(context.Background(), "/missing")
	if err == nil {
		t.Fatal("expected error for 404")
	}
	if attempts != 1 {
		t.Errorf("expected 1 attempt (no retry on 4xx), got %d", attempts)
	}
}

func TestIsNotFound(t *testing.T) {
	err := &APIError{StatusCode: 404, Body: "not found"}
	if !IsNotFound(err) {
		t.Error("expected IsNotFound to return true for 404")
	}

	err2 := &APIError{StatusCode: 500, Body: "server error"}
	if IsNotFound(err2) {
		t.Error("expected IsNotFound to return false for 500")
	}
}

func TestClient_ContextCancellation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{
		Host:    srv.URL,
		Timeout: 5 * time.Second,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := c.Get(ctx, "/slow")
	if err == nil {
		t.Fatal("expected error from cancelled context")
	}
}

func TestClient_RetryResendsBody(t *testing.T) {
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(b))
		if len(bodies) == 1 {
			w.WriteHeader(503)
			return
		}
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{Host: srv.URL, MaxRetries: 1, RetryDelay: time.Millisecond})
	if _, err := c.Post(context.Background(), "/", strings.NewReader(`{"q":1}`)); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 2 || bodies[0] != `{"q":1}` || bodies[1] != `{"q":1}` {
		t.Errorf("bodies sent = %q, want the body twice", bodies)
	}
}

func TestClient_SendReturnsStatusWithoutRetry(t *testing.T) {
	attempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if r.Header.Get("Content-Encoding") != "gzip" || r.Header.Get("Accept") != "application/json" {
			t.Errorf("headers = %v, want Content-Encoding override and Accept default", r.Header)
		}
		w.WriteHeader(503)
		w.Write([]byte(`busy`))
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{Host: srv.URL, MaxRetries: 3, RetryDelay: time.Millisecond})
	resp, err := c.Send(context.Background(), Request{
		Method: http.MethodPost, Path: "/_bulk", Body: []byte("x"),
		Header: http.Header{"Content-Encoding": {"gzip"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != 503 || string(resp.Body) != "busy" || attempts != 1 {
		t.Errorf("status=%d body=%q attempts=%d, want 503 busy 1", resp.Status, resp.Body, attempts)
	}
}

func TestClient_Delete(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/idx/_doc/a1" {
			t.Errorf("got %s %s", r.Method, r.URL.Path)
		}
		w.Write([]byte(`{"result":"deleted"}`))
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{Host: srv.URL})
	body, err := c.Delete(context.Background(), "/idx/_doc/a1")
	if err != nil || string(body) != `{"result":"deleted"}` {
		t.Errorf("body=%q err=%v", body, err)
	}
}

func TestClient_SendClose(t *testing.T) {
	var closed []bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		closed = append(closed, r.Close)
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	c, _ := NewClient(ClientConfig{Host: srv.URL})
	for _, close := range []bool{false, true} {
		if _, err := c.Send(context.Background(), Request{Method: http.MethodGet, Path: "/", Close: close}); err != nil {
			t.Fatal(err)
		}
	}
	if len(closed) != 2 || closed[0] || !closed[1] {
		t.Errorf("server saw Connection: close = %v, want [false true]", closed)
	}
}
