package discover

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
