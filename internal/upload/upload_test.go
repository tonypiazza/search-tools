package upload

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestUpload_Success(t *testing.T) {
	var gotBody []byte
	var gotContentType string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotContentType = r.Header.Get("Content-Type")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(200)
		w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()

	payload := []byte(`{"profile":{},"integrity":{}}`)
	err := Upload(context.Background(), Config{Endpoint: srv.URL}, payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if gotContentType != "application/json" {
		t.Errorf("expected Content-Type application/json, got %s", gotContentType)
	}
	if string(gotBody) != string(payload) {
		t.Error("request body mismatch")
	}
}

func TestUpload_ServerError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		w.Write([]byte(`{"error":"internal"}`))
	}))
	defer srv.Close()

	err := Upload(context.Background(), Config{Endpoint: srv.URL}, []byte(`{}`))
	if err == nil {
		t.Fatal("expected error for 500 response")
	}
}

func TestUpload_Timeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second)
		w.WriteHeader(200)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := Upload(ctx, Config{Endpoint: srv.URL, Timeout: 50 * time.Millisecond}, []byte(`{}`))
	if err == nil {
		t.Fatal("expected timeout error")
	}
}

func TestUpload_DefaultEndpoint(t *testing.T) {
	cfg := Config{}
	if cfg.Endpoint == "" {
		// Verify the default constant exists
		if DefaultEndpoint == "" {
			t.Error("DefaultEndpoint should not be empty")
		}
	}
}
