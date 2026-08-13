package mock

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/aiven/cluster-assess/internal/discover"
)

func TestDiscoverClientParsesClusterInfo(t *testing.T) {
	c := DefaultCluster()
	srv := httptest.NewServer(NewRouter(c))
	defer srv.Close()

	client, err := discover.NewClient(discover.ClientConfig{Host: srv.URL, MaxRetries: 0})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	info, err := discover.CollectClusterInfo(context.Background(), client)
	if err != nil {
		t.Fatalf("CollectClusterInfo: %v", err)
	}
	if info.Name != c.ClusterName {
		t.Errorf("name: got %q want %q", info.Name, c.ClusterName)
	}
	if info.Version != c.Version {
		t.Errorf("version: got %q want %q", info.Version, c.Version)
	}
}
