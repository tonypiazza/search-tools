package verify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"

	"github.com/aiven/cluster-assess/internal/discover"
)

const (
	scrollPageSize = 10000
	mgetBatchSize  = 1000
)

// ClientCluster reads a cluster through a discover.Client.
type ClientCluster struct {
	Client *discover.Client
}

// IDs refreshes the index, then scrolls every _id without _source in _doc order.
func (c ClientCluster) IDs(ctx context.Context, index string) (map[string]struct{}, error) {
	esc := url.PathEscape(index)
	if _, err := c.Client.Post(ctx, "/"+esc+"/_refresh", nil); err != nil {
		return nil, fmt.Errorf("refreshing %s: %w", index, err)
	}

	type page struct {
		ScrollID string `json:"_scroll_id"`
		Hits     struct {
			Hits []struct {
				ID string `json:"_id"`
			} `json:"hits"`
		} `json:"hits"`
	}
	const filter = "filter_path=_scroll_id,hits.hits._id"
	var p page
	body := []byte(`{"_source":false,"sort":["_doc"]}`)
	if err := c.Client.PostJSON(ctx, fmt.Sprintf("/%s/_search?scroll=2m&size=%d&%s", esc, scrollPageSize, filter), bytes.NewReader(body), &p); err != nil {
		return nil, fmt.Errorf("scrolling %s: %w", index, err)
	}
	ids := map[string]struct{}{}
	scrollID := p.ScrollID
	defer func() {
		if scrollID != "" {
			clear, _ := json.Marshal(map[string][]string{"scroll_id": {scrollID}})
			c.Client.Send(context.WithoutCancel(ctx), discover.Request{Method: http.MethodDelete, Path: "/_search/scroll", Body: clear})
		}
	}()
	for len(p.Hits.Hits) > 0 {
		for _, h := range p.Hits.Hits {
			ids[h.ID] = struct{}{}
		}
		next, _ := json.Marshal(map[string]string{"scroll": "2m", "scroll_id": scrollID})
		p = page{}
		if err := c.Client.PostJSON(ctx, "/_search/scroll?"+filter, bytes.NewReader(next), &p); err != nil {
			return nil, fmt.Errorf("scrolling %s: %w", index, err)
		}
		if p.ScrollID != "" {
			scrollID = p.ScrollID
		}
	}
	return ids, nil
}

// Docs fetches _source for ids with _mget, in batches, keeping only a digest of each so memory
// stays proportional to the number of docs rather than their size.
func (c ClientCluster) Docs(ctx context.Context, index string, ids []string) (map[string]DocInfo, error) {
	out := make(map[string]DocInfo, len(ids))
	path := "/" + url.PathEscape(index) + "/_mget"
	for start := 0; start < len(ids); start += mgetBatchSize {
		end := min(start+mgetBatchSize, len(ids))
		body, _ := json.Marshal(map[string][]string{"ids": ids[start:end]})
		var resp struct {
			Docs []struct {
				ID     string          `json:"_id"`
				Found  bool            `json:"found"`
				Source json.RawMessage `json:"_source"`
			} `json:"docs"`
		}
		if err := c.Client.PostJSON(ctx, path, bytes.NewReader(body), &resp); err != nil {
			return nil, fmt.Errorf("fetching docs from %s: %w", index, err)
		}
		for _, d := range resp.Docs {
			if !d.Found {
				continue
			}
			info, err := Digest(d.Source)
			if err != nil {
				return nil, fmt.Errorf("hashing _source of %s: %w", d.ID, err)
			}
			out[d.ID] = info
		}
	}
	return out, nil
}
