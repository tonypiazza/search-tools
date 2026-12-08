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

// IDs refreshes the index or data stream, then scrolls every _id without _source in _doc order,
// keeping each doc's concrete index and routing so Docs can fetch it.
func (c ClientCluster) IDs(ctx context.Context, index string) (map[string]Loc, error) {
	esc := url.PathEscape(index)
	if _, err := c.Client.Post(ctx, "/"+esc+"/_refresh", nil); err != nil {
		return nil, fmt.Errorf("refreshing %s: %w", index, err)
	}

	type page struct {
		ScrollID string `json:"_scroll_id"`
		Hits     struct {
			Hits []struct {
				Index   string `json:"_index"`
				ID      string `json:"_id"`
				Routing string `json:"_routing"`
			} `json:"hits"`
		} `json:"hits"`
	}
	const filter = "filter_path=_scroll_id,hits.hits._id,hits.hits._index,hits.hits._routing"
	var p page
	body := []byte(`{"_source":false,"sort":["_doc"]}`)
	if err := c.Client.PostJSON(ctx, fmt.Sprintf("/%s/_search?scroll=2m&size=%d&%s", esc, scrollPageSize, filter), bytes.NewReader(body), &p); err != nil {
		return nil, fmt.Errorf("scrolling %s: %w", index, err)
	}
	ids := map[string]Loc{}
	scrollID := p.ScrollID
	defer func() {
		if scrollID != "" {
			clear, _ := json.Marshal(map[string][]string{"scroll_id": {scrollID}})
			c.Client.Send(context.WithoutCancel(ctx), discover.Request{Method: http.MethodDelete, Path: "/_search/scroll", Body: clear})
		}
	}()
	for len(p.Hits.Hits) > 0 {
		for _, h := range p.Hits.Hits {
			ids[h.ID] = Loc{Index: h.Index, Routing: h.Routing}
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

// Docs fetches _source with _mget by concrete index and routing, in batches, keeping only a digest
// of each so memory stays proportional to the number of docs rather than their size. _mget on a
// data stream name fails, and without its routing a routed doc may not be found.
func (c ClientCluster) Docs(ctx context.Context, ids []string, locs map[string]Loc) (map[string]DocInfo, error) {
	type ref struct {
		Index   string `json:"_index"`
		ID      string `json:"_id"`
		Routing string `json:"routing,omitempty"`
	}
	out := make(map[string]DocInfo, len(ids))
	for start := 0; start < len(ids); start += mgetBatchSize {
		end := min(start+mgetBatchSize, len(ids))
		refs := make([]ref, 0, end-start)
		for _, id := range ids[start:end] {
			refs = append(refs, ref{Index: locs[id].Index, ID: id, Routing: locs[id].Routing})
		}
		body, _ := json.Marshal(map[string][]ref{"docs": refs})
		var resp struct {
			Docs []struct {
				ID     string          `json:"_id"`
				Found  bool            `json:"found"`
				Source json.RawMessage `json:"_source"`
			} `json:"docs"`
		}
		if err := c.Client.PostJSON(ctx, "/_mget", bytes.NewReader(body), &resp); err != nil {
			return nil, fmt.Errorf("fetching docs: %w", err)
		}
		for _, d := range resp.Docs {
			if !d.Found {
				return nil, fmt.Errorf("doc %s listed by the scroll was not found by _mget (index %s, routing %q)", d.ID, locs[d.ID].Index, locs[d.ID].Routing)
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
