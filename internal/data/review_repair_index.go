package data

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"review-job/internal/biz"
	"review-job/internal/conf"
)

func NewReviewRepairIndex(config *conf.Elasticsearch) (biz.RepairIndex, error) {
	index, err := newReviewIndex(config)
	if err != nil {
		return nil, err
	}
	return index, nil
}

func NewReviewAuditIndex(config *conf.Elasticsearch) (biz.ReviewAuditIndex, error) {
	index, err := newReviewIndex(config)
	if err != nil {
		return nil, err
	}
	return index, nil
}

func (r *reviewIndex) ReadDocument(ctx context.Context, id string) (biz.IndexedReview, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, r.documentURL(id), nil)
	if err != nil {
		return biz.IndexedReview{}, err
	}
	response, err := r.client.Do(request)
	if err != nil {
		return biz.IndexedReview{}, err
	}
	defer response.Body.Close()

	var result struct {
		Found       *bool           `json:"found"`
		Source      json.RawMessage `json:"_source"`
		Sequence    *int64          `json:"_seq_no"`
		PrimaryTerm *int64          `json:"_primary_term"`
	}
	decodeErr := json.NewDecoder(response.Body).Decode(&result)
	if response.StatusCode == http.StatusNotFound && decodeErr == nil && result.Found != nil && !*result.Found {
		return biz.IndexedReview{}, nil
	}
	if response.StatusCode != http.StatusOK {
		return biz.IndexedReview{}, fmt.Errorf("Elasticsearch GET returned HTTP %d", response.StatusCode)
	}
	if decodeErr != nil {
		return biz.IndexedReview{}, fmt.Errorf("decode Elasticsearch GET response: %w", decodeErr)
	}
	if result.Found == nil || !*result.Found ||
		result.Sequence == nil || *result.Sequence < 0 ||
		result.PrimaryTerm == nil || *result.PrimaryTerm <= 0 {
		return biz.IndexedReview{}, fmt.Errorf("Elasticsearch GET is missing the document version")
	}

	return biz.IndexedReview{
		Document: decodeIndexDocument(result.Source),
		Version:  &biz.IndexVersion{SequenceNumber: *result.Sequence, PrimaryTerm: *result.PrimaryTerm},
	}, nil
}

func (r *reviewIndex) ReadDocuments(ctx context.Context, ids []string) (map[string]*biz.ReviewDocument, error) {
	documents := make(map[string]*biz.ReviewDocument, len(ids))
	if len(ids) == 0 {
		return documents, nil
	}
	body, err := json.Marshal(struct {
		IDs []string `json:"ids"`
	}{IDs: ids})
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, r.multiGetEndpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := r.client.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Elasticsearch _mget returned HTTP %d", response.StatusCode)
	}
	var result struct {
		Docs []struct {
			ID     string          `json:"_id"`
			Found  *bool           `json:"found"`
			Source json.RawMessage `json:"_source"`
			Error  *struct {
				Type string `json:"type"`
			} `json:"error"`
		} `json:"docs"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode Elasticsearch _mget response: %w", err)
	}
	if len(result.Docs) != len(ids) {
		return nil, fmt.Errorf("Elasticsearch _mget returned %d items for %d IDs", len(result.Docs), len(ids))
	}
	for i, item := range result.Docs {
		if item.ID != ids[i] {
			return nil, fmt.Errorf("Elasticsearch _mget item %d returned ID %q, want %q", i, item.ID, ids[i])
		}
		if item.Error != nil {
			return nil, fmt.Errorf("Elasticsearch _mget failed for ID %q (%s)", item.ID, item.Error.Type)
		}
		if item.Found == nil {
			return nil, fmt.Errorf("Elasticsearch _mget item %q is missing found status", item.ID)
		}
		if *item.Found {
			documents[item.ID] = decodeIndexDocument(item.Source)
		}
	}
	return documents, nil
}

func decodeIndexDocument(raw json.RawMessage) *biz.ReviewDocument {
	var source *indexDocument
	if json.Unmarshal(raw, &source) != nil || source == nil {
		return nil
	}
	document := biz.ReviewDocument(*source)
	return &document
}

func (r *reviewIndex) PutDocument(ctx context.Context, review biz.ReviewDocument, version *biz.IndexVersion) error {
	if version == nil {
		return r.put(ctx, review, url.Values{"op_type": {"create"}})
	}
	return r.put(ctx, review, versionQuery(*version))
}

func (r *reviewIndex) DeleteDocument(ctx context.Context, id string, version biz.IndexVersion) error {
	return r.send(ctx, http.MethodDelete, id, nil, versionQuery(version))
}

func versionQuery(version biz.IndexVersion) url.Values {
	return url.Values{
		"if_seq_no":       {strconv.FormatInt(version.SequenceNumber, 10)},
		"if_primary_term": {strconv.FormatInt(version.PrimaryTerm, 10)},
	}
}
