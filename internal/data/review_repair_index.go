package data

import (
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

	indexed := biz.IndexedReview{
		Version: &biz.IndexVersion{SequenceNumber: *result.Sequence, PrimaryTerm: *result.PrimaryTerm},
	}
	var source *indexDocument
	if json.Unmarshal(result.Source, &source) == nil && source != nil {
		document := biz.ReviewDocument(*source)
		indexed.Document = &document
	}
	return indexed, nil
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
