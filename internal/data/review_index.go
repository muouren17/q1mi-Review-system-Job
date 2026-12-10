package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"time"

	"review-job/internal/biz"
	"review-job/internal/conf"
)

const (
	esWriteAttempts   = 3
	esWriteRetryDelay = 200 * time.Millisecond
)

type reviewIndex struct {
	endpoint         string
	multiGetEndpoint string
	client           *http.Client
}

type indexDocument struct {
	ID           string  `json:"id"`
	ReviewID     int64   `json:"review_id"`
	StoreID      int64   `json:"store_id"`
	UserID       int64   `json:"user_id"`
	OrderID      int64   `json:"order_id"`
	Content      *string `json:"content"`
	Score        *int    `json:"score"`
	ServiceScore int     `json:"service_score"`
	ExpressScore int     `json:"express_score"`
	PicInfo      *string `json:"pic_info"`
	VideoInfo    *string `json:"video_info"`
	Status       int     `json:"status"`
}

func NewReviewIndex(config *conf.Elasticsearch) (biz.ReviewIndex, error) {
	index, err := newReviewIndex(config)
	if err != nil {
		return nil, err
	}
	return index, nil
}

func newReviewIndex(config *conf.Elasticsearch) (*reviewIndex, error) {
	base, err := url.Parse(config.GetUrl())
	if err != nil || base.Host == "" ||
		(base.Scheme != "http" && base.Scheme != "https") ||
		base.RawQuery != "" || base.Fragment != "" {
		return nil, fmt.Errorf("elasticsearch.url must be an HTTP or HTTPS base URL")
	}
	index := strings.TrimSpace(config.GetIndex())
	if index == "" {
		return nil, fmt.Errorf("elasticsearch.index is required")
	}

	indexURL := strings.TrimRight(base.String(), "/") + "/" + url.PathEscape(index)
	return &reviewIndex{
		endpoint:         indexURL + "/_doc/",
		multiGetEndpoint: indexURL + "/_mget",
		client:           &http.Client{Timeout: 5 * time.Second},
	}, nil
}

func (r *reviewIndex) Upsert(ctx context.Context, review biz.ReviewDocument) error {
	return r.put(ctx, review, nil)
}

func (r *reviewIndex) put(ctx context.Context, review biz.ReviewDocument, query url.Values) error {
	document := indexDocument(review)
	payload, err := json.Marshal(document)
	if err != nil {
		return err
	}
	return r.send(ctx, http.MethodPut, review.ID, payload, query)
}

func (r *reviewIndex) Delete(ctx context.Context, id string) error {
	return r.send(ctx, http.MethodDelete, id, nil, nil)
}

func (r *reviewIndex) documentURL(id string) string {
	return r.endpoint + url.PathEscape(id)
}

func (r *reviewIndex) send(ctx context.Context, method, id string, payload []byte, query url.Values) error {
	target := r.documentURL(id)
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	delay := esWriteRetryDelay
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err, retryable := r.sendOnce(ctx, method, target, payload)
		if err == nil || !retryable {
			return err
		}
		if attempt == esWriteAttempts {
			return fmt.Errorf("Elasticsearch write failed after %d attempts: %w", attempt, err)
		}

		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
			delay *= 2
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func (r *reviewIndex) sendOnce(ctx context.Context, method, target string, payload []byte) (error, bool) {
	request, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(payload))
	if err != nil {
		return err, false
	}
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}

	response, err := r.client.Do(request)
	if err != nil {
		var networkErr net.Error
		retryable := (errors.As(err, &networkErr) && networkErr.Timeout()) ||
			errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
			errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
		return err, retryable
	}
	defer response.Body.Close()

	if response.StatusCode >= 200 && response.StatusCode < 300 {
		_, _ = io.Copy(io.Discard, response.Body)
		return nil, false
	}

	var result struct {
		Result string `json:"result"`
		Error  struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	_ = json.NewDecoder(io.LimitReader(response.Body, 64<<10)).Decode(&result)

	if method == http.MethodDelete &&
		response.StatusCode == http.StatusNotFound &&
		result.Result == "not_found" {
		return nil, false
	}
	retryable := response.StatusCode == http.StatusTooManyRequests ||
		response.StatusCode == http.StatusBadGateway ||
		response.StatusCode == http.StatusServiceUnavailable ||
		response.StatusCode == http.StatusGatewayTimeout
	if result.Error.Type != "" {
		return fmt.Errorf("Elasticsearch %s returned HTTP %d (%s)",
			method, response.StatusCode, result.Error.Type), retryable
	}
	return fmt.Errorf("Elasticsearch %s returned HTTP %d", method, response.StatusCode), retryable
}
