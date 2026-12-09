package data

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"review-job/internal/biz"
)

type indexRoundTripper func(*http.Request) (*http.Response, error)

func (fn indexRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

type testIndexTimeout struct{}

func (testIndexTimeout) Error() string   { return "test write timeout" }
func (testIndexTimeout) Timeout() bool   { return true }
func (testIndexTimeout) Temporary() bool { return true }

func TestReviewIndexRetriesTransientWrites(t *testing.T) {
	for _, test := range []struct {
		name     string
		statuses []int
		wantErr  string
	}{
		{name: "service recovers", statuses: []int{503, 503, 201}},
		{name: "rate limiting clears", statuses: []int{429, 201}},
		{name: "transport timeout clears", statuses: []int{0, 201}},
		{name: "transient errors exhaust attempts", statuses: []int{503, 503, 503}, wantErr: "after 3 attempts"},
		{name: "mapping error is permanent", statuses: []int{400}, wantErr: "mapper_parsing_exception"},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			client := &http.Client{Transport: indexRoundTripper(func(request *http.Request) (*http.Response, error) {
				calls++
				if calls > len(test.statuses) {
					t.Fatalf("unexpected request number %d", calls)
				}
				if request.Method != http.MethodPut || request.URL.Path != "/reviews-v1/_doc/7" ||
					request.Header.Get("Content-Type") != "application/json" {
					t.Errorf("unexpected index request: %s %s %q", request.Method, request.URL.Path, request.Header.Get("Content-Type"))
				}
				defer request.Body.Close()
				var document indexDocument
				if err := json.NewDecoder(request.Body).Decode(&document); err != nil ||
					document.ReviewID != 9007199254740993 || document.StoreID != 81 {
					t.Errorf("retry body must contain the original document: %+v (error %v)", document, err)
				}
				status := test.statuses[calls-1]
				if status == 0 {
					return nil, testIndexTimeout{}
				}
				body := "{}"
				if status == http.StatusBadRequest {
					body = `{"error":{"type":"mapper_parsing_exception"}}`
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}
			index := &reviewIndex{endpoint: "http://example.invalid/reviews-v1/_doc/", client: client}
			err := index.Upsert(t.Context(), biz.ReviewDocument{ID: "7", ReviewID: 9007199254740993, StoreID: 81})
			if test.wantErr == "" && err != nil || test.wantErr != "" && (err == nil || !strings.Contains(err.Error(), test.wantErr)) {
				t.Errorf("write error=%v, want %q", err, test.wantErr)
			}
			if calls != len(test.statuses) {
				t.Errorf("write attempts=%d, want %d", calls, len(test.statuses))
			}
		})
	}
}

func TestReviewIndexRetriesDeleteAndAcceptsMissingDocument(t *testing.T) {
	calls := 0
	index := &reviewIndex{
		endpoint: "http://example.invalid/reviews-v1/_doc/",
		client: &http.Client{Transport: indexRoundTripper(func(request *http.Request) (*http.Response, error) {
			calls++
			if request.Method != http.MethodDelete || request.URL.Path != "/reviews-v1/_doc/7" {
				t.Errorf("unexpected deletion request: %s %s", request.Method, request.URL.Path)
			}
			if calls == 1 {
				return &http.Response{StatusCode: 503, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			}
			return &http.Response{StatusCode: 404, Body: io.NopCloser(strings.NewReader(`{"result":"not_found"}`))}, nil
		})},
	}
	if err := index.Delete(context.Background(), "7"); err != nil || calls != 2 {
		t.Fatalf("delete attempts=%d, error=%v; want 2 attempts and success", calls, err)
	}
}

func TestReviewIndexStopsRetryingWhenContextIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	index := &reviewIndex{
		endpoint: "http://example.invalid/reviews-v1/_doc/",
		client: &http.Client{Transport: indexRoundTripper(func(request *http.Request) (*http.Response, error) {
			calls++
			cancel()
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("{}"))}, nil
		})},
	}
	if err := index.Delete(ctx, "7"); !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("delete attempts=%d, error=%v; want 1 attempt and context cancellation", calls, err)
	}
}
