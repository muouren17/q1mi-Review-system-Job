package data

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"review-job/internal/biz"
)

func TestReadRepairDocumentDistinguishesMissingIndexFromMissingDocument(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		wantErr    bool
	}{
		{"missing document", `{"_id":"7","found":false}`, false},
		{"missing index", `{"error":{"type":"index_not_found_exception"},"status":404}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			index := &reviewIndex{
				endpoint: "http://example.invalid/reviews-v1/_doc/",
				client: &http.Client{Transport: indexRoundTripper(func(request *http.Request) (*http.Response, error) {
					if request.Method != http.MethodGet || request.URL.Path != "/reviews-v1/_doc/7" {
						t.Fatalf("unexpected request: %s %s", request.Method, request.URL.Path)
					}
					return &http.Response{StatusCode: 404, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
				})},
			}
			document, err := index.ReadDocument(t.Context(), "7")
			if (err != nil) != tc.wantErr || document.Version != nil {
				t.Fatalf("unexpected result: %+v, err=%v", document, err)
			}
		})
	}
}

func TestReviewRepairWritesUseObservedVersion(t *testing.T) {
	for _, tc := range []struct {
		name, method, query string
		version             *biz.IndexVersion
	}{
		{"create missing", http.MethodPut, "op_type=create", nil},
		{"replace existing", http.MethodPut, "if_primary_term=2&if_seq_no=0", &biz.IndexVersion{PrimaryTerm: 2}},
		{"delete existing", http.MethodDelete, "if_primary_term=2&if_seq_no=0", &biz.IndexVersion{PrimaryTerm: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			index := &reviewIndex{
				endpoint: "http://example.invalid/reviews-v1/_doc/",
				client: &http.Client{Transport: indexRoundTripper(func(request *http.Request) (*http.Response, error) {
					calls++
					if request.Method != tc.method || request.URL.Path != "/reviews-v1/_doc/7" || request.URL.RawQuery != tc.query {
						t.Fatalf("unexpected request: %s %s", request.Method, request.URL)
					}
					return &http.Response{
						StatusCode: http.StatusConflict,
						Body:       io.NopCloser(strings.NewReader(`{"error":{"type":"version_conflict_engine_exception"}}`)),
					}, nil
				})},
			}

			var err error
			if tc.method == http.MethodDelete {
				err = index.DeleteDocument(t.Context(), "7", *tc.version)
			} else {
				err = index.PutDocument(t.Context(), biz.ReviewDocument{ID: "7"}, tc.version)
			}
			if err == nil || !strings.Contains(err.Error(), "HTTP 409") || calls != 1 {
				t.Fatalf("expected a conflict without retrying, got err=%v calls=%d", err, calls)
			}
		})
	}
}
