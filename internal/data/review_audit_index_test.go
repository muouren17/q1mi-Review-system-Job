package data

import (
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestReadDocumentsDistinguishesMissingDocumentsFromFailedItems(t *testing.T) {
	for _, tc := range []struct {
		name, response, wantError string
	}{
		{"missing doc", `{"docs":[{"_id":"7","found":false},{"_id":"8","found":true,"_source":{"id":"8","status":20}}]}`, ""},
		{"failed item", `{"docs":[{"_id":"7","found":false},{"_id":"8","error":{"type":"index_not_found_exception"}}]}`, "index_not_found_exception"},
		{"incomplete response", `{"docs":[{"_id":"7","found":false}]}`, "2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			index := &reviewIndex{
				multiGetEndpoint: "http://example.invalid/reviews-v1/_mget",
				client: &http.Client{Transport: indexRoundTripper(func(request *http.Request) (*http.Response, error) {
					if request.Method != http.MethodPost || request.URL.Path != "/reviews-v1/_mget" {
						t.Fatalf("unexpected mget request: %s %s", request.Method, request.URL)
					}
					var body struct{ IDs []string }
					if err := json.NewDecoder(request.Body).Decode(&body); err != nil || !reflect.DeepEqual(body.IDs, []string{"7", "8"}) {
						t.Fatalf("wrong IDs: %v, err=%v", body.IDs, err)
					}
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(tc.response))}, nil
				})},
			}
			documents, err := index.ReadDocuments(t.Context(), []string{"7", "8"})
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) || documents != nil {
					t.Fatalf("expected rejected mget response, got documents=%v err=%v", documents, err)
				}
				return
			}
			if doc := documents["8"]; err != nil || len(documents) != 1 || doc == nil || doc.ID != "8" || doc.Status != 20 {
				t.Fatalf("wrong mget result: %v err=%v", documents, err)
			}
		})
	}
}
