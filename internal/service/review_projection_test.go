package service_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"review-job/internal/biz"
	"review-job/internal/conf"
	"review-job/internal/data"
	"review-job/internal/service"
)

func TestCanalReviewWritesStoreListFields(t *testing.T) {
	documents := make(chan map[string]json.RawMessage, 1)
	es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/reviews-v1/_doc/7" {
			t.Errorf("unexpected index request: %s %s", r.Method, r.URL.Path)
		}
		var document map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&document); err != nil {
			t.Errorf("decode index document: %v", err)
		}
		documents <- document
		w.WriteHeader(http.StatusCreated)
	}))
	defer es.Close()

	index, err := data.NewReviewIndex(&conf.Elasticsearch{Url: es.URL, Index: "reviews-v1"})
	if err != nil {
		t.Fatal(err)
	}
	handler := service.NewCanalHandler(biz.NewReviewSync(index))
	event := []byte(`{"database":"wslsql","table":"review_info","type":"INSERT","data":[{"id":"7","status":"20","review_id":"9007199254740993","store_id":"81","user_id":"9","order_id":"10","content":"sample","score":"5","service_score":"4","express_score":"3","pic_info":"picture","video_info":"video"}]}`)
	if err := handler.Handle(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	var document map[string]json.RawMessage
	select {
	case document = <-documents:
	default:
		t.Fatal("no index document received")
	}
	for name, want := range map[string]string{
		"id": `"7"`, "review_id": "9007199254740993", "store_id": "81", "user_id": "9", "order_id": "10",
		"content": `"sample"`, "score": "5", "service_score": "4", "express_score": "3", "status": "20",
		"pic_info": `"picture"`, "video_info": `"video"`,
	} {
		if got := string(document[name]); got != want {
			t.Errorf("document field %s = %q, want %q", name, got, want)
		}
	}
}
