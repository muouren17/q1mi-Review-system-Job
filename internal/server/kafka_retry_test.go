package server

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"review-job/internal/biz"
	"review-job/internal/conf"
	"review-job/internal/data"
	"review-job/internal/service"
)

func TestKafkaWorkerCommitsOnlyAfterElasticsearchRecovers(t *testing.T) {
	for _, test := range []struct {
		name        string
		finalStatus int
		wantCommits int
	}{
		{name: "recovers on third attempt", finalStatus: http.StatusCreated, wantCommits: 1},
		{name: "keeps offset on exhaustion", finalStatus: http.StatusServiceUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			var writes atomic.Int32
			es := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPut || r.URL.Path != "/reviews-v1/_doc/7" {
					t.Errorf("unexpected Elasticsearch request: %s %s", r.Method, r.URL.Path)
				}
				status := http.StatusServiceUnavailable
				if writes.Add(1) == 3 {
					status = test.finalStatus
				}
				w.WriteHeader(status)
				_, _ = fmt.Fprint(w, "{}")
			}))
			defer es.Close()

			index, err := data.NewReviewIndex(&conf.Elasticsearch{Url: es.URL, Index: "reviews-v1"})
			if err != nil {
				t.Fatal(err)
			}
			worker := &KafkaWorker{handler: service.NewCanalHandler(biz.NewReviewSync(index))}
			record := &kgo.Record{
				Topic: "wslsql-binlog", Partition: 1, Offset: 18,
				Value: []byte(`{"database":"wslsql","table":"review_info","type":"INSERT","data":[{"id":"7","review_id":"91","store_id":"81","user_id":"9","order_id":"10","status":"20","content":"test review","score":"5","service_score":"4","express_score":"3"}]}`),
			}
			commits := 0
			err = worker.process(t.Context(), record, func(_ context.Context, records ...*kgo.Record) error {
				commits++
				if writes.Load() != 3 || len(records) != 1 || records[0] != record {
					t.Errorf("committed the wrong record or committed before Elasticsearch recovered")
				}
				return nil
			}, func(_ context.Context, _ *kgo.Record) error {
				t.Error("Elasticsearch failures must not enter the dead-letter topic")
				return nil
			})
			if test.wantCommits == 1 && err != nil {
				t.Errorf("processing should recover: %v", err)
			}
			if test.wantCommits == 0 && (err == nil || !strings.Contains(err.Error(), "after 3 attempts")) {
				t.Errorf("processing should return the exhausted write error: %v", err)
			}
			if commits != test.wantCommits || writes.Load() != 3 {
				t.Fatalf("writes=%d, commits=%d; want 3 writes and %d commits", writes.Load(), commits, test.wantCommits)
			}
		})
	}
}
