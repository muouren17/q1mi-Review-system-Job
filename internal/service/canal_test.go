package service

import (
	"context"
	"reflect"
	"testing"

	"review-job/internal/biz"
)

type recordingReviewIndex struct {
	calls []string
}

func (r *recordingReviewIndex) Upsert(_ context.Context, review biz.ReviewDocument) error {
	r.calls = append(r.calls, "upsert:"+review.ID)
	return nil
}

func (r *recordingReviewIndex) Delete(_ context.Context, id string) error {
	r.calls = append(r.calls, "delete:"+id)
	return nil
}

func TestCanalHandlerReviewVisibility(t *testing.T) {
	const visible = `{"database":"wslsql","table":"review_info","type":"UPDATE","data":[{"id":"7","status":"20","review_id":"137","store_id":"3","user_id":"4","order_id":"77","service_score":"4","express_score":"3","content":"visible review","score":"5"}]}`
	const hidden = `{"database":"wslsql","table":"review_info","type":"UPDATE","data":[{"id":"7","status":"40"}]}`

	tests := []struct {
		name    string
		events  []string
		want    []string
		wantErr bool
	}{
		{"removes hidden review and reindexes it when visible", []string{hidden, visible}, []string{"delete:7", "upsert:7"}, false},
		{"processes each row according to its own status", []string{`{"database":"wslsql","table":"review_info","type":"INSERT","data":[{"id":"7","status":"40","content":"hidden","score":"4"},{"id":"8","status":"10","review_id":"137","store_id":"3","user_id":"4","order_id":"77","service_score":"4","express_score":"3","content":"pending","score":"5"}]}`}, []string{"delete:7", "upsert:8"}, false},
		{"removes a soft-deleted review", []string{`{"database":"wslsql","table":"review_info","type":"UPDATE","data":[{"id":"7","status":"20","delete_at":"2026-12-05 10:00:00"}]}`}, []string{"delete:7"}, false},
		{"removes a physically deleted row by ID", []string{`{"database":"wslsql","table":"review_info","type":"DELETE","data":[{"id":"7"}]}`}, []string{"delete:7"}, false},
		{"rejects missing status", []string{`{"database":"wslsql","table":"review_info","type":"UPDATE","data":[{"id":"7","content":"unknown visibility","score":"5"}]}`}, nil, true},
		{"rejects invalid status before applying the batch", []string{`{"database":"wslsql","table":"review_info","type":"UPDATE","data":[{"id":"7","status":"40"},{"id":"8","status":"invalid","content":"unknown visibility","score":"5"}]}`}, nil, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			index := &recordingReviewIndex{}
			handler := NewCanalHandler(biz.NewReviewSync(index))
			var err error
			for _, event := range test.events {
				err = handler.Handle(context.Background(), []byte(event))
				if err != nil {
					break
				}
			}

			if (err != nil) != test.wantErr {
				t.Errorf("error = %v, want error = %t", err, test.wantErr)
			}
			if !reflect.DeepEqual(index.calls, test.want) {
				t.Errorf("index calls = %v, want %v", index.calls, test.want)
			}
		})
	}
}
