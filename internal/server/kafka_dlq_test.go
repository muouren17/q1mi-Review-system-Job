package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"review-job/internal/biz"
	"review-job/internal/conf"
	"review-job/internal/dlq"
	"review-job/internal/service"
)

type dlqTestIndex struct {
	actions *[]string
	err     error
}

func (i dlqTestIndex) Upsert(context.Context, biz.ReviewDocument) error { return i.err }

func (i dlqTestIndex) Delete(_ context.Context, id string) error {
	*i.actions = append(*i.actions, "delete:"+id)
	return i.err
}

func newDLQTestWorker(t *testing.T, index biz.ReviewIndex) *KafkaWorker {
	t.Helper()
	worker, err := NewKafkaWorker(&conf.Kafka{
		Brokers: []string{"127.0.0.1:9092"}, Topic: "wslsql-binlog", GroupId: "dlq-test",
	}, service.NewCanalHandler(biz.NewReviewSync(index)), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return worker
}

func TestKafkaWorkerPublishesDeadLetterBeforeCommitting(t *testing.T) {
	var actions []string
	worker := newDLQTestWorker(t, dlqTestIndex{actions: &actions})
	bad := &kgo.Record{Topic: "wslsql-binlog", Partition: 2, Offset: 18, Value: []byte{'{', 0xff}}
	good := &kgo.Record{
		Topic: "wslsql-binlog", Partition: 2, Offset: 19,
		Value: []byte(`{"database":"wslsql","table":"review_info","type":"DELETE","data":[{"id":"7"}]}`),
	}

	publish := func(_ context.Context, record *kgo.Record) error {
		if record.Topic != "review-index-dlq" || string(record.Key) != "wslsql-binlog:2:18" {
			t.Errorf("unexpected dead-letter topic or key: %q %q", record.Topic, record.Key)
		}
		var entry dlq.Message
		if err := json.Unmarshal(record.Value, &entry); err != nil {
			t.Fatal(err)
		}
		if entry.Topic != bad.Topic || entry.Partition != bad.Partition || entry.Offset != bad.Offset ||
			!bytes.Equal(entry.Payload, bad.Value) || entry.Error == "" {
			t.Errorf("dead letter does not preserve the failed record: %+v", entry)
		}
		actions = append(actions, fmt.Sprintf("publish:%d", entry.Offset))
		return nil
	}
	commit := func(_ context.Context, records ...*kgo.Record) error {
		if len(records) != 1 {
			t.Fatalf("expected to commit one record, got %d", len(records))
		}
		actions = append(actions, fmt.Sprintf("commit:%d", records[0].Offset))
		return nil
	}
	for _, record := range []*kgo.Record{bad, good} {
		if err := worker.process(t.Context(), record, commit, publish); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"publish:18", "commit:18", "delete:7", "commit:19"}
	if !reflect.DeepEqual(actions, want) {
		t.Fatalf("actions: %v, want %v", actions, want)
	}
}

func TestKafkaWorkerKeepsOffsetWhenDeadLetterFails(t *testing.T) {
	var actions []string
	worker := newDLQTestWorker(t, dlqTestIndex{actions: &actions})
	bad := &kgo.Record{
		Topic: "wslsql-binlog", Offset: 18,
		Value: []byte(`{"database":"wslsql","table":"review_info","type":"INSERT","data":[{"id":"7"}]}`),
	}
	unavailable := errors.New("dead-letter Kafka produce failed")
	err := worker.process(t.Context(), bad, func(_ context.Context, _ ...*kgo.Record) error {
		t.Error("committed the original message after a failed dead-letter write")
		return nil
	}, func(_ context.Context, _ *kgo.Record) error {
		return unavailable
	})
	if !errors.Is(err, unavailable) || len(actions) != 0 {
		t.Fatalf("expected a dead-letter failure before index or offset changes: actions=%v error=%v", actions, err)
	}
}

func TestKafkaWorkerKeepsOffsetWhenIndexMappingFails(t *testing.T) {
	var actions []string
	mapping := errors.New("Elasticsearch mapper_parsing_exception")
	worker := newDLQTestWorker(t, dlqTestIndex{actions: &actions, err: mapping})
	record := &kgo.Record{
		Topic: "wslsql-binlog", Offset: 18,
		Value: []byte(`{"database":"wslsql","table":"review_info","type":"DELETE","data":[{"id":"7"}]}`),
	}
	err := worker.process(t.Context(), record, func(_ context.Context, _ ...*kgo.Record) error {
		t.Error("committed a message rejected by the search index")
		return nil
	}, func(_ context.Context, _ *kgo.Record) error {
		t.Error("sent an Elasticsearch configuration error to the dead-letter topic")
		return nil
	})
	if !errors.Is(err, mapping) {
		t.Fatalf("expected the original index failure, got %v", err)
	}
}

func TestKafkaWorkerRejectsSourceTopicAsDeadLetterTarget(t *testing.T) {
	if _, err := NewKafkaWorker(&conf.Kafka{
		Brokers: []string{"127.0.0.1:9092"}, Topic: "wslsql-binlog", GroupId: "dlq-test", DlqTopic: "wslsql-binlog",
	}, nil, slog.Default()); err == nil {
		t.Fatal("expected a configuration error for identical source and dead-letter topics")
	}
}

func TestKafkaWorkerIncludesRecoverableReviewIDsInDeadLetter(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload string
		want    []int64
	}{
		{
			name: "recover IDs despite invalid fields and deduplicate in row order",
			payload: `{"database":"wslsql","table":"review_info","type":"UPDATE","data":[
				{"id":"123","status":{}},
				null,
				{"id":"9007199254740993","status":"wrong"},
				{"id":123},
				{"id":456},
				{"id":"0"},
				{"id":"-1"},
				{"id":"9223372036854775808"},
				{"id":12.5},
				{"id":true},
				{"review_id":"999"}
			]}`,
			want: []int64{123, 9007199254740993, 456},
		},
		{
			name:    "invalid JSON",
			payload: `{"database":"wslsql","table":"review_info","data":[{"id":"123"}`,
		},
		{
			name:    "different table",
			payload: `{"database":"wslsql","table":"review_reply_info","type":"UPDATE","data":[{"id":"123","status":{}}]}`,
		},
		{
			name:    "different database",
			payload: `{"database":"other","table":"review_info","type":"UPDATE","data":[{"id":"123","status":{}}]}`,
		},
		{
			name:    "missing primary key",
			payload: `{"database":"wslsql","table":"review_info","type":"UPDATE","data":[{"review_id":"999","status":"20"}]}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var actions []string
			worker := newDLQTestWorker(t, dlqTestIndex{actions: &actions})
			record := &kgo.Record{Topic: "wslsql-binlog", Partition: 2, Offset: 18, Value: []byte(tc.payload)}
			err := worker.process(t.Context(), record, func(context.Context, ...*kgo.Record) error {
				actions = append(actions, "commit")
				return nil
			}, func(_ context.Context, record *kgo.Record) error {
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(record.Value, &fields); err != nil {
					t.Fatal(err)
				}
				rawIDs, present := fields["review_info_ids"]
				if tc.want == nil {
					if present {
						t.Errorf("unexpected review_info_ids: %s", rawIDs)
					}
				} else {
					var got []int64
					if !present {
						t.Error("dead letter is missing review_info_ids")
					} else if err := json.Unmarshal(rawIDs, &got); err != nil || !reflect.DeepEqual(got, tc.want) {
						t.Errorf("review_info_ids = %s, want %v (decode error: %v)", rawIDs, tc.want, err)
					}
				}
				actions = append(actions, "publish")
				return nil
			})
			if err != nil || !reflect.DeepEqual(actions, []string{"publish", "commit"}) {
				t.Fatalf("expected publish before commit, got actions=%v error=%v", actions, err)
			}
		})
	}
}
