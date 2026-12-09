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
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"review-job/internal/conf"
	"review-job/internal/dlq"
)

func TestDLQRepairWorkerProcessesAndCommitsOnlyAfterResolution(t *testing.T) {
	fail := errors.New("ES temporarily unavailable")
	publishFailure := errors.New("failure topic unavailable")
	for _, tc := range []struct {
		name, rows    string
		badEnvelope   bool
		oversized     bool
		listedIDs     []int64
		failures      map[int64]int
		publishErr    error
		wantActions   []string
		wantFailedIDs []int64
		wantIssue     string
	}{
		{
			name:        "historical dead letter with multiple reviews and a transient error",
			rows:        `[{"id":"7","status":{}},{"id":"8"},{"id":"7"}]`,
			failures:    map[int64]int{7: 1},
			wantActions: []string{"repair:7", "repair:7", "repair:8", "commit"},
		},
		{
			name:          "known reviews are repaired and unresolved rows are handed off",
			rows:          `[{"id":"7","status":{}},{"review_id":"999"},{"id":"8"}]`,
			listedIDs:     []int64{7, 8},
			failures:      map[int64]int{8: 3},
			wantActions:   []string{"repair:7", "repair:8", "repair:8", "repair:8", "publish", "commit"},
			wantFailedIDs: []int64{8},
			wantIssue:     "unresolved",
		},
		{
			name:        "whole record is handed off when the DLQ envelope is broken",
			badEnvelope: true,
			wantActions: []string{"publish", "commit"},
			wantIssue:   "decode",
		},
		{
			name:        "record stays uncommitted if handoff fails",
			rows:        `[{"review_id":"999"}]`,
			publishErr:  publishFailure,
			wantActions: []string{"publish"},
			wantIssue:   "unresolved",
		},
		{
			name:        "only the exact Canal id column is a primary key",
			rows:        `[{"id":"7","ID":"999"},{"ID":"999"}]`,
			wantActions: []string{"repair:7", "publish", "commit"},
			wantIssue:   "unresolved",
		},
		{
			name:        "oversized payload is handed off with its source coordinates",
			rows:        `[{"review_id":"999"}]`,
			oversized:   true,
			wantActions: []string{"publish", "publish", "commit"},
			wantIssue:   "unresolved",
		},
		{
			name:        "mismatched stored IDs never redirect automatic repair",
			rows:        `[{"id":"7","status":{}}]`,
			listedIDs:   []int64{999},
			wantActions: []string{"repair:7", "publish", "commit"},
			wantIssue:   "unresolved",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var actions []string
			attempts := make(map[int64]int)
			config := &conf.Kafka{Brokers: []string{"127.0.0.1:9092"}, Topic: "wslsql-binlog", GroupId: "review-job-es"}
			worker, err := NewDLQRepairWorker(config, "test-repair", "manual-attention", func(_ context.Context, id int64) error {
				actions = append(actions, fmt.Sprintf("repair:%d", id))
				attempts[id]++
				if attempts[id] <= tc.failures[id] {
					return fail
				}
				return nil
			}, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatal(err)
			}
			var value []byte
			if tc.badEnvelope {
				value = []byte("{")
			} else {
				payload := fmt.Sprintf(`{"database":"wslsql","table":"review_info","data":%s}`, tc.rows)
				value, err = json.Marshal(dlq.Message{Topic: config.Topic, ReviewIDs: tc.listedIDs, Payload: []byte(payload)})
				if err != nil {
					t.Fatal(err)
				}
			}
			wantPayload := value
			if !tc.badEnvelope {
				message, err := dlq.Decode(value)
				if err != nil {
					t.Fatal(err)
				}
				wantPayload = message.Payload
			}
			record := &kgo.Record{Topic: "review-index-dlq", Partition: 2, Offset: 19, Value: value}
			err = worker.process(t.Context(), record, func(_ context.Context, records ...*kgo.Record) error {
				actions = append(actions, "commit")
				if len(records) != 1 || records[0] != record {
					t.Fatalf("committed wrong record: %v", records)
				}
				return nil
			}, func(_ context.Context, output *kgo.Record) error {
				actions = append(actions, "publish")
				if output.Topic != "manual-attention" || string(output.Key) != "review-index-dlq:2:19" {
					t.Fatalf("incorrect handoff destination: %q %q", output.Topic, output.Key)
				}
				var message dlq.Message
				if err := json.Unmarshal(output.Value, &message); err != nil {
					t.Fatal(err)
				}
				if !message.RepairFailure || message.Topic != record.Topic || message.Partition != record.Partition || message.Offset != record.Offset ||
					!reflect.DeepEqual(message.ReviewIDs, tc.wantFailedIDs) || !strings.Contains(message.Error, tc.wantIssue) {
					t.Fatalf("wrong handoff message: %+v", message)
				}
				if tc.oversized {
					if len(message.Payload) != 0 {
						return kerr.MessageTooLarge
					}
					if !strings.Contains(message.Error, "exceeds Kafka message size limit") {
						t.Fatal("missing reason for omitting payload")
					}
				} else if !bytes.Equal(message.Payload, wantPayload) {
					t.Fatal("handoff did not preserve original payload")
				}
				return tc.publishErr
			})
			if !errors.Is(err, tc.publishErr) || !reflect.DeepEqual(actions, tc.wantActions) {
				t.Fatalf("actions=%v error=%v, want actions=%v error=%v", actions, err, tc.wantActions, tc.publishErr)
			}
		})
	}
}

func TestDLQRepairWorkerRejectsLoopAndOriginGroup(t *testing.T) {
	config := &conf.Kafka{
		Brokers: []string{"127.0.0.1:9092"}, Topic: "wslsql-binlog", GroupId: "review-job-es",
	}
	for _, tc := range []struct{ group, failureTopic string }{
		{"review-job-es", "manual-attention"},
		{"repair", "wslsql-binlog"},
		{"repair", "review-index-dlq"},
	} {
		if _, err := NewDLQRepairWorker(config, tc.group, tc.failureTopic, func(context.Context, int64) error { return nil }, slog.Default()); err == nil {
			t.Errorf("accepted unsafe configuration %+v", tc)
		}
	}
}

func TestDLQRepairWorkerShutdownKeepsCurrentOffset(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	config := &conf.Kafka{Brokers: []string{"127.0.0.1:9092"}, Topic: "wslsql-binlog"}
	worker, err := NewDLQRepairWorker(config, "test-repair", "manual-attention", func(context.Context, int64) error {
		stop()
		return context.Canceled
	}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	value, err := json.Marshal(dlq.Message{
		Topic: config.Topic, Payload: []byte(`{"database":"wslsql","table":"review_info","data":[{"id":"7"}]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	err = worker.process(ctx, &kgo.Record{Value: value}, func(context.Context, ...*kgo.Record) error {
		t.Fatal("committed a record interrupted by shutdown")
		return nil
	}, func(context.Context, *kgo.Record) error {
		t.Fatal("handed off a record interrupted by shutdown")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected shutdown to interrupt repair, got %v", err)
	}
}
