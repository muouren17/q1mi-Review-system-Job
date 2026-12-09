package main

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"review-job/internal/dlq"
)

func TestInspectRecordReadsCurrentAndHistoricalDeadLetters(t *testing.T) {
	for _, tc := range []struct {
		name string
		ids  []int64
		want []int64
	}{
		{"current entry uses stored primary keys", []int64{123, 456}, []int64{123, 456}},
		{"historical entry recovers primary keys", nil, []int64{789}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload, err := json.Marshal(struct {
				Topic     string  `json:"source_topic"`
				Partition int32   `json:"source_partition"`
				Offset    int64   `json:"source_offset"`
				Error     string  `json:"error"`
				Payload   []byte  `json:"payload_base64"`
				ReviewIDs []int64 `json:"review_info_ids,omitempty"`
			}{
				Topic: "wslsql-binlog", Error: "invalid status", ReviewIDs: tc.ids,
				Payload: []byte(`{"database":"wslsql","table":"review_info","data":[{"id":"789","status":{}}]}`),
			})
			if err != nil {
				t.Fatal(err)
			}
			entry := inspectRecord(&kgo.Record{Partition: 2, Offset: 9, Value: payload, Timestamp: time.Unix(123, 0)})
			if entry.Partition != 2 || entry.Offset != 9 || entry.Timestamp.Unix() != 123 ||
				entry.SourceTopic != "wslsql-binlog" || entry.Error != "invalid status" ||
				entry.SourcePartition == nil || *entry.SourcePartition != 0 ||
				entry.SourceOffset == nil || *entry.SourceOffset != 0 || entry.DecodeError != "" ||
				!slices.Equal(entry.ReviewIDs, tc.want) {
				t.Fatalf("unexpected inspection entry: %+v", entry)
			}
		})
	}
}

func TestInspectRecordKeepsPositionOfInvalidDeadLetter(t *testing.T) {
	entry := inspectRecord(&kgo.Record{Partition: 2, Offset: 9, Value: []byte("{")})
	if entry.Partition != 2 || entry.Offset != 9 || entry.DecodeError == "" || len(entry.ReviewIDs) != 0 {
		t.Fatalf("unexpected inspection entry: %+v", entry)
	}
}

func TestInspectRepairFailureDoesNotListAlreadyRepairedIDs(t *testing.T) {
	payload, err := json.Marshal(dlq.Message{
		Topic: "review-index-dlq", RepairFailure: true,
		Payload: []byte(`{"database":"wslsql","table":"review_info","data":[{"id":"789"},{}]}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	entry := inspectRecord(&kgo.Record{Value: payload})
	if entry.DecodeError != "" || len(entry.ReviewIDs) != 0 {
		t.Fatalf("unexpected inspection entry: %+v", entry)
	}
}
