package main

import (
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"review-job/internal/dlq"
)

type inspection struct {
	Topic   string            `json:"topic"`
	Partial bool              `json:"partial,omitempty"`
	Records []inspectedRecord `json:"records"`
}

type inspectedRecord struct {
	Partition       int32     `json:"dlq_partition"`
	Offset          int64     `json:"dlq_offset"`
	Timestamp       time.Time `json:"timestamp"`
	SourceTopic     string    `json:"source_topic,omitempty"`
	SourcePartition *int32    `json:"source_partition,omitempty"`
	SourceOffset    *int64    `json:"source_offset,omitempty"`
	Error           string    `json:"error,omitempty"`
	ReviewIDs       []int64   `json:"review_info_ids,omitempty"`
	DecodeError     string    `json:"decode_error,omitempty"`
}

func inspectRecord(record *kgo.Record) inspectedRecord {
	entry := inspectedRecord{
		Partition: record.Partition,
		Offset:    record.Offset,
		Timestamp: record.Timestamp.UTC(),
	}
	message, err := dlq.Decode(record.Value)
	if err != nil {
		entry.DecodeError = err.Error()
		return entry
	}

	entry.SourceTopic = message.Topic
	entry.SourcePartition = &message.Partition
	entry.SourceOffset = &message.Offset
	entry.Error = message.Error
	entry.ReviewIDs = message.ReviewIDs
	if !message.RepairFailure && len(entry.ReviewIDs) == 0 {
		entry.ReviewIDs, _ = message.ResolveReviewTargets()
	}
	return entry
}
