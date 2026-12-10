package dlq

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"review-job/internal/service"
)

const (
	defaultTopic        = "review-index-dlq"
	DefaultRepairGroup  = "review-index-dlq-repair"
	DefaultFailureTopic = "review-index-dlq-repair-failed"
)

func TopicName(configured string) string {
	if topic := strings.TrimSpace(configured); topic != "" {
		return topic
	}
	return defaultTopic
}

type Message struct {
	Topic         string  `json:"source_topic"`
	Partition     int32   `json:"source_partition"`
	Offset        int64   `json:"source_offset"`
	Error         string  `json:"error"`
	Payload       []byte  `json:"payload_base64"`
	ReviewIDs     []int64 `json:"review_info_ids,omitempty"`
	RepairFailure bool    `json:"repair_failure,omitempty"`
}

func Decode(value []byte) (Message, error) {
	var message Message
	if err := json.Unmarshal(value, &message); err != nil {
		return Message{}, err
	}
	if message.Topic == "" {
		return Message{}, errors.New("dead letter is missing source_topic")
	}
	return message, nil
}

// ResolveReviewTargets verifies IDs against the Canal payload and checks row coverage.
func (m Message) ResolveReviewTargets() (ids []int64, complete bool) {
	ids, complete = service.ReadCanalReviewTargets(m.Payload)
	return ids, complete && (len(m.ReviewIDs) == 0 || slices.Equal(m.ReviewIDs, ids))
}
