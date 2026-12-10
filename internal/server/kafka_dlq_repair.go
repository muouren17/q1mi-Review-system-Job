package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"review-job/internal/conf"
	"review-job/internal/dlq"
)

const (
	repairAttempts       = 3
	repairAttemptTimeout = 5 * time.Second
	repairRecordTimeout  = time.Minute
)

type DLQRepairWorker struct {
	options     []kgo.Opt
	sourceTopic string
	failedTopic string
	repair      func(context.Context, int64) error
	logger      *slog.Logger
}

func NewDLQRepairWorker(
	config *conf.Kafka,
	group string,
	failedTopic string,
	repair func(context.Context, int64) error,
	logger *slog.Logger,
) (*DLQRepairWorker, error) {
	brokers := config.GetBrokers()
	sourceTopic := config.GetTopic()
	dlqTopic := dlq.TopicName(config.GetDlqTopic())
	group = strings.TrimSpace(group)
	failedTopic = strings.TrimSpace(failedTopic)
	if len(brokers) == 0 || sourceTopic == "" || group == "" || failedTopic == "" {
		return nil, fmt.Errorf("Kafka brokers, source topic, repair group and failure topic are required")
	}
	if group == config.GetGroupId() {
		return nil, fmt.Errorf("repair group must differ from kafka.group_id")
	}
	if dlqTopic == sourceTopic || failedTopic == sourceTopic || failedTopic == dlqTopic {
		return nil, fmt.Errorf("source, dead-letter and failure topics must be distinct")
	}

	options := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("review-dlq-repair"),
		kgo.ConsumeTopics(dlqTopic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.RebalanceTimeout(2 * time.Minute),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(recordTimeout),
	}
	if err := kgo.ValidateOpts(options...); err != nil {
		return nil, fmt.Errorf("configure Kafka repair consumer: %w", err)
	}

	return &DLQRepairWorker{
		options:     options,
		sourceTopic: sourceTopic,
		failedTopic: failedTopic,
		repair:      repair,
		logger:      logger.With("dlq_topic", dlqTopic, "group", group, "failure_topic", failedTopic),
	}, nil
}

func (w *DLQRepairWorker) Run(ctx context.Context) error {
	w.logger.Info("review dead-letter repair worker started")
	for ctx.Err() == nil {
		client, err := kgo.NewClient(w.options...)
		if err != nil {
			return fmt.Errorf("create Kafka repair consumer: %w", err)
		}

		err = w.consume(ctx, client)
		closeKafkaConsumer(client)
		if err == nil || ctx.Err() != nil {
			return nil
		}

		// Rejoin at the last committed offset before reading any later record.
		w.logger.Error("reconnecting Kafka dead-letter repair consumer", "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(2 * time.Second):
		}
	}
	return nil
}

func (w *DLQRepairWorker) consume(ctx context.Context, client *kgo.Client) error {
	publish := func(ctx context.Context, record *kgo.Record) error {
		return client.ProduceSync(ctx, record).FirstErr()
	}
	for {
		fetches := client.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			return nil
		}
		if err := fetches.Err(); err != nil {
			return fmt.Errorf("poll Kafka dead letters: %w", err)
		}
		for _, record := range fetches.Records() {
			if err := w.process(ctx, record, client.CommitRecords, publish); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("repair dead letter %s:%d:%d: %w", record.Topic, record.Partition, record.Offset, err)
			}
		}
		client.AllowRebalance()
	}
}

func (w *DLQRepairWorker) process(
	ctx context.Context,
	record *kgo.Record,
	commit func(context.Context, ...*kgo.Record) error,
	publish func(context.Context, *kgo.Record) error,
) error {
	var issues []error
	var failedIDs []int64
	payload := record.Value
	message, err := dlq.Decode(record.Value)
	if err != nil {
		issues = append(issues, fmt.Errorf("decode dead letter: %w", err))
	} else {
		payload = message.Payload
		issues, failedIDs = w.repairRecord(ctx, message)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(issues) != 0 {
		if err := w.publishFailure(ctx, record, errors.Join(issues...), failedIDs, payload, publish); err != nil {
			return err
		}
	}
	commitCtx, cancel := context.WithTimeout(ctx, recordTimeout)
	defer cancel()
	if err := commit(commitCtx, record); err != nil {
		return fmt.Errorf("commit dead-letter Kafka offset: %w", err)
	}
	return nil
}

func (w *DLQRepairWorker) repairRecord(ctx context.Context, message dlq.Message) ([]error, []int64) {
	if message.Topic != w.sourceTopic {
		return []error{fmt.Errorf("unexpected source topic %q", message.Topic)}, nil
	}
	ids, complete := message.ResolveReviewTargets()
	var issues []error
	var failedIDs []int64
	if !complete {
		issues = append(issues, errors.New("unresolved or inconsistent review_info primary keys in Canal payload"))
	}

	workCtx, cancel := context.WithTimeout(ctx, repairRecordTimeout)
	defer cancel()
	for i, id := range ids {
		if err := workCtx.Err(); err != nil {
			issues = append(issues, fmt.Errorf("repair time budget exhausted: %w", err))
			failedIDs = append(failedIDs, ids[i:]...)
			break
		}
		if err := w.repairWithRetry(workCtx, id); err != nil {
			issues = append(issues, fmt.Errorf("review id=%d: %w", id, err))
			failedIDs = append(failedIDs, id)
		}
	}
	return issues, failedIDs
}

func (w *DLQRepairWorker) repairWithRetry(ctx context.Context, id int64) error {
	delay := 200 * time.Millisecond
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		attemptCtx, cancel := context.WithTimeout(ctx, repairAttemptTimeout)
		err := w.repair(attemptCtx, id)
		cancel()
		if err == nil || attempt == repairAttempts {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			delay *= 2
		}
	}
}

func (w *DLQRepairWorker) publishFailure(
	ctx context.Context,
	record *kgo.Record,
	cause error,
	failedIDs []int64,
	payload []byte,
	publish func(context.Context, *kgo.Record) error,
) error {
	failure := dlq.Message{
		Topic:         record.Topic,
		Partition:     record.Partition,
		Offset:        record.Offset,
		Error:         cause.Error(),
		Payload:       payload,
		ReviewIDs:     failedIDs,
		RepairFailure: true,
	}
	key := fmt.Sprintf("%s:%d:%d", record.Topic, record.Partition, record.Offset)
	publishCtx, cancel := context.WithTimeout(ctx, recordTimeout)
	defer cancel()
	send := func() error {
		value, err := json.Marshal(failure)
		if err != nil {
			return fmt.Errorf("encode repair failure: %w", err)
		}
		return publish(publishCtx, &kgo.Record{Topic: w.failedTopic, Key: []byte(key), Value: value})
	}

	err := send()
	if len(payload) != 0 && (errors.Is(err, kerr.MessageTooLarge) || errors.Is(err, kerr.RecordListTooLarge)) {
		failure.Payload = nil
		failure.Error += "\noriginal payload exceeds Kafka message size limit; see dead-letter coordinates"
		err = send()
	}
	if err != nil {
		return fmt.Errorf("publish repair failure to %s: %w", w.failedTopic, err)
	}
	w.logger.Warn("review dead letter needs manual attention",
		"dlq_partition", record.Partition, "dlq_offset", record.Offset, "failed_review_count", len(failedIDs))
	return nil
}
