package server

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/go-kratos/kratos/v3/transport"
	"github.com/twmb/franz-go/pkg/kgo"

	"review-job/internal/conf"
	"review-job/internal/service"
)

const recordTimeout = 15 * time.Second

var _ transport.Server = (*KafkaWorker)(nil)

type KafkaWorker struct {
	options     []kgo.Opt
	handler     *service.CanalHandler
	logger      *slog.Logger
	stopContext context.Context
	cancelStop  context.CancelFunc
	done        chan struct{}
}

func NewKafkaWorker(
	config *conf.Kafka,
	handler *service.CanalHandler,
	logger *slog.Logger,
) (*KafkaWorker, error) {
	brokers := config.GetBrokers()
	topic := config.GetTopic()
	group := config.GetGroupId()
	if len(brokers) == 0 || topic == "" || group == "" {
		return nil, fmt.Errorf("kafka.brokers, kafka.topic and kafka.group_id are required")
	}

	stopContext, cancelStop := context.WithCancel(context.Background())
	return &KafkaWorker{
		options: []kgo.Opt{
			kgo.SeedBrokers(brokers...),
			kgo.ConsumeTopics(topic),
			kgo.ConsumerGroup(group),
			kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
			kgo.DisableAutoCommit(),
			kgo.BlockRebalanceOnPoll(),
		},
		handler:     handler,
		logger:      logger.With("topic", topic, "group", group),
		stopContext: stopContext,
		cancelStop:  cancelStop,
		done:        make(chan struct{}),
	}, nil
}

func (w *KafkaWorker) Start(ctx context.Context) error {
	defer close(w.done)
	if w.stopContext.Err() != nil {
		return nil
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopNotification := context.AfterFunc(w.stopContext, cancel)
	defer stopNotification()

	reader, err := kgo.NewClient(w.options...)
	if err != nil {
		return fmt.Errorf("create Kafka consumer: %w", err)
	}
	defer reader.CloseAllowingRebalance()

	w.logger.Info("Kafka worker started")
	for {
		fetches := reader.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			return nil
		}
		if err := fetches.Err(); err != nil {
			return fmt.Errorf("poll Kafka: %w", err)
		}

		for _, record := range fetches.Records() {
			if err := w.process(ctx, record, reader.CommitRecords); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("topic=%s partition=%d offset=%d: %w",
					record.Topic, record.Partition, record.Offset, err)
			}
			w.logger.Info("Kafka offset committed",
				"partition", record.Partition, "offset", record.Offset)
		}

		reader.AllowRebalance()
	}
}

func (w *KafkaWorker) Stop(ctx context.Context) error {
	w.cancelStop()
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *KafkaWorker) process(
	ctx context.Context,
	record *kgo.Record,
	commit func(context.Context, ...*kgo.Record) error,
) error {
	ctx, cancel := context.WithTimeout(ctx, recordTimeout)
	defer cancel()

	if err := w.handler.Handle(ctx, record.Value); err != nil {
		return fmt.Errorf("apply Canal event: %w", err)
	}
	if err := commit(ctx, record); err != nil {
		return fmt.Errorf("commit Kafka offset: %w", err)
	}
	return nil
}
