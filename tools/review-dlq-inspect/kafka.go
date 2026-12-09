package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	earliestOffset = -2
	latestOffset   = -1
)

func readRecent(ctx context.Context, brokers []string, topic string, limit int) (inspection, error) {
	report := inspection{Topic: topic, Records: []inspectedRecord{}}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("review-dlq-inspect"),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchMaxWait(300*time.Millisecond),
	)
	if err != nil {
		return report, fmt.Errorf("create Kafka reader: %w", err)
	}
	defer client.Close()

	partitions, err := topicPartitions(ctx, client, topic)
	if err != nil {
		return report, err
	}
	ends, err := partitionOffsets(ctx, client, topic, partitions, latestOffset)
	if err != nil {
		return report, fmt.Errorf("read latest Kafka offsets: %w", err)
	}
	starts, err := partitionOffsets(ctx, client, topic, partitions, earliestOffset)
	if err != nil {
		return report, fmt.Errorf("read earliest Kafka offsets: %w", err)
	}

	assignment := make(map[int32]kgo.Offset)
	for partition, end := range ends {
		start := max(starts[partition], end-int64(limit))
		if start >= end {
			delete(ends, partition)
			continue
		}
		assignment[partition] = kgo.NewOffset().At(start)
	}
	if len(assignment) == 0 {
		return report, nil
	}
	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{topic: assignment})

	for len(ends) != 0 {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) && errors.Is(err, context.DeadlineExceeded) {
				report.Partial = true
				break
			}
			return report, fmt.Errorf("read Kafka dead letters: %w", err)
		}
		var finished []int32
		for _, record := range fetches.Records() {
			end, pending := ends[record.Partition]
			if !pending {
				continue
			}
			if record.Offset < end {
				report.Records = append(report.Records, inspectRecord(record))
			}
			if record.Offset >= end-1 {
				delete(ends, record.Partition)
				finished = append(finished, record.Partition)
			}
		}
		if len(finished) != 0 {
			client.RemoveConsumePartitions(map[string][]int32{topic: finished})
		}
	}

	slices.SortFunc(report.Records, func(a, b inspectedRecord) int {
		return cmp.Or(b.Timestamp.Compare(a.Timestamp), cmp.Compare(a.Partition, b.Partition), cmp.Compare(b.Offset, a.Offset))
	})
	report.Records = report.Records[:min(limit, len(report.Records))]
	return report, nil
}

func topicPartitions(ctx context.Context, client *kgo.Client, topic string) ([]int32, error) {
	request := kmsg.NewPtrMetadataRequest()
	request.Topics = []kmsg.MetadataRequestTopic{{Topic: &topic}}
	request.AllowAutoTopicCreation = false
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("read Kafka metadata for %q: %w", topic, err)
	}
	for _, result := range response.Topics {
		if result.Topic == nil || *result.Topic != topic {
			continue
		}
		if err := kerr.ErrorForCode(result.ErrorCode); err != nil {
			return nil, fmt.Errorf("read Kafka metadata for %q: %w", topic, err)
		}
		partitions := make([]int32, 0, len(result.Partitions))
		for _, partition := range result.Partitions {
			if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
				return nil, fmt.Errorf("read Kafka metadata for %q partition %d: %w", topic, partition.Partition, err)
			}
			partitions = append(partitions, partition.Partition)
		}
		if len(partitions) != 0 {
			return partitions, nil
		}
	}
	return nil, fmt.Errorf("no Kafka partitions found for %q", topic)
}

func partitionOffsets(ctx context.Context, client *kgo.Client, topic string, partitions []int32, timestamp int64) (map[int32]int64, error) {
	request := kmsg.NewPtrListOffsetsRequest()
	group := kmsg.NewListOffsetsRequestTopic()
	group.Topic = topic
	for _, partition := range partitions {
		item := kmsg.NewListOffsetsRequestTopicPartition()
		item.Partition = partition
		item.Timestamp = timestamp
		group.Partitions = append(group.Partitions, item)
	}
	request.Topics = append(request.Topics, group)
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return nil, err
	}

	offsets := make(map[int32]int64, len(partitions))
	for _, result := range response.Topics {
		if result.Topic != topic {
			continue
		}
		for _, partition := range result.Partitions {
			if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
				return nil, fmt.Errorf("%q partition %d: %w", topic, partition.Partition, err)
			}
			offsets[partition.Partition] = partition.Offset
		}
	}
	for _, partition := range partitions {
		if offset, ok := offsets[partition]; !ok || offset < 0 {
			return nil, fmt.Errorf("missing valid offset for %q partition %d", topic, partition)
		}
	}
	return offsets, nil
}
