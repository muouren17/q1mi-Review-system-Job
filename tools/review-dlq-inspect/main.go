package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"review-job/internal/conf"
	"review-job/internal/dlq"
)

func main() {
	confPath := flag.String("conf", "./configs/config.yaml", "review-job configuration file or directory")
	topicOverride := flag.String("topic", "", "Kafka topic to inspect (defaults to the configured dead-letter topic)")
	limit := flag.Int("limit", 20, "maximum number of recent dead letters to show (1–100)")
	flag.Parse()
	if *limit < 1 || *limit > 100 || flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "usage: -limit must be between 1 and 100")
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := run(ctx, *confPath, *topicOverride, *limit); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, confPath, topicOverride string, limit int) error {
	bootstrap, err := conf.LoadFile(confPath)
	if err != nil {
		return err
	}

	kafka := bootstrap.GetKafka()
	brokers := kafka.GetBrokers()
	if len(brokers) == 0 {
		return fmt.Errorf("kafka.brokers is required")
	}
	topic := strings.TrimSpace(topicOverride)
	if topic == "" {
		topic = dlq.TopicName(kafka.GetDlqTopic())
	}
	if topic == kafka.GetTopic() {
		return fmt.Errorf("inspection topic must differ from kafka.topic")
	}

	report, err := readRecent(ctx, brokers, topic, limit)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(report)
}
