package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"review-job/internal/biz"
	"review-job/internal/conf"
	"review-job/internal/data"
	"review-job/internal/dlq"
	"review-job/internal/server"
)

func main() {
	confPath := flag.String("conf", "./configs/config.yaml", "review-job configuration file or directory")
	dbConfPath := flag.String("db-conf", "", "optional separate MySQL configuration file or directory")
	group := flag.String("group", dlq.DefaultRepairGroup, "Kafka group for automatic DLQ repair")
	failedTopic := flag.String("failure-topic", dlq.DefaultFailureTopic, "Kafka topic for records needing manual attention")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("service", "review-dlq-repair")
	if err := run(ctx, *confPath, *dbConfPath, *group, *failedTopic, logger); err != nil {
		logger.Error("review dead-letter repair worker stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, confPath, dbConfPath, group, failedTopic string, logger *slog.Logger) error {
	jobConfig, err := conf.LoadFile(confPath)
	if err != nil {
		return err
	}
	databaseConfig := jobConfig.GetData()
	if dbConfPath != "" {
		dbConfig, err := conf.LoadFile(dbConfPath)
		if err != nil {
			return err
		}
		databaseConfig = dbConfig.GetData()
	}

	index, err := data.NewReviewRepairIndex(jobConfig.GetElasticsearch())
	if err != nil {
		return err
	}
	mysql, closeMySQL, err := data.NewData(databaseConfig)
	if err != nil {
		return fmt.Errorf("connect to MySQL (see -db-conf): %w", err)
	}
	defer closeMySQL()

	repair := func(ctx context.Context, id int64) error {
		_, err := biz.RepairReview(ctx, mysql, index, id, true)
		return err
	}
	worker, err := server.NewDLQRepairWorker(jobConfig.GetKafka(), group, failedTopic, repair, logger)
	if err != nil {
		return err
	}
	return worker.Run(ctx)
}
