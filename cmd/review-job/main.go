package main

import (
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/go-kratos/kratos/v3"
	"github.com/go-kratos/kratos/v3/config"
	"github.com/go-kratos/kratos/v3/config/env"
	"github.com/go-kratos/kratos/v3/config/file"

	"review-job/internal/conf"
	"review-job/internal/server"
)

func newApp(logger *slog.Logger, worker *server.KafkaWorker) *kratos.App {
	return kratos.New(
		kratos.Name("review-job"),
		kratos.Logger(logger),
		kratos.Server(worker),
		kratos.StopTimeout(20*time.Second),
	)
}

func main() {
	confPath := flag.String("conf", "../../configs", "configuration file or directory")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil)).With("service", "review-job")
	if err := run(*confPath, logger); err != nil {
		logger.Error("review-job stopped", "err", err)
		os.Exit(1)
	}
}

func run(confPath string, logger *slog.Logger) error {
	source := config.New(config.WithSource(file.NewSource(confPath), env.NewSource("KRATOS")))
	defer source.Close()

	if err := source.Load(); err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

	var bootstrap conf.Bootstrap
	if err := source.Scan(&bootstrap); err != nil {
		return fmt.Errorf("decode configuration: %w", err)
	}

	app, err := wireApp(bootstrap.GetKafka(), bootstrap.GetElasticsearch(), logger)
	if err != nil {
		return err
	}
	return app.Run()
}
