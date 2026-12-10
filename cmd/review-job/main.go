package main

import (
	"flag"
	"log/slog"
	"os"
	"time"

	"github.com/go-kratos/kratos/v3"
	"github.com/go-kratos/kratos/v3/transport"

	"review-job/internal/conf"
	"review-job/internal/server"
)

func newApp(logger *slog.Logger, worker *server.KafkaWorker, maintenance []transport.Server) *kratos.App {
	servers := append([]transport.Server{worker}, maintenance...)
	return kratos.New(
		kratos.Name("review-job"),
		kratos.Logger(logger),
		kratos.Server(servers...),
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
	bootstrap, err := conf.LoadFile(confPath)
	if err != nil {
		return err
	}
	tasks, closeMaintenance, err := maintenanceServers(bootstrap, confPath, logger)
	if err != nil {
		return err
	}
	defer closeMaintenance()

	app, err := wireApp(bootstrap.GetKafka(), bootstrap.GetElasticsearch(), tasks, logger)
	if err != nil {
		return err
	}
	return app.Run()
}
