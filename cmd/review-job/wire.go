//go:build wireinject

package main

import (
	"log/slog"

	"github.com/go-kratos/kratos/v3"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/wire"

	"review-job/internal/biz"
	"review-job/internal/conf"
	"review-job/internal/data"
	"review-job/internal/server"
	"review-job/internal/service"
)

func wireApp(*conf.Kafka, *conf.Elasticsearch, []transport.Server, *slog.Logger) (*kratos.App, error) {
	panic(wire.Build(
		data.NewReviewIndex,
		biz.NewReviewSync,
		service.NewCanalHandler,
		server.NewKafkaWorker,
		newApp,
	))
}
