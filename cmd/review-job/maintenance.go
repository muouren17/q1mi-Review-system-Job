package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/go-kratos/kratos/v3/transport"

	"review-job/internal/biz"
	"review-job/internal/conf"
	"review-job/internal/data"
	"review-job/internal/dlq"
	"review-job/internal/server"
	"review-job/internal/service"
)

func maintenanceServers(bootstrap *conf.Bootstrap, configPath string, logger *slog.Logger) ([]transport.Server, func(), error) {
	settings := bootstrap.GetMaintenance()
	dlqRepair := settings.GetDlqRepair()
	audit := settings.GetIndexAudit()
	if !dlqRepair.GetEnabled() && !audit.GetEnabled() {
		return nil, func() {}, nil
	}

	auditOptions := service.IndexAuditOptions{Limit: 50, Interval: time.Minute, Apply: audit.GetApply()}
	if audit.GetEnabled() {
		if size := audit.GetPageSize(); size != 0 {
			auditOptions.Limit = int(size)
		}
		if interval := audit.GetInterval(); interval != nil {
			if err := interval.CheckValid(); err != nil {
				return nil, nil, fmt.Errorf("maintenance.index_audit.interval: %w", err)
			}
			auditOptions.Interval = interval.AsDuration()
			if auditOptions.Interval <= 0 {
				return nil, nil, fmt.Errorf("maintenance.index_audit.interval must be positive")
			}
		}
		if err := auditOptions.Validate(); err != nil {
			return nil, nil, fmt.Errorf("maintenance.index_audit: %w", err)
		}
	}

	databaseConfig, err := maintenanceDatabase(bootstrap, configPath)
	if err != nil {
		return nil, nil, err
	}
	index, err := data.NewReviewAuditIndex(bootstrap.GetElasticsearch())
	if err != nil {
		return nil, nil, err
	}
	mysql, closeMySQL, err := data.NewMaintenanceData(databaseConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("configure maintenance MySQL: %w", err)
	}

	var tasks []transport.Server
	if dlqRepair.GetEnabled() {
		pool, err := mysql.DB.DB()
		if err != nil {
			closeMySQL()
			return nil, nil, fmt.Errorf("get maintenance MySQL pool: %w", err)
		}
		group := dlqRepair.GetGroupId()
		if group == "" {
			group = dlq.DefaultRepairGroup
		}
		failureTopic := dlqRepair.GetFailureTopic()
		if failureTopic == "" {
			failureTopic = dlq.DefaultFailureTopic
		}
		repair := func(ctx context.Context, id int64) error {
			_, err := biz.RepairReview(ctx, mysql, index, id, true)
			return err
		}
		repairLogger := logger.With("task", "dlq-repair")
		worker, err := server.NewDLQRepairWorker(bootstrap.GetKafka(), group, failureTopic, repair, repairLogger)
		if err != nil {
			closeMySQL()
			return nil, nil, fmt.Errorf("maintenance.dlq_repair: %w", err)
		}
		tasks = append(tasks, server.NewMaintenanceTask(repairLogger, func(ctx context.Context) error {
			return runDLQRepairWhenReady(ctx, pool.PingContext, worker.Run, repairLogger)
		}))
	}
	if audit.GetEnabled() {
		auditLogger := logger.With("task", "index-audit")
		tasks = append(tasks, server.NewMaintenanceTask(auditLogger, func(ctx context.Context) error {
			auditLogger.Info("review index audit started",
				"interval", auditOptions.Interval, "page_size", auditOptions.Limit, "apply", auditOptions.Apply)
			return service.RunIndexAudit(ctx, mysql, index, auditOptions, auditLogger, func(page service.IndexAuditPage) error {
				auditLogger.Info("review index audit page", "report", page)
				return nil
			})
		}))
	}
	return tasks, closeMySQL, nil
}

func maintenanceDatabase(bootstrap *conf.Bootstrap, configPath string) (*conf.Data, error) {
	path := bootstrap.GetMaintenance().GetDatabaseConfig()
	if path == "" {
		return bootstrap.GetData(), nil
	}
	if !filepath.IsAbs(path) {
		info, err := os.Stat(configPath)
		if err != nil {
			return nil, fmt.Errorf("resolve maintenance.database_config relative to %q: %w", configPath, err)
		}
		dir := configPath
		if !info.IsDir() {
			dir = filepath.Dir(configPath)
		}
		path = filepath.Join(dir, path)
	}
	database, err := conf.LoadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read maintenance.database_config: %w", err)
	}
	return database.GetData(), nil
}

func runDLQRepairWhenReady(
	ctx context.Context,
	ping func(context.Context) error,
	run func(context.Context) error,
	logger *slog.Logger,
) error {
	for ctx.Err() == nil {
		pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := ping(pingCtx)
		cancel()
		if err == nil && ctx.Err() == nil {
			return run(ctx)
		}
		if ctx.Err() != nil {
			return nil
		}
		logger.Warn("waiting for MySQL before starting dead-letter repair", "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(5 * time.Second):
		}
	}
	return nil
}
