package server

import (
	"context"
	"log/slog"
	"time"

	"github.com/go-kratos/kratos/v3/transport"
)

type MaintenanceTask struct {
	run    func(context.Context) error
	logger *slog.Logger
	stop   context.CancelFunc
	ctx    context.Context
	done   chan struct{}
}

var _ transport.Server = (*MaintenanceTask)(nil)

func NewMaintenanceTask(logger *slog.Logger, run func(context.Context) error) *MaintenanceTask {
	ctx, stop := context.WithCancel(context.Background())
	return &MaintenanceTask{run: run, logger: logger, stop: stop, ctx: ctx, done: make(chan struct{})}
}

func (t *MaintenanceTask) Start(ctx context.Context) error {
	defer close(t.done)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	detach := context.AfterFunc(t.ctx, cancel)
	defer detach()

	if t.ctx.Err() != nil {
		return nil
	}
	for ctx.Err() == nil {
		err := t.run(ctx)
		if err == nil || ctx.Err() != nil {
			return nil
		}

		t.logger.Error("review maintenance task stopped; retrying", "error", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(5 * time.Second):
		}
	}
	return nil
}

func (t *MaintenanceTask) Stop(ctx context.Context) error {
	t.stop()
	select {
	case <-t.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
