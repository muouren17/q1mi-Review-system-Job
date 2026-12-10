package server

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestMaintenanceStopCancelsRunningTask(t *testing.T) {
	ready := make(chan struct{})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	task := NewMaintenanceTask(logger, func(ctx context.Context) error {
		close(ready)
		<-ctx.Done()
		return ctx.Err()
	})
	done := make(chan error, 1)
	go func() {
		done <- task.Start(t.Context())
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("maintenance task did not start")
	}
	if err := task.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("unexpected maintenance stop error: %v", err)
	}
}
