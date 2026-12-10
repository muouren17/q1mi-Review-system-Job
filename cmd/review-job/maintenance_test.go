package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"review-job/internal/conf"
)

func TestMaintenanceDisabledSkipsDatabaseSetup(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	tasks, cleanup, err := maintenanceServers(&conf.Bootstrap{}, "missing-job-config.yaml", logger)
	if err != nil || len(tasks) != 0 {
		t.Fatalf("disabled maintenance should not open a database: tasks=%v error=%v", tasks, err)
	}
	cleanup()
}

func TestMaintenanceRegistersBothTasksWithoutDialingMySQL(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	root := t.TempDir()
	jobDir := filepath.Join(root, "job-config")
	if err := os.Mkdir(jobDir, 0700); err != nil {
		t.Fatal(err)
	}
	database := `data:
  database:
    driver: mysql
    source: test@tcp(127.0.0.1:1)/wslsql
`
	if err := os.WriteFile(filepath.Join(root, "db.yaml"), []byte(database), 0600); err != nil {
		t.Fatal(err)
	}
	settings := &conf.Bootstrap{
		Kafka:         &conf.Kafka{Brokers: []string{"127.0.0.1:9092"}, Topic: "source", GroupId: "main-group"},
		Elasticsearch: &conf.Elasticsearch{Url: "http://127.0.0.1:9200", Index: "reviews-test"},
		Maintenance: &conf.Maintenance{
			DatabaseConfig: "../db.yaml",
			DlqRepair:      &conf.Maintenance_DeadLetterRepair{Enabled: true},
			IndexAudit:     &conf.Maintenance_IndexAudit{Enabled: true},
		},
	}
	tasks, cleanup, err := maintenanceServers(settings, jobDir, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if len(tasks) != 2 {
		t.Fatalf("got %d registered maintenance tasks, want two", len(tasks))
	}
}

func TestDLQRepairWaitsForDatabaseAndHonorsShutdown(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	t.Run("ready starts repair", func(t *testing.T) {
		started := false
		err := runDLQRepairWhenReady(t.Context(), func(context.Context) error { return nil }, func(context.Context) error {
			started = true
			return nil
		}, logger)
		if err != nil || !started {
			t.Fatalf("expected worker to run after ping, started=%v err=%v", started, err)
		}
	})
	t.Run("unavailable database keeps repair stopped", func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		err := runDLQRepairWhenReady(ctx, func(context.Context) error {
			stop()
			return errors.New("MySQL unavailable")
		}, func(context.Context) error {
			t.Fatal("started consuming dead letters without MySQL")
			return nil
		}, logger)
		if err != nil {
			t.Fatal(err)
		}
	})
}
