package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"review-job/internal/biz"
	"review-job/internal/conf"
	"review-job/internal/data"
	"review-job/internal/service"
)

func main() {
	var options service.IndexAuditOptions
	confPath := flag.String("conf", "./configs/config.yaml", "review-job configuration file or directory")
	dbConfPath := flag.String("db-conf", "", "optional separate MySQL configuration file or directory")
	flag.Int64Var(&options.AfterID, "after-id", 0, "start after this MySQL review_info.id")
	flag.IntVar(&options.Limit, "limit", 50, fmt.Sprintf("maximum rows per page (1–%d)", biz.MaxAuditPageSize))
	flag.DurationVar(&options.Interval, "interval", 0, "wait between pages and repeat (e.g. 1m); zero runs one page")
	flag.BoolVar(&options.Apply, "apply", false, "recheck and repair differences in Elasticsearch")
	flag.Parse()

	if options.Validate() != nil || flag.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "usage: provide nonnegative -after-id and -interval and -limit between 1 and %d\n", biz.MaxAuditPageSize)
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *confPath, *dbConfPath, options); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, confPath, dbConfPath string, options service.IndexAuditOptions) error {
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

	index, err := data.NewReviewAuditIndex(jobConfig.GetElasticsearch())
	if err != nil {
		return err
	}
	mysql, closeMySQL, err := data.NewData(databaseConfig)
	if err != nil {
		return fmt.Errorf("connect to MySQL (see -db-conf): %w", err)
	}
	defer closeMySQL()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	encoder := json.NewEncoder(os.Stdout)
	return service.RunIndexAudit(ctx, mysql, index, options, logger, func(page service.IndexAuditPage) error {
		return encoder.Encode(page)
	})
}
