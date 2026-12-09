package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"review-job/internal/biz"
	"review-job/internal/conf"
	"review-job/internal/data"
)

func main() {
	confPath := flag.String("conf", "./configs/config.yaml", "review-job configuration file or directory")
	dbConfPath := flag.String("db-conf", "", "optional separate MySQL configuration file or directory")
	id := flag.Int64("id", 0, "MySQL review_info.id (Elasticsearch _id)")
	apply := flag.Bool("apply", false, "write the planned correction to Elasticsearch")
	flag.Parse()

	if *id <= 0 || flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "usage: provide a positive -id for review_info.id")
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	if err := run(ctx, *confPath, *dbConfPath, *id, *apply); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, confPath, dbConfPath string, id int64, apply bool) error {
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

	report, err := biz.RepairReview(ctx, mysql, index, id, apply)
	if err != nil {
		return fmt.Errorf("repair review id %d: %w", id, err)
	}
	return json.NewEncoder(os.Stdout).Encode(report)
}
