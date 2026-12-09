package data

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"review-job/internal/conf"

	"github.com/go-kratos/kratos/v3/log"
	"github.com/google/wire"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// ProviderSet supplies the database to Wire.
var ProviderSet = wire.NewSet(NewData)

// Data holds the GORM connection shared by repositories.
type Data struct {
	DB *gorm.DB
}

// NewData opens the database connection and returns its cleanup function.
func NewData(c *conf.Data) (*Data, func(), error) {
	cfg := c.GetDatabase()
	if cfg == nil || strings.TrimSpace(cfg.GetSource()) == "" {
		return nil, nil, errors.New("database source is required")
	}
	if cfg.GetDriver() != "mysql" {
		return nil, nil, fmt.Errorf("unsupported database driver %q, expected mysql", cfg.GetDriver())
	}

	pool, err := sql.Open("mysql", cfg.GetSource())
	if err != nil {
		return nil, nil, fmt.Errorf("open MySQL pool: %w", err)
	}
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: pool}), &gorm.Config{})
	if err != nil {
		_ = pool.Close()
		return nil, nil, fmt.Errorf("initialize GORM: %w", err)
	}
	if cfg.GetDebug() {
		db = db.Debug()
	}
	cleanup := func() {
		if err := pool.Close(); err != nil {
			log.Error("failed closing the database", "err", err)
		}
	}
	return &Data{DB: db}, cleanup, nil
}
