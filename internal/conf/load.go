package conf

import (
	"fmt"

	"github.com/go-kratos/kratos/v3/config"
	"github.com/go-kratos/kratos/v3/config/env"
	"github.com/go-kratos/kratos/v3/config/file"
)

func LoadFile(path string) (*Bootstrap, error) {
	source := config.New(config.WithSource(file.NewSource(path), env.NewSource("KRATOS")))
	defer source.Close()

	if err := source.Load(); err != nil {
		return nil, fmt.Errorf("load configuration %q: %w", path, err)
	}
	var bootstrap Bootstrap
	if err := source.Scan(&bootstrap); err != nil {
		return nil, fmt.Errorf("decode configuration %q: %w", path, err)
	}
	return &bootstrap, nil
}
