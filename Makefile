VERSION := $(shell git describe --tags --always 2>/dev/null)

.PHONY: init
# init env
init:
	go install github.com/bufbuild/buf/cmd/buf@v1.75.0

.PHONY: config
# generate internal proto
config:
	buf generate --template buf.gen.config.yaml

.PHONY: api
# generate api proto
api:
	@if [ -n "$$(find api -type f -name '*.proto' -print -quit)" ]; then \
		buf generate --template buf.gen.yaml; \
	else \
		echo "No API proto files found. Skipping API generation."; \
	fi

.PHONY: build
# build
build:
	mkdir -p bin/
	go build -ldflags "-X main.Version=$(VERSION)" -o ./bin/ ./cmd/...

.PHONY: gen-db
# generate GORM queries from Go models
gen-db:
	go run ./tools/gen

.PHONY: generate
# generate
generate:
	go tool wire ./cmd/...
	go mod tidy

.PHONY: all
# generate all
all:
	$(MAKE) api
	$(MAKE) config
	$(MAKE) gen-db
	$(MAKE) generate

# show help
help:
	@echo ''
	@echo 'Usage:'
	@echo ' make [target]'
	@echo ''
	@echo 'Targets:'
	@awk '/^[a-zA-Z\-\_0-9]+:/ { \
	helpMessage = match(lastLine, /^# (.*)/); \
		if (helpMessage) { \
			helpCommand = substr($$1, 0, index($$1, ":")); \
			helpMessage = substr(lastLine, RSTART + 2, RLENGTH); \
			printf "\033[36m%-22s\033[0m %s\n", helpCommand,helpMessage; \
		} \
	} \
	{ lastLine = $$0 }' $(MAKEFILE_LIST)

.DEFAULT_GOAL := help
