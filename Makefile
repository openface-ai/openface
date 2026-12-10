.PHONY: build test run-api run-proxy run-worker clean

GO ?= $(shell which go 2>/dev/null || echo /opt/homebrew/bin/go)

build:
	@mkdir -p bin
	CGO_ENABLED=0 $(GO) build -ldflags="-s -w" -o bin/openface ./cmd/openface
	CGO_ENABLED=0 $(GO) build -ldflags="-s -w" -o bin/openface-api ./cmd/openface-api
	CGO_ENABLED=0 $(GO) build -ldflags="-s -w" -o bin/openface-seeder ./cmd/openface-seeder
	@echo "Built static binaries in ./bin/"

test:
	CGO_ENABLED=0 $(GO) test -v -count=1 ./...

run-api: build
	./bin/openface-api --addr :8080 --data-dir ./data --seed-file ./spec/seed_tier0_noahs_ark.json --web-dir ./web

run-proxy: build
	./bin/openface serve --addr 127.0.0.1:8081 --catalog http://127.0.0.1:8080 --concurrency 16 --p2p

run-worker: build
	./bin/openface worker --api http://127.0.0.1:8080 --worker-id local-worker

clean:
	rm -rf bin data
