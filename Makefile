.PHONY: all fmt fmt-check vet test test-redis demo docker-build

all: fmt-check vet test

fmt:
	gofmt -w .

fmt-check:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

vet:
	go vet ./...

test:
	go test -race ./...

# Runs the Redis backend tests against a real server. The test database is
# flushed, so do not point this at data you care about.
test-redis:
	REDIS_URL=$${REDIS_URL:-redis://localhost:6379/15} go test -race -count=1 ./redisq/...

demo:
	go run ./examples/emailer

docker-build:
	docker build -t go-jobqueue-emailer .
