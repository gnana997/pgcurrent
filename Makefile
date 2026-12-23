.PHONY: db-up db-down db-reset psql run build test test-integration bench lint changes

db-up:            ## start Postgres and wait until healthy
	docker compose up -d --wait

db-down:          ## stop Postgres (keeps data)
	docker compose down

db-reset:         ## wipe data and re-run db/seed.sql
	docker compose down -v
	docker compose up -d --wait

psql:             ## open psql as the admin user
	docker compose exec postgres psql -U postgres -d app

run:              ## serve events on 127.0.0.1:8080 (ARGS="-stdout -v" for more)
	@go run ./cmd/pgcurrent -config pgcurrent.yaml $(ARGS)

build:
	go build -o bin/pgcurrent ./cmd/pgcurrent

TEST_DB ?= postgres://postgres:postgres@127.0.0.1:5432/app?sslmode=disable

test:             ## unit tests (integration tests are skipped)
	go test -race ./...

test-integration: db-up  ## all tests, including those that need the dev database
	PGCURRENT_TEST_DB='$(TEST_DB)' go test -race -count=1 ./...

BENCH ?= .

bench:            ## run benchmarks (BENCH=regex to choose, ARGS="-count 10" to repeat)
	go test -run '^$$' -bench '$(BENCH)' -benchmem $(ARGS) ./...

lint:
	go vet ./...
	golangci-lint run ./...

changes:          ## generate a known sequence of changes (run while pgcurrent runs)
	./scripts/changes.sh
