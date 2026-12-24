.PHONY: db-up db-down db-reset psql run token build test test-integration handoff-test bench loadtest charts demo-gif release-snapshot lint changes

db-up:            ## start Postgres and wait until healthy
	docker compose up -d --wait postgres

db-down:          ## stop Postgres, and pgcurrent if started (keeps data)
	docker compose down

db-reset:         ## wipe data and re-run db/seed.sql
	docker compose down -v
	docker compose up -d --wait postgres

psql:             ## open psql as the admin user
	docker compose exec postgres psql -U postgres -d app

# The secret development tokens are signed with (pgcurrent.yaml, make token).
# For development only: never use it anywhere else.
export PGCURRENT_JWT_SECRET ?= pgcurrent-development-secret-not-for-production

run:              ## serve events on 127.0.0.1:8080 (ARGS="-stdout -v" for more)
	@go run ./cmd/pgcurrent -config pgcurrent.yaml $(ARGS)

SUB ?= alice
URL ?= http://localhost:8080/

token:            ## print a demo page sign-in link (SUB=bob, URL=http://127.0.0.1:8080/?channels=my_orders)
	@go run ./scripts/devtoken -sub '$(SUB)' -url '$(URL)'

build:
	go build -o bin/pgcurrent ./cmd/pgcurrent

TEST_DB ?= postgres://postgres:postgres@127.0.0.1:5432/app?sslmode=disable

test:             ## unit tests (integration tests are skipped)
	go test -race ./...

test-integration: db-up  ## all tests, including those that need the dev database
	PGCURRENT_TEST_DB='$(TEST_DB)' go test -race -count=1 ./...

CHECKS ?= 10000

handoff-test: db-up  ## the snapshot handoff property test, over CHECKS random histories
	PGCURRENT_TEST_DB='$(TEST_DB)' go test -v -count=1 -timeout 60m -run '^TestHandoffProperty$$' ./cmd/pgcurrent -rapid.checks=$(CHECKS)

BENCH ?= .

bench:            ## run benchmarks (BENCH=regex to choose, ARGS="-count 10" to repeat)
	go test -run '^$$' -bench '$(BENCH)' -benchmem $(ARGS) ./...

loadtest: db-up     ## load test with k6 (CLIENTS="100 1000", CHANNEL=all|mine, RATE, MEASURE: see loadtest/run.sh)
	./loadtest/run.sh

RESULTS ?= docs/performance/data

charts:           ## draw docs/performance/*.svg from the runs in RESULTS (all/ and mine/)
	go run ./loadtest/chart -results '$(RESULTS)' -out docs/performance

demo-gif: db-up build  ## record docs/demo.gif (needs Chrome and ffmpeg)
	go -C scripts/demogif run . -pgcurrent '$(CURDIR)/bin/pgcurrent' -out '$(CURDIR)/docs/demo.gif'

release-snapshot:  ## build a release into dist/ without publishing it (needs goreleaser)
	goreleaser release --snapshot --clean

lint:
	go vet ./...
	golangci-lint run ./...
	go -C scripts/demogif vet ./...
	cd scripts/demogif && golangci-lint run ./...

changes:          ## generate a known sequence of changes (run while pgcurrent runs)
	./scripts/changes.sh
