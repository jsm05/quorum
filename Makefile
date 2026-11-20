# Quorum build targets. Each target is one plain `go` command, so it also
# works without make (see README "Setup").

GO ?= go

SEEDS   ?= 1-200
SEED    ?= 1
SYSTEM  ?= toy-single
PROFILE ?= net
NODES   ?= 3
ENGINE  ?= mem

.PHONY: demo bench-reference headline-sim bug chaos cluster cluster-stop cluster-wipe test test-short vet fmt fmt-check lint-core check sim sim-replay m1-results bugs bugs-results

## test: unit, table and model tests with the race detector
test:
	$(GO) test -race -count=1 ./...

## test-short: the per-push subset (a tenth of the counts)
test-short:
	$(GO) test -race -count=1 -short ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -w $$($(GO) list -f '{{.Dir}}' ./...)

fmt-check:
	@out=$$(gofmt -l $$($(GO) list -f '{{.Dir}}' ./...)); \
	if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

## lint-core: no goroutines, locks, wall clock or global randomness in core packages
lint-core:
	$(GO) run ./cmd/lint-core

## check: what CI runs (minus staticcheck, which CI installs itself)
check: fmt-check vet lint-core test

## sim: run seeded simulations, e.g. make sim SYSTEM=toy-pb PROFILE=mixed SEEDS=1-50
sim:
	$(GO) run ./cmd/quorum-sim --system $(SYSTEM) --profile $(PROFILE) --nodes $(NODES) --engine $(ENGINE) --seeds $(SEEDS)

## sim-replay: replay one seed with a full trace, e.g. make sim-replay SEED=17
sim-replay:
	$(GO) run ./cmd/quorum-sim --system $(SYSTEM) --profile $(PROFILE) --nodes $(NODES) --engine $(ENGINE) --replay $(SEED)

## m1-results: regenerate results/m1-broken-fakes.md
m1-results:
	QUORUM_WRITE_RESULTS=1 QUORUM_COMMIT=$$(git rev-parse --short HEAD) $(GO) test -count=1 -run TestBrokenFakesAreCaught ./internal/check/

## bugs: every planted bug must be caught
bugs:
	./scripts/bugs.sh

## bugs-results: regenerate results/raft-planted-bugs.md and results/full-stack-planted-bugs.md
bugs-results:
	QUORUM_WRITE_RESULTS=1 QUORUM_COMMIT=$$(git rev-parse --short HEAD) $(GO) test -tags quorum_bugs -count=1 -run TestPlantedBugs ./internal/raftsim/
	QUORUM_ENGINE=lsm QUORUM_WRITE_RESULTS=1 QUORUM_COMMIT=$$(git rev-parse --short HEAD) $(GO) test -tags quorum_bugs -count=1 -timeout 60m -run TestPlantedBugs ./internal/raftsim/

## cluster: build and start 3 local nodes (HTTP 7001-7003, data in ./data)
cluster:
	./scripts/cluster.sh start

## cluster-stop: stop the local nodes (data is kept)
cluster-stop:
	./scripts/cluster.sh stop

## cluster-wipe: stop the local nodes and delete ./data
cluster-wipe:
	./scripts/cluster.sh wipe

## chaos: real-process fault runs (RUNS=20, 45 s each); failing runs keep out/chaos/run-N
RUNS ?= 20
chaos:
	$(GO) run ./cmd/quorum-chaos --runs $(RUNS) --out out/chaos.jsonl --artifacts out/chaos

## headline-sim: full-stack simulation on the LSM engine, e.g. make headline-sim SEEDS=1-200
headline-sim:
	$(GO) run ./cmd/quorum-sim --system raft-kv --profile headline --engine lsm --seeds $(SEEDS)

## bug: turn on one planted bug and run seeds until the checker catches it, e.g. make bug BUG=B01
BUG ?= B01
bug:
	QUORUM_ONLY=$(BUG) QUORUM_ENGINE=lsm $(GO) test -tags quorum_bugs -count=1 -run TestPlantedBugs -v ./internal/raftsim/

## demo: the 90-second demo from the README
demo:
	./scripts/demo.sh

## bench-reference: every M13 benchmark at full EVAL durations (about 2 hours)
bench-reference:
	./scripts/bench-reference.sh
