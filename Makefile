SHELL := /bin/bash
export USER_UID := $(shell id -u)
export USER_GID := $(shell id -g)
export USER     := $(shell id -un)
COMPOSE ?= docker compose
RUN     := $(COMPOSE) run --rm rnr
PROVINCE ?= Ang Thong
YEAR     ?= 2026
JOBS     ?= 3

.PHONY: build test plan dry-run run run-all sync-dry shell config engines
build:  ## build the dev image (rnr-pipeline:dev)
	$(COMPOSE) build
config: ## show what compose resolves to
	$(COMPOSE) config
test:   ## unit tests inside the container (no data, no DB, no network)
	$(COMPOSE) run --rm --entrypoint python rnr -m pytest -q
plan:   ## read-only: what would run/skip
	$(RUN) plan --provinces "$(PROVINCE)" --year $(YEAR)
engines: ## list engine versions + verify hashes
	$(RUN) engines
dry-run: ## prints the active engine's command, writes nothing
	$(RUN) run --provinces "$(PROVINCE)" --year $(YEAR) --dry-run
run:    ## ONE province into test-result/ (no DB)  — PROVINCE="Ang Thong" YEAR=2026
	$(RUN) run --provinces "$(PROVINCE)" --year $(YEAR) $(ARGS)
run-all: ## ALL provinces into test-result/ (skips existing; biggest first) — YEAR=2026 JOBS=3. Hours long: only on request
	$(RUN) run --year $(YEAR) --discover-year 2025 --jobs $(JOBS)
sync-dry: ## validate + DB dry-run (needs RNR_DB_URL)
	$(RUN) sync-db --provinces "$(PROVINCE)" --year $(YEAR)
shell:
	$(COMPOSE) run --rm --entrypoint bash rnr
