# flex-local-demo — one-command showcase of the flex ecosystem.
# `make demo` (later phases) brings everything up; for now:
#   make up        start Redpanda
#   make topics    create the demo topics
#   make schemas   register their Avro schemas
#   make status    show cluster + services
#   make down      stop services
#   make clean     stop and wipe volumes + flex-format output

SHELL := /bin/bash
COMPOSE := $(shell docker compose version >/dev/null 2>&1 && echo "docker compose" || (docker-compose version >/dev/null 2>&1 && echo "docker-compose" || echo "docker compose"))
include .env
# Local overrides and secrets, git-ignored (e.g. GOOGLE_MAPS_API_KEY for make hawkeye-globe).
-include .env.local
export

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
	  | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

.PHONY: demo
demo: ## One command: preflight -> images -> Redpanda -> producer -> flexstream -> flexdb -> query + pyflex (l1_iot)
	@./scripts/demo.sh

.PHONY: preflight
preflight: ## Check for a usable Docker daemon (reuse existing; Colima only as last resort)
	@./scripts/preflight.sh

.PHONY: up
up: preflight ## Start Redpanda (Kafka + Schema Registry)
	$(COMPOSE) up -d redpanda
	@echo "waiting for Redpanda to report healthy..."
	@./scripts/wait-for.sh health redpanda 180

.PHONY: topics topic
topics: ## Create all demo topics: raw, L1 loopback, L2 loopback, decisions (idempotent)
	./scripts/create-topic.sh
topic: topics

.PHONY: schemas
schemas: ## Register every topic's Avro schema with the Schema Registry (idempotent)
	./scripts/register-schemas.sh

.PHONY: build-images
build-images: ## Build all demo images locally (current arch), tagged per .env
	./scripts/build-images.sh

.PHONY: pull
pull: preflight ## Pull prebuilt images from the registry in .env (docker login first if private)
	@if [ -z "$(IMAGE_PREFIX)" ]; then \
	  echo "IMAGE_PREFIX is empty — using local images. Run 'make build-images' to build them."; \
	else \
	  echo "pulling $(IMAGE_PREFIX)*:$(IMAGE_TAG) ..."; \
	  $(COMPOSE) --profile tools pull || { \
	    reg=$$(echo "$(IMAGE_PREFIX)" | cut -d/ -f1); \
	    echo "✗ pull failed. If these repos are private, authenticate first:  docker login $$reg"; exit 1; }; \
	fi

.PHONY: publish
publish: ## Build + push multi-arch images to IMAGE_PREFIX (needs docker login + IMAGE_PREFIX set)
	./scripts/publish-images.sh

.PHONY: build-producer
build-producer: ## Build the producer image
	$(COMPOSE) build producer

.PHONY: produce
produce: ## Run the data producer (streams Avro to Kafka until --max-bytes)
	$(COMPOSE) up --build producer

.PHONY: produce-bg
produce-bg: ## Run the producer detached
	$(COMPOSE) up -d --build producer

.PHONY: hawkeye-topics
hawkeye-topics: ## HawkEye: create the hawkeye.* topics and register their schemas (idempotent)
	./scripts/create-topic.sh hawkeye
	./scripts/register-schemas.sh hawkeye

.PHONY: hawkeye-produce
hawkeye-produce: hawkeye-topics ## HawkEye: run the simulated drone swarm producer (detached; make logs SVC=hawkeye-producer)
	$(COMPOSE) build producer
	$(COMPOSE) --profile hawkeye up -d hawkeye-producer
	@echo "HawkEye producer running (SIMULATION) — make hawkeye-peek, make logs SVC=hawkeye-producer"

.PHONY: hawkeye-grid
hawkeye-grid: ## HawkEye: build the heat layer's H3 level-12 grid (data/flexout/hawkeye_grid; node:20 + HAWKEYE_GT_DIR checkout)
	@mkdir -p data/flexout && chmod o+w data/flexout
	@# SHD4 encoding needs flexdb-wasm: this repo's build (crates/flexdb-wasm/pkg) if
	@# present, else whatever the Globe Trotter checkout has installed.
	docker run --rm --user "$$(id -u):$$(id -g)" -v "$(abspath $(HAWKEYE_GT_DIR))":/gt:ro -v "$(CURDIR)":/demo -w /demo \
	  $(if $(wildcard ../crates/flexdb-wasm/pkg/flexdb_wasm_bg.wasm),-v "$(abspath ../crates/flexdb-wasm/pkg)":/wasm:ro -e FLEXDB_WASM_DIR=/wasm) \
	  -e GLOBE_TROTTER_DIR=/gt node:20-alpine node scripts/hawkeye/build-grid.mjs

.PHONY: skywatch-world
skywatch-world: ## Skywatch: rebuild the world (sensor sites, targets, launch areas) from Natural Earth — output committed in skywatch/
	@python3 scripts/skywatch/build-world.py

.PHONY: skywatch-topics
skywatch-topics: ## Skywatch: create the skywatch.* topics and register their schemas (idempotent)
	./scripts/create-topic.sh skywatch
	./scripts/register-schemas.sh skywatch

.PHONY: skywatch-produce
skywatch-produce: skywatch-topics ## Skywatch: run the simulated sensor network producer (detached; make logs SVC=skywatch-producer)
	$(COMPOSE) build producer
	$(COMPOSE) --profile skywatch up -d skywatch-producer
	@echo "Skywatch producer running (SIMULATION) — make logs SVC=skywatch-producer"

.PHONY: skywatch-dry
skywatch-dry: ## Skywatch: simulate a whole wave (24 real minutes) without Kafka and summarise what the network heard; MIN=13 SECS=60 for a slice
	$(COMPOSE) --profile skywatch run --rm --no-deps skywatch-producer --scenario=skywatch \
	  --skywatch-start-minutes=$(or $(MIN),0) --dry-run-secs=$(or $(SECS),1440)

.PHONY: skywatch-preview
skywatch-preview: ## Skywatch: picture of one simulated second at MIN (default 13) → skywatch/sim-preview.png
	@mkdir -p data/skywatch-cache && chmod o+w data/skywatch-cache
	$(COMPOSE) --profile skywatch run --rm --no-deps -v "$(CURDIR)/data/skywatch-cache":/out skywatch-producer \
	  --scenario=skywatch --skywatch-start-minutes=$(or $(MIN),13) --dry-run-secs=10 --dry-run-dump=/out/sim-snapshot.json
	@python3 scripts/skywatch/preview-sim.py data/skywatch-cache/sim-snapshot.json skywatch/sim-preview.png

SKYWATCH_JOBS := flexstream-skywatch-locate flexstream-skywatch-tracks flexstream-skywatch-contacts flexstream-skywatch-truth

.PHONY: skywatch-jobs
skywatch-jobs: ## Skywatch: start the FlexStream jobs — skywatch_locate (Kafka) and the tracks / contacts / truth writers (GFB)
	@mkdir -p data/flexout && chmod o+w data/flexout
	$(COMPOSE) --profile skywatch up -d $(SKYWATCH_JOBS)

.PHONY: skywatch
skywatch: up ## Skywatch end to end: topics, jobs, simulated network, FlexDB (SIMULATION; SKYWATCH-README.md)
	@$(MAKE) --no-print-directory skywatch-topics
	@$(MAKE) --no-print-directory skywatch-jobs      # consumers first: they start at the live edge
	$(COMPOSE) build producer
	$(COMPOSE) --profile skywatch up -d skywatch-producer
	@$(MAKE) --no-print-directory db
	@echo "waiting for the first Skywatch track files (every 10 s, once tracks form)..."
	@./scripts/wait-for.sh file "data/flexout/skywatch_tracks/*.manifest.json" 180
	@curl -sS -f -X POST http://localhost:$(HOST_FLEXDB_PORT)/catalog/reload >/dev/null \
	  && echo "✓ Skywatch running (SIMULATION) — FlexDB serving skywatch_tracks, skywatch_contacts, skywatch_truth; try: make skywatch-globe, make skywatch-score, make skywatch-queries"

.PHONY: skywatch-queries
skywatch-queries: ## Skywatch: run the sample queries (sql/skywatch_queries.sql) against FlexDB
	@python3 scripts/hawkeye/queries.py --file sql/skywatch_queries.sql

.PHONY: skywatch-score
skywatch-score: ## Skywatch: score the tracks against the simulator's ground truth (last SECS=60)
	@python3 scripts/skywatch/score.py --seconds $(or $(SECS),60)

.PHONY: skywatch-stop
skywatch-stop: ## Skywatch: stop the producer and jobs (data and topics kept)
	$(COMPOSE) --profile skywatch stop skywatch-producer $(SKYWATCH_JOBS)

.PHONY: skywatch-down
skywatch-down: ## Skywatch: stop and remove its containers (data, topics and the shared services kept)
	$(COMPOSE) --profile skywatch rm --stop --force skywatch-producer $(SKYWATCH_JOBS)

.PHONY: skywatch-clean
skywatch-clean: skywatch-down ## Skywatch: also delete its topics and data files (the committed world, Natural Earth cache and other demos kept)
	@if docker compose ps --status running redpanda 2>/dev/null | grep -q redpanda; then \
	  for t in $(SKYWATCH_TOPIC_DETECTIONS) $(SKYWATCH_TOPIC_HEALTH) $(SKYWATCH_TOPIC_TRUTH) $(SKYWATCH_TOPIC_TRACKS) $(SKYWATCH_TOPIC_CONTACTS); do \
	    docker compose exec -T redpanda rpk topic delete $$t >/dev/null 2>&1 && echo "✓ deleted topic $$t" || true; done; \
	else echo "• Redpanda isn't running: topics left as they are (make clean wipes everything)"; fi
	rm -rf data/flexout/skywatch_tracks data/flexout/skywatch_contacts data/flexout/skywatch_truth data/skywatch-cache/*.ndjson.gz data/skywatch-cache/sim-snapshot.json
	@echo "✓ Skywatch data removed (world and Natural Earth cache kept)"

.PHONY: skywatch-globe
skywatch-globe: ## Skywatch: open Globe Trotter (the prebuilt SPA in dist/) on the live run (make skywatch first)
	@curl -sS -f -o /dev/null http://localhost:$(HOST_FLEXDB_PORT)/health 2>/dev/null || $(MAKE) --no-print-directory db
	@./scripts/build-ui.sh
	@python3 scripts/skywatch/gen-globe-config.py
	@$(call open_url,http://localhost:$(HOST_FLEXDB_PORT)/globe-trotter.html?globeconf=/skywatch.yaml)

.PHONY: skywatch-pyflex
skywatch-pyflex: ## Skywatch: read the Skywatch files directly with pyFlex and analyse them in Polars
	$(COMPOSE) run --rm pyflex read_skywatch.py

.PHONY: skywatch-pyflex-db
skywatch-pyflex-db: ## Skywatch: query FlexDB with pyFlex (Arrow IPC) and join/aggregate the results in Polars
	$(COMPOSE) run --rm pyflex query_skywatch.py

.PHONY: hawkeye-jobs
hawkeye-jobs: ## HawkEye: start the FlexStream jobs — hawkeye_drones (GFB), hawkeye_heat (H3F), hawkeye_fixes (Kafka)
	@mkdir -p data/flexout && chmod o+w data/flexout
	$(COMPOSE) --profile hawkeye up -d flexstream-hawkeye-drones flexstream-hawkeye-heat flexstream-hawkeye-fixes

.PHONY: hawkeye
hawkeye: up ## HawkEye end to end: grid, topics, jobs, simulated swarm, FlexDB (SIMULATION; HAWKEYE-README.md)
	@# The grid is only for Globe Trotter's heat layer: without a checkout, carry on.
	@[ -f data/flexout/hawkeye_grid/heat_grid.manifest.json ] || \
	  { [ -d "$(HAWKEYE_GT_DIR)/lib/packages/data-sdk" ] && $(MAKE) --no-print-directory hawkeye-grid; } || \
	  echo "• heat grid not built (no Globe Trotter checkout at HAWKEYE_GT_DIR) — only Globe Trotter needs it"
	@$(MAKE) --no-print-directory hawkeye-topics
	@$(MAKE) --no-print-directory hawkeye-jobs      # consumers first: they start at the live edge
	@$(MAKE) --no-print-directory hawkeye-produce
	@$(MAKE) --no-print-directory db
	@echo "waiting for the first HawkEye files (one per minute)..."
	@./scripts/wait-for.sh file "data/flexout/hawkeye_heat/*.manifest.json" 180
	@./scripts/wait-for.sh file "data/flexout/hawkeye_drones/*.manifest.json" 120
	@curl -sS -f -X POST http://localhost:$(HOST_FLEXDB_PORT)/catalog/reload >/dev/null \
	  && echo "✓ HawkEye running (SIMULATION) — FlexDB serving hawkeye_drones, hawkeye_heat; try: make hawkeye-queries, make hawkeye-score"

.PHONY: hawkeye-globe
hawkeye-globe: ## HawkEye: open Globe Trotter (the prebuilt SPA in dist/) on the live swarm and heat
	@./scripts/build-ui.sh
	@python3 scripts/hawkeye/gen-globe-config.py
	@$(call open_url,http://localhost:$(HOST_FLEXDB_PORT)/globe-trotter.html?globeconf=/hawkeye.yaml)

.PHONY: hawkeye-queries
hawkeye-queries: ## HawkEye: run the sample queries (sql/hawkeye_queries.sql) against FlexDB
	@python3 scripts/hawkeye/queries.py

.PHONY: hawkeye-score
hawkeye-score: ## HawkEye: score the fixes against the simulator's ground truth (last SECS=60)
	@python3 scripts/hawkeye/score.py --seconds $(or $(SECS),60)

.PHONY: hawkeye-stop
hawkeye-stop: ## HawkEye: stop the producer and jobs (data and topics kept)
	$(COMPOSE) --profile hawkeye stop hawkeye-producer flexstream-hawkeye-drones flexstream-hawkeye-heat flexstream-hawkeye-fixes

# HawkEye only: the shared services (Redpanda, FlexDB) and the hurricane demo are
# left alone. (`make down` / `make clean` stop / wipe everything, both demos.)
HAWKEYE_SERVICES := hawkeye-producer flexstream-hawkeye-drones flexstream-hawkeye-heat flexstream-hawkeye-fixes

.PHONY: hawkeye-down
hawkeye-down: ## HawkEye: stop and remove its containers (data, topics and the shared services kept)
	$(COMPOSE) --profile hawkeye rm --stop --force $(HAWKEYE_SERVICES)

.PHONY: hawkeye-clean
hawkeye-clean: hawkeye-down ## HawkEye: also delete its topics and data files (the grid and the hurricane demo kept)
	@if docker compose ps --status running redpanda 2>/dev/null | grep -q redpanda; then \
	  for t in $(HAWKEYE_TOPIC_TELEMETRY) $(HAWKEYE_TOPIC_READINGS) $(HAWKEYE_TOPIC_TRUTH) $(HAWKEYE_TOPIC_FIXES); do \
	    docker compose exec -T redpanda rpk topic delete $$t >/dev/null 2>&1 && echo "✓ deleted topic $$t" || true; done; \
	else echo "• Redpanda isn't running: topics left as they are (make clean wipes everything)"; fi
	rm -rf data/flexout/hawkeye_drones data/flexout/hawkeye_heat
	@echo "✓ HawkEye data removed$$([ -d data/flexout/hawkeye_grid ] && echo ' (grid kept: data/flexout/hawkeye_grid)')"

.PHONY: hawkeye-peek
hawkeye-peek: ## HawkEye: show the newest record on each hawkeye.* topic, decoded
	@python3 scripts/hawkeye/peek.py

.PHONY: hawkeye-checks
hawkeye-checks: ## HawkEye: check the pipeline (sql/hawkeye_checks.sql); each check prints true or no rows
	@python3 scripts/hawkeye/queries.py --file sql/hawkeye_checks.sql

.PHONY: hawkeye-pyflex
hawkeye-pyflex: ## HawkEye: read hawkeye_drones and hawkeye_heat directly with pyFlex and analyse them in Polars
	$(COMPOSE) run --rm pyflex read_hawkeye.py

.PHONY: hawkeye-pyflex-db
hawkeye-pyflex-db: ## HawkEye: query FlexDB with pyFlex (Arrow IPC) and join/reshape the results in Polars
	$(COMPOSE) run --rm pyflex query_hawkeye.py

.PHONY: hawkeye-dry
hawkeye-dry: ## HawkEye: simulate 20 s from HOUR=21 (scenario time) without Kafka and summarise what the swarm saw
	$(COMPOSE) --profile hawkeye run --rm --no-deps hawkeye-producer --scenario=hawkeye \
	  --hawkeye-start-hour=$(or $(HOUR),$(HAWKEYE_START_HOUR)) --dry-run-secs=20

.PHONY: peek
peek: ## Consume a few raw records to confirm production (N=3)
	docker compose exec -T redpanda rpk topic consume $(TOPIC) --num $(or $(N),3) --offset start

.PHONY: stream-dry
stream-dry: ## Validate the flexstream pipeline config (dry-run, no Kafka load)
	$(COMPOSE) run --rm flexstream-l1 \
	  --config /etc/flexstream/pipelines/l1_iot.yaml --dry-run

.PHONY: stream
stream: ## Run the flexstream L1 pipeline (writes the l1_iot GFB dataset to data/flexout/l1_iot)
	@mkdir -p data/flexout && chmod o+w data/flexout
	$(COMPOSE) up -d flexstream-l1

.PHONY: jobs
jobs: ## Start the L2 sliding-window job (l2_iot) and load it into FlexDB
	@mkdir -p data/flexout && chmod o+w data/flexout
	$(COMPOSE) up -d flexstream-l2
	@./scripts/wait-for.sh file "data/flexout/l2_iot/*.manifest.json" 90
	@# FlexDB loads datasets present at startup; reload so it picks up l2_iot.
	@curl -sS -f -X POST http://localhost:$(HOST_FLEXDB_PORT)/catalog/reload >/dev/null \
	  && echo "✓ FlexDB serving l1_iot, l2_iot" \
	  || echo "• FlexDB not running — 'make db' starts it with every dataset loaded"

.PHONY: shards
shards: ## List the flex-format shards written so far
	@find data/flexout -type f 2>/dev/null | sort || echo "(none yet)"

.PHONY: db
db: ## Start flexdb (SQL server at http://localhost:$(HOST_FLEXDB_PORT))
	$(COMPOSE) up -d flexdb
	@./scripts/wait-for.sh http http://localhost:$(HOST_FLEXDB_PORT)/health 60

.PHONY: tables
tables: ## List tables served by flexdb
	@curl -sS http://localhost:$(HOST_FLEXDB_PORT)/tables

.PHONY: query
query: ## Run SQL against flexdb with curl, e.g. make query SQL="SELECT * FROM l1_iot LIMIT 5"
	@# SQL reaches python through the environment (make exports it), so quotes in
	@# string literals such as mission_state = 'tracking' survive intact.
	@SQL="$$SQL" python3 -c 'import json,os; print(json.dumps({"sql": os.environ["SQL"], "format": "json"}))' \
	  | curl -sS -X POST http://localhost:$(HOST_FLEXDB_PORT)/query \
	      -H 'Content-Type: application/json' -d @-
	@echo

.PHONY: pyquery
pyquery: ## Query flexdb from local Python (formatted table), e.g. make pyquery SQL="SELECT * FROM l1_iot LIMIT 5"
	@python3 ./scripts/query_flexdb.py $(if $(SQL),--sql "$(SQL)",)


.PHONY: check-geo
check-geo: ## Decode the live l1_iot GFB dataset with Globe Trotter's own loader (needs node:20 image + GT checkout)
	@docker run --rm -v "$(abspath $(GLOBE_TROTTER_DIR))":/gt:ro -v "$(CURDIR)/data/flexout":/data:ro \
	  -v "$(CURDIR)/scripts":/check:ro node:20-alpine node --import /check/check-geo-register.mjs /check/check-geo.mjs 2>&1 \
	  | grep -vE '^\[StreamingGFBLoader\]|^(pipeline|w=|[0-9]{4}-|\()'

.PHONY: checks
checks: ## Run the data-lifecycle invariants (sql/lifecycle_checks.sql) against FlexDB
	@python3 -c 'import re,json,sys,urllib.request as u; \
	t=re.sub(r"--[^\n]*","",open("sql/lifecycle_checks.sql").read()); \
	[print(json.dumps(json.load(u.urlopen(u.Request("http://localhost:$(HOST_FLEXDB_PORT)/query", \
	  data=json.dumps({"sql":q.strip(),"format":"json"}).encode(), headers={"Content-Type":"application/json"}))).get("rows", "ERR"))) \
	  for q in t.split(";") if q.strip()]'

.PHONY: cache
cache: ## Show flexdb multi-tier cache stats
	@curl -sS http://localhost:$(HOST_FLEXDB_PORT)/cache; echo

.PHONY: pyflex-build
pyflex-build: ## Build the pyflex image (maturin/PyO3 extension)
	$(COMPOSE) build pyflex

.PHONY: pyflex
pyflex: ## Hurricane: read l1_iot directly with pyFlex and analyse it in Polars (works right after make demo)
	$(COMPOSE) run --rm pyflex read_local.py

.PHONY: pyflex-l2
pyflex-l2: ## Hurricane: read the l2_iot sliding windows with pyFlex into Polars (run make jobs first, wait ~5 min)
	@# The L2 manifest appears as soon as the job starts, but the first shard
	@# only lands after the first 5-minute window closes.  Check for at least
	@# one shard file (.shd4, or .shd3 with shard_format: shd3) before spinning up the container.
	@if ! ls data/flexout/l2_iot/*.shd[34] >/dev/null 2>&1; then \
	  echo "✗  No L2 shards yet — the first 5-minute window hasn't closed."; \
	  echo "   Wait a few minutes after 'make jobs' and retry: make pyflex-l2"; \
	  echo "   Tip: 'make shards' shows how many shard files exist so far."; \
	  exit 1; \
	fi
	$(COMPOSE) run --rm pyflex read_l2_local.py

.PHONY: pyflex-db
pyflex-db: ## Hurricane: query FlexDB with pyFlex (Arrow IPC) and analyse the results in Polars
	$(COMPOSE) run --rm pyflex query_flexdb.py

.PHONY: ui-build
ui-build: ## Assemble ui/site (FlexDB query UI + the prebuilt Globe Trotter SPA from dist/) for FlexDB to serve
	@./scripts/build-ui.sh

.PHONY: spa
spa: ## Maintainers: rebuild the prebuilt SPA dist/globe-trotter.html from a Globe Trotter checkout (GT_DIR, default HAWKEYE_GT_DIR)
	@./scripts/build-spa.sh "$(or $(GT_DIR),$(HAWKEYE_GT_DIR))"

.PHONY: ui
ui: ## Open the FlexDB query UI, served by FlexDB at http://localhost:$(HOST_FLEXDB_PORT)/flexdb-query.html
	@$(call open_url,http://localhost:$(HOST_FLEXDB_PORT)/flexdb-query.html)

.PHONY: globe-config
globe-config: ## Generate ui/site/globe.yaml from the data make demo produced (scripts/gen-globe-config.py)
	@python3 scripts/gen-globe-config.py

.PHONY: globe
globe: ui-build globe-config ## Generate the Globe Trotter config from the data, then open it (the prebuilt SPA in dist/)
	@$(call open_url,http://localhost:$(HOST_FLEXDB_PORT)/globe-trotter.html?globeconf=/globe.yaml)

# Open a URL in the default browser, or print it.
define open_url
open "$(1)" 2>/dev/null || xdg-open "$(1)" 2>/dev/null || echo "Open in your browser: $(1)"
endef

.PHONY: console
console: ## Start the Redpanda web console (http://localhost:$(HOST_CONSOLE_PORT))
	$(COMPOSE) --profile console up -d redpanda-console
	@echo "Redpanda Console: http://localhost:$(HOST_CONSOLE_PORT)"

.PHONY: status
status: ## Show service + cluster status
	@$(COMPOSE) ps
	@echo "── cluster health ──"
	@$(COMPOSE) exec -T redpanda rpk cluster health || true
	@echo "── schema registry subjects ──"
	@curl -sS http://localhost:$(HOST_SR_PORT)/subjects || true; echo

.PHONY: logs
logs: ## Tail logs (SVC=redpanda by default)
	$(COMPOSE) logs -f $(or $(SVC),redpanda)

.PHONY: down
down: ## Stop all services (keep volumes/data)
	$(COMPOSE) --profile console --profile sensors --profile full --profile hawkeye --profile skywatch down --remove-orphans

.PHONY: clean
clean: ## Stop and wipe volumes + flex-format output
	$(COMPOSE) --profile console --profile sensors --profile full --profile hawkeye --profile skywatch down -v --remove-orphans
	rm -rf data/flexout/* data/logs/* 2>/dev/null || true
	@touch data/flexout/.gitkeep
	@echo "cleaned."
