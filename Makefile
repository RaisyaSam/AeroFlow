.PHONY: setup test demo
setup:
	sh scripts/sbt update
test: fixture storage
	sh scripts/sbt test
demo:
	sh scripts/sbt run

.PHONY: jdk17 stage up cluster-test cluster-demo down verify
jdk17:
	sh scripts/jdk17
stage: fixture
	sh scripts/sbt stageCluster
up: stage storage
	docker compose up -d --wait --wait-timeout 150 --force-recreate master worker-a worker-b driver
cluster-test: up
	docker compose exec -T driver bash /opt/cluster test
cluster-demo: up
	docker compose exec -T driver bash /opt/cluster demo
down:
	docker compose down
verify: fixture storage
	sh scripts/sbt clean stageCluster test run
	docker compose up -d --wait --wait-timeout 150 --force-recreate master worker-a worker-b driver
	docker compose exec -T driver bash /opt/cluster test
	docker compose exec -T driver bash /opt/cluster demo

.PHONY: generate
generate:
	sh scripts/sbt "runMain aeroflow.generator.Generate"

.PHONY: fixture analyze benchmark-pairs
fixture:
	@test -f var/generated/v1-small-42-normal-KUL-clean/manifest.txt || SIZE=small SEED=42 SCENARIO=normal HUB=KUL FAULTS=false sh scripts/sbt "runMain aeroflow.generator.Generate"
analyze: fixture
	sh scripts/sbt "runMain aeroflow.Analyze"
benchmark-pairs: fixture
	sh scripts/sbt "runMain aeroflow.PairBenchmark"

.PHONY: ingest transform pipeline fault-check
ingest: fixture
	sh scripts/sbt "runMain aeroflow.lake.Pipeline ingest"
transform pipeline: fixture
	sh scripts/sbt "runMain aeroflow.lake.Pipeline"
fault-check:
	@test -f var/generated/v1-small-42-normal-KUL-faults/manifest.txt || SIZE=small SEED=42 SCENARIO=normal HUB=KUL FAULTS=true sh scripts/sbt "runMain aeroflow.generator.Generate"
	DELIVERY=v1-small-42-normal-KUL-faults sh scripts/sbt "runMain aeroflow.lake.Pipeline expect-held"

.PHONY: validate
var/checks/.ready:
	python3 -m venv var/checks
	var/checks/bin/python -m pip install --disable-pip-version-check --only-binary=:all: duckdb==1.4.4
	touch $@
validate: var/checks/.ready
	var/checks/bin/python scripts/check_lake.py var/lake/batches/*/[0-9a-f]*

.PHONY: storage
storage:
	sh scripts/store

.PHONY: ice-load ice-incremental ice-history ice-travel ice-rollback ice-evolve ice-demo backfill reprocess
ice-load ice-incremental ice-history ice-travel ice-rollback ice-evolve: storage
	sh scripts/sbt "runMain aeroflow.ice.Incremental $(patsubst ice-%,%,$@)"
ice-demo: storage fixture
	sh scripts/sbt "runMain aeroflow.ice.Recovery"
backfill: storage
	@test -n "$(FROM_DATE)" && test -n "$(UNTIL_DATE)"
	sh scripts/sbt "runMain aeroflow.ice.Incremental load"
reprocess: storage
	@test -n "$(DAY)"
	sh scripts/sbt "runMain aeroflow.ice.Incremental load"

.PHONY: ice-validate
ice-validate: storage
	sh scripts/sbt "runMain aeroflow.ice.Reconcile"

.PHONY: ice-restart-check
ice-restart-check: storage fixture
	sh scripts/sbt "runMain aeroflow.ice.Recovery" "runMain aeroflow.ice.RestartCheck"

.PHONY: simulate investigate recover
simulate investigate recover: fixture
	sh scripts/sbt "runMain aeroflow.quality.Incident $@"

.PHONY: benchmark cluster-benchmark
benchmark: storage
	sh scripts/sbt "runMain aeroflow.performance.Benchmark"
cluster-benchmark: up
	sh scripts/cluster-benchmark

.PHONY: ice-check-range ice-compact airflow-setup airflow-test airflow-integration airflow-daily airflow-backfill
ice-check-range: storage
	sh scripts/sbt "runMain aeroflow.ice.Operations check"
ice-compact: storage
	sh scripts/sbt "runMain aeroflow.ice.Operations compact"
airflow-setup: var/checks/.ready
	sh scripts/airflow setup
airflow-test:
	sh scripts/airflow python -m unittest discover -v -s orchestration/tests
airflow-integration: airflow-test
	sh scripts/airflow python orchestration/integration.py
airflow-daily:
	sh scripts/airflow python orchestration/launch.py daily
airflow-backfill:
	sh scripts/airflow python orchestration/launch.py backfill

.PHONY: dashboard dashboard-data dashboard-test dashboard-browser-test dashboard-drill-test
dashboard-data: var/checks/.ready
	@grep -qs '^READY' var/lake/batches/v1-small-42-normal-KUL-clean/*/status || $(MAKE) pipeline DELIVERY=v1-small-42-normal-KUL-clean
dashboard: dashboard-data
	var/checks/bin/python dashboard/server.py
dashboard-test: dashboard-data
	@grep -qs '^HELD' var/lake/batches/v1-small-42-normal-KUL-faults/*/status || $(MAKE) fault-check
	PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=dashboard var/checks/bin/python -m unittest discover -v -s dashboard/tests
var/ui-tools/node_modules/playwright-core/package.json:
	npm install --ignore-scripts --no-fund --no-audit --prefix var/ui-tools playwright-core@1.66.1
dashboard-browser-test: var/ui-tools/node_modules/playwright-core/package.json
	node dashboard/tests/browser.cjs
dashboard-drill-test: var/ui-tools/node_modules/playwright-core/package.json
	DRILL=1 node dashboard/tests/browser.cjs

.PHONY: ci-compile ci-local ci-distributed
ci-compile:
	sh scripts/sbt clean compile Test/compile
ci-local: fixture storage
	sh scripts/sbt test run
ci-distributed: up
	docker compose exec -T driver bash /opt/cluster test
	docker compose exec -T driver bash /opt/cluster demo

.PHONY: ci-data ci-airflow ci-browser ci-integration ci
ci-data: var/checks/.ready
	$(MAKE) pipeline DELIVERY=v1-small-42-normal-KUL-clean
	$(MAKE) fault-check
	var/checks/bin/python data-generator/verify.py var/generated/v1-small-42-normal-KUL-clean var/generated/v1-small-42-normal-KUL-faults
	PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=scripts var/checks/bin/python ci/lake_tests.py
	var/checks/bin/python ci/reports.py
ci-airflow:
	$(MAKE) airflow-setup
	$(MAKE) airflow-integration
	$(MAKE) ice-validate DELIVERY=v1-small-909-normal-KUL-clean
ci-browser: var/ui-tools/node_modules/playwright-core/package.json
	$(MAKE) dashboard-test
	PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=dashboard var/checks/bin/python ci/browser.py
	$(MAKE) validate
ci-integration:
	$(MAKE) ci-data
	$(MAKE) ci-airflow
	$(MAKE) ci-browser
ci:
	bash ci/run.sh

.PHONY: ci-check ci-package
var/ci/tools/.ready: ci/requirements.txt
	python3 -m venv var/ci/tools
	var/ci/tools/bin/python -m pip install --disable-pip-version-check --only-binary=:all: -r ci/requirements.txt
	touch $@
var/ci/web/node_modules/prettier/package.json:
	npm install --ignore-scripts --no-fund --no-audit --prefix var/ci/web prettier@3.10.3
ci-check: var/ci/tools/.ready var/ci/web/node_modules/prettier/package.json
	sh ci/actionlint.sh
	var/ci/tools/bin/ruff check --no-cache ci dashboard data-generator orchestration scripts
	var/ci/tools/bin/ruff format --check --no-cache ci dashboard data-generator orchestration scripts
	var/ci/web/node_modules/.bin/prettier --check --no-semi --single-quote --print-width 108 dashboard/static/app.js dashboard/static/map.js dashboard/static/index.html dashboard/static/style.css dashboard/tests/browser.cjs dashboard/tests/preview.cjs .github/workflows/validate.yml
	PYTHONDONTWRITEBYTECODE=1 var/ci/tools/bin/python -m unittest discover -v -s ci
ci-package:
	python3 ci/package.py
	cd var/ci && shasum -a 256 -c AeroFlow.zip.sha256

.PHONY: clean simulate-failure
clean:
	sh scripts/sbt clean
simulate-failure: simulate

.PHONY: social-preview
social-preview: var/ui-tools/node_modules/playwright-core/package.json
	node dashboard/tests/preview.cjs

# A hosted Linux runner already has Corretto. Avoid simultaneous registry pulls.
.PHONY: ci-runtime
ci-runtime:
	@test "$$(uname -s)" = Linux && test -n "$$JAVA_HOME" && test -x "$$JAVA_HOME/bin/java"
	@test "$$AEROFLOW_SPARK_IMAGE" = aeroflow-spark:ci
	@for delay in 0 10 30; do \
		sleep $$delay; \
		docker build -t "$$AEROFLOW_SPARK_IMAGE" -f infrastructure/spark/Dockerfile "$$JAVA_HOME" && exit 0; \
	done; exit 1
