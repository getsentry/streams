reset:
	rm -rf sentry_streams/.venv
	cd sentry_streams && cargo clean
.PHONY: reset

install-dev:
	which uv || (curl -LsSf https://astral.sh/uv/0.13.5/install.sh | sh)
	uv sync --locked --project ./sentry_streams
	PROJECT_ROOT=`pwd`/sentry_streams_k8s uv sync --locked --project ./sentry_streams_k8s
.PHONY: install-dev

install-prek-hook:
	uv run --locked --project sentry_streams prek install --prepare-hooks -f
.PHONY: install-prek-hook

tests-streams:
	uv run --locked --project sentry_streams pytest -vv sentry_streams/tests
.PHONY: tests-streams

tests-integration:
	uv run --locked --project sentry_streams pytest -vv sentry_streams/integration_tests
.PHONY: tests-integration

test-rust-streams: tests-rust-streams
.PHONY: test-rust-streams

tests-rust-streams:
	. sentry_streams/.venv/bin/activate && . scripts/rust-envvars && cd ./sentry_streams/ && cargo test
.PHONY: tests-rust-streams


tests-k8s:
	uv run --locked --project sentry_streams_k8s pytest -vv sentry_streams_k8s/tests
.PHONY: tests-k8s

typecheck:
	cd ./sentry_streams/sentry_streams/examples/rust_simple_map_filter/rust_transforms/ && uv run --locked --project $(CURDIR)/sentry_streams maturin develop
	cd ./sentry_streams/tests/rust_test_functions/ && uv run --locked --project $(CURDIR)/sentry_streams maturin develop
	uv run --locked --project sentry_streams ty check --project sentry_streams --python sentry_streams/.venv
	uv run --locked --project sentry_streams_k8s ty check --project sentry_streams_k8s --python sentry_streams_k8s/.venv
	uv run --locked --project sentry_streams mypy --config-file sentry_streams/mypy.ini --strict sentry_streams/
	uv run --locked --project sentry_streams_k8s mypy --config-file sentry_streams_k8s/mypy.ini --strict sentry_streams_k8s/sentry_streams_k8s/
.PHONY: typecheck

lint:
	cd sentry_streams && uv run --locked ruff format --check . && uv run --locked ruff check .
	cd sentry_streams_k8s && uv run --locked ruff format --check . && uv run --locked ruff check .
.PHONY: lint

build-streams:
	cd sentry_streams && uv build --wheel
.PHONY: build-streams

build-streams-k8s:
	cd sentry_streams_k8s && uv build --wheel
.PHONY: build-streams-k8s

docs:
	uv sync --locked --project ./sentry_streams --group docs
	uv run --locked --project sentry_streams --group docs sphinx-build -b html sentry_streams/docs/source/ sentry_streams/docs/build/
.PHONY: docs
