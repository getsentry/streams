reset:
	rm -rf sentry_streams/.venv
	cd sentry_streams && cargo clean
.PHONY: reset

install-dev:
	which uv || (curl -LsSf https://astral.sh/uv/0.13.5/install.sh | sh)
	uv sync --project ./sentry_streams
	PROJECT_ROOT=`pwd`/sentry_streams_k8s uv sync --project ./sentry_streams_k8s
.PHONY: install-dev

install-prek-hook:
	./sentry_streams/.venv/bin/prek install --prepare-hooks -f
.PHONY: install-prek-hook

tests-streams:
	./sentry_streams/.venv/bin/pytest -vv sentry_streams/tests
.PHONY: tests-streams

tests-integration:
	./sentry_streams/.venv/bin/pytest -vv sentry_streams/integration_tests
.PHONY: tests-integration

test-rust-streams: tests-rust-streams
.PHONY: test-rust-streams

tests-rust-streams:
	. sentry_streams/.venv/bin/activate && . scripts/rust-envvars && cd ./sentry_streams/ && cargo test
.PHONY: tests-rust-streams


tests-k8s:
	./sentry_streams_k8s/.venv/bin/pytest -vv sentry_streams_k8s/tests
.PHONY: tests-k8s

typecheck:
	. ./sentry_streams/.venv/bin/activate && cd ./sentry_streams/sentry_streams/examples/rust_simple_map_filter/rust_transforms/ && maturin develop
	. ./sentry_streams/.venv/bin/activate && cd ./sentry_streams/tests/rust_test_functions/ && maturin develop
	./sentry_streams/.venv/bin/ty check --project sentry_streams --python sentry_streams/.venv
	./sentry_streams_k8s/.venv/bin/ty check --project sentry_streams_k8s --python sentry_streams_k8s/.venv
	./sentry_streams/.venv/bin/mypy --config-file sentry_streams/mypy.ini --strict sentry_streams/
	./sentry_streams_k8s/.venv/bin/mypy --config-file sentry_streams_k8s/mypy.ini --strict sentry_streams_k8s/sentry_streams_k8s/
.PHONY: typecheck

lint:
	cd sentry_streams && .venv/bin/ruff format --check . && .venv/bin/ruff check .
	cd sentry_streams_k8s && .venv/bin/ruff format --check . && .venv/bin/ruff check .
.PHONY: lint

build-streams:
	cd sentry_streams && uv pip install wheel
	cd sentry_streams && uv pip install build
	cd sentry_streams && .venv/bin/python -m build --wheel
.PHONY: build-streams

build-streams-k8s:
	cd sentry_streams_k8s && uv pip install wheel
	cd sentry_streams_k8s && uv pip install build
	cd sentry_streams_k8s && .venv/bin/python -m build --wheel
.PHONY: build-streams-k8s

docs:
	uv sync --project ./sentry_streams --group docs
	./sentry_streams/.venv/bin/sphinx-build -b html sentry_streams/docs/source/ sentry_streams/docs/build/
.PHONY: docs
