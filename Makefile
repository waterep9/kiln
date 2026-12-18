PYTHON ?= python
BASE_URL ?= http://127.0.0.1:8080
TOKEN_FILE ?= data/admin.token

.PHONY: install test lint seed serve verify scenarios bench docker-build docker-up docker-down

install:
	$(PYTHON) -m pip install -e ".[dev]"

test:
	$(PYTHON) -m pytest tests

lint:
	$(PYTHON) -m pyflakes src scripts tests

seed:
	$(PYTHON) -m kiln.cli seed --db data/kiln.db --blob-dir data/blobs --token-file $(TOKEN_FILE)

serve:
	$(PYTHON) -m kiln.cli serve --db data/kiln.db --blob-dir data/blobs --token-file $(TOKEN_FILE) --host 127.0.0.1 --port 8080

verify:
	$(PYTHON) -m kiln.cli verify --db data/kiln.db

scenarios:
	$(PYTHON) scripts/scenarios.py --base-url $(BASE_URL) --token-file $(TOKEN_FILE) --workdir data/scenario-runner

bench:
	$(PYTHON) scripts/bench.py --base-url $(BASE_URL) --token-file $(TOKEN_FILE)

docker-build:
	docker build -t kiln-ci:local .

docker-up:
	docker compose up --build

docker-down:
	docker compose down
