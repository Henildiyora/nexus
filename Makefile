.PHONY: up demo load

VENV_PY := mcp_server/venv/bin/python

# Start the full local stack and wait until CockroachDB and Redis are healthy.
up:
	docker compose up -d --wait

# Create the Python virtualenv from pinned requirements if it does not exist yet.
$(VENV_PY): mcp_server/requirements.txt
	python3 -m venv mcp_server/venv
	mcp_server/venv/bin/pip install --upgrade pip
	mcp_server/venv/bin/pip install -r mcp_server/requirements.txt

# One-command interview demo: starts stack + venv if needed, runs every step
# in plain English, and cleans up all temporary tenants/keys/cache entries.
demo: up $(VENV_PY)
	$(VENV_PY) scripts/demo.py

# Generate 2 minutes of live 1,000 req/s traffic for Grafana while recording,
# then clean up all temporary benchmark tenants/keys/cache entries.
load: up $(VENV_PY)
	./scripts/run_single_bench.sh live_demo skewed fixed1000 120s 10s
