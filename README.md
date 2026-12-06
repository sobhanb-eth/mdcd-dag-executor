# dagx: Concurrent DAG Task Executor

Team project for Modeling, Design and Collaborative Development (MDCD, Master's in Artificial Intelligence, IMA5, UFAR / Universite de Toulouse).

`dagx` is a concurrent Directed Acyclic Graph (DAG) task executor built in Python with zero runtime dependencies. Pipelines are defined in Python or YAML, validated for missing dependencies and cycles, executed on a fixed worker pool with failure isolation and memory release, and observed through a single-owner event log, CLI, and local browser interface.

## Repository layout

```text
docs/        REQUIREMENTS.md, DESIGN.md, REFACTORING.md, MDCD_One_Page_Report_Gevorgyan.pdf
src/dagx/    concurrency engine (primitives, graph, scheduler, executor, events) and product (CLI, YAML, HTTP server, built web UI)
studio/      web interface source (compiled into src/dagx/product/web/)
tests/       unit tests, concurrency stress tests, randomized oracle verification harness, and HTTP tests
benchmarks/  throughput, latency, scaling, memory, and fairness benchmarks
examples/    log-analysis pipeline (8 log files) and demo YAML scenarios
ci/          local lint and test runner (check.sh)
Dockerfile   container image for the app and test suite
compose.yaml single-command Docker Compose setup
```

## How to run

### One-command Docker launch (end-to-end web UI + engine)

Ensure Docker Desktop (or the Docker daemon) is running, then run:

```bash
docker compose up --build
```

Open `http://localhost:8000` in your browser. On-demand containerized commands:

```bash
docker compose run --rm tests                                # lint + fast tests
docker compose run --rm dagx run examples/log_analysis.yaml  # CLI pipeline run
docker compose run --rm bench                                # full NFR benchmarks
```

### Local Python setup (no Docker required)

```bash
python -m venv .venv             # once per clone
source .venv/Scripts/activate    # Windows Git Bash (Linux/macOS: source .venv/bin/activate)
pip install -e ".[dev]"          # package + pytest/ruff (no runtime dependencies)
python -m dagx serve             # serves web UI on http://127.0.0.1:8765
bash ci/check.sh                 # ruff lint + fast test suite
bash ci/check.sh --slow          # include stress test suite
bash ci/check.sh --docker        # run checks inside Docker
```

## CLI and web interface

Pipelines are defined in YAML (`examples/log_analysis.yaml` runs the 8-file log analysis pipeline) and node kinds are registered factories (`src/dagx/product/loader.py`).

```bash
python -m dagx validate examples/log_analysis.yaml   # rejects cycles and names the cycle
python -m dagx run examples/log_analysis.yaml        # executes and prints leaf report
python -m dagx run examples/log_analysis.yaml --timeline
python -m dagx serve                                 # local web UI on :8765
python -m dagx timeline <run-id>                     # fetch timeline from running server
python -m dagx cancel <run-id>                       # cancel an active run
```

`src/dagx/product/web/` contains the prebuilt static frontend bundle served directly by `python -m dagx serve`, so Node.js is not required at runtime or inside Docker. Run `pnpm --dir studio run build` only when modifying frontend source files under `studio/`.

## Verification and benchmarks

```bash
python -m tests.harness.run --graphs 100 --seed 42   # 100 random graphs: oracle == 1w == 8w
python -m benchmarks.run_all                         # reproducible NFR measurements
```

## Documentation

- `docs/REQUIREMENTS.md`: functional and non-functional requirements with target numbers, measured results, and test machine specification
- `docs/DESIGN.md`: system views, architecture rationale, execution invariants, lock ownership map, design patterns, and UML diagrams
- `docs/REFACTORING.md`: smell-to-technique refactoring log with commit hashes and test verification
- `docs/MDCD_One_Page_Report_Gevorgyan.pdf`: one-page summary report

## Team

Sobhan Bahrami, Arman Gevorgyan, Metaksya Shahbazyan, Luiza Mkrtchyan.
