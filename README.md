# AI Database

Lightweight MongoDB-compatible server and test harness with C core and Python tests.

## Features
- C server implementation in `src/`
- Python test suite in `tests/`
- Makefile-based build

## Build & test (single command)
```bash
./run.sh
```

This script:
- creates a venv and installs dependencies
- builds the server with `make release`
- starts the server
- runs all tests under `tests/`

## Repository layout
- `src/` C sources
- `tests/` Python tests
- `release/` packaged layout (binaries in `release/bin/`)
- `build/` compiled objects (ignored)

## License
MIT — see `LICENSE`.


