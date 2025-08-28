# AI Database

Lightweight MongoDB-compatible server and test harness with C core and Python tests.

## Features
- C server implementation in `src/`
- Python test suite in `tests/`
- Makefile-based build

## Build
```bash
make
```

Artifacts are placed in `build/` and runnable scripts in `release/bin/`.

## Run tests
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python tests/run_comprehensive_tests.py
```

## Repository layout
- `src/` C sources
- `tests/` Python tests
- `release/` convenience scripts and packaged layout
- `build/` compiled objects (ignored)

## License
MIT — see `LICENSE`.


