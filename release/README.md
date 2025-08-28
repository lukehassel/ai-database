# ai-mongodb-server v1.0.0

A custom MongoDB-compatible server implementation with multi-section OP_MSG support.

## Quick Start

```bash
# Start the server
./bin/start_server.sh

# In another terminal, test it
python3 -c "import pymongo; print(pymongo.MongoClient('mongodb://localhost:27017/').admin.command('isMaster'))"

# Stop the server
./bin/stop_server.sh
```

## Directory Structure

- `bin/` - Executables and scripts
- `config/` - Configuration files
- `data/` - Database data files
- `logs/` - Server logs
- `docs/` - Documentation

## Build Information

- Version: 1.0.0
- Built: 2025-08-24 23:22:55
- Git Commit: unknown

