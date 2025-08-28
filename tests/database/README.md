# Database Memory Leak Tests

This directory contains comprehensive memory leak detection tests for the database system.

## Overview

The memory leak tests are designed to detect memory leaks in both the Python interface layer and the underlying C database implementation. They use various techniques to stress the system and monitor memory usage patterns.

## Test Files

### 1. `test_memory_leaks.py`
General memory leak detection tests covering:
- Connection memory leaks
- Transaction memory leaks  
- BSON document memory leaks
- Large document memory leaks
- Concurrent operation memory leaks
- Stress test memory leaks
- Long-running memory leaks

### 2. `test_c_memory_leaks.py`
C-level memory leak detection tests specifically targeting:
- malloc/free memory leaks
- BSON document memory leaks
- Connection and transaction memory leaks
- WAL buffer memory leaks
- Table and index memory leaks

## Prerequisites

1. **Database Server**: Ensure the database server is running on `localhost:27017`
2. **Python Dependencies**: Install required packages:
   ```bash
   pip install -r requirements.txt
   ```

## Running the Tests

### Run All Memory Leak Tests
```bash
# General memory leak tests
python test_memory_leaks.py

# C-level memory leak tests  
python test_c_memory_leaks.py
```

### Run Individual Tests
```bash
# Import and run specific tests
python -c "
from test_memory_leaks import test_connection_memory_leaks
test_connection_memory_leaks()
"
```

## How the Tests Work

### Memory Monitoring
Each test uses a `MemoryLeakDetector` class that:
1. Establishes a memory baseline
2. Monitors RSS (Resident Set Size) and VMS (Virtual Memory Size)
3. Forces garbage collection between samples
4. Reports memory changes in real-time

### Test Patterns
Tests follow these patterns to detect leaks:
1. **Baseline Establishment**: Measure initial memory usage
2. **Stress Operations**: Perform intensive database operations
3. **Memory Sampling**: Monitor memory during operations
4. **Cleanup**: Clean up test data and connections
5. **Leak Detection**: Compare final vs. initial memory usage

### Thresholds
- **General Tests**: 5-7 MB threshold for memory increases
- **C-Level Tests**: 2-4 MB threshold for memory increases
- **Connection Tests**: 2-3 MB threshold for memory increases

## What Gets Tested

### Connection Management
- Connection creation/destruction cycles
- Connection pool stress
- Session management
- Transaction handling

### BSON Operations
- Large document creation/deletion
- Complex nested structures
- Field manipulation
- Query parsing stress

### Concurrent Operations
- Multi-threaded insert/read operations
- Mixed operation types
- Race condition scenarios

### Stress Testing
- Rapid create/delete cycles
- Large document handling
- Aggregation pipeline stress
- Index creation stress

## Interpreting Results

### ✅ PASS
- Memory increase is below threshold
- No significant memory leaks detected
- System memory management is working correctly

### ❌ FAIL
- Memory increase exceeds threshold
- Potential memory leak detected
- Review the specific test for details

### 💥 ERROR
- Test encountered an exception
- Check database server status
- Verify network connectivity

## Troubleshooting

### Common Issues

1. **Connection Refused**
   - Ensure database server is running
   - Check port 27017 is accessible

2. **Memory Threshold Too Low**
   - Adjust threshold values in test functions
   - Consider system memory constraints

3. **Test Timeout**
   - Increase timeout values
   - Check system performance

### Debug Mode
Enable verbose output by modifying the test functions to include more detailed logging.

## Performance Considerations

- Tests can be resource-intensive
- Run on a dedicated test machine if possible
- Monitor system resources during testing
- Some tests may take several minutes to complete

## Contributing

When adding new memory leak tests:
1. Follow the existing test structure
2. Use appropriate memory thresholds
3. Include comprehensive cleanup
4. Add clear error reporting
5. Document what the test covers

## Integration

These tests can be integrated into:
- CI/CD pipelines
- Automated testing suites
- Performance monitoring systems
- Development workflows

## References

- [psutil Documentation](https://psutil.readthedocs.io/)
- [PyMongo Documentation](https://pymongo.readthedocs.io/)
- [Memory Leak Detection Best Practices](https://en.wikipedia.org/wiki/Memory_leak)
