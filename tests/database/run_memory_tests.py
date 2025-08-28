#!/usr/bin/env python3
"""
Memory Leak Test Runner
=======================

This script provides a convenient way to run memory leak tests with various options.
"""

import sys
import argparse
import time
from datetime import datetime

def run_general_memory_tests():
    """Run the general memory leak test suite"""
    try:
        from test_memory_leaks import run_all_memory_leak_tests
        print("🚀 Starting General Memory Leak Tests...")
        return run_all_memory_leak_tests()
    except ImportError as e:
        print(f"❌ Failed to import general memory leak tests: {e}")
        return False
    except Exception as e:
        print(f"💥 Error running general memory leak tests: {e}")
        return False

def run_c_memory_tests():
    """Run the C-level memory leak test suite"""
    try:
        from test_c_memory_leaks import run_all_c_memory_tests
        print("🚀 Starting C-Level Memory Leak Tests...")
        return run_all_c_memory_tests()
    except ImportError as e:
        print(f"❌ Failed to import C-level memory leak tests: {e}")
        return False
    except Exception as e:
        print(f"💥 Error running C-level memory leak tests: {e}")
        return False

def run_individual_test(test_name):
    """Run a specific individual test"""
    try:
        if test_name.startswith("general_"):
            from test_memory_leaks import (
                test_connection_memory_leaks,
                test_transaction_memory_leaks,
                test_bson_document_memory_leaks,
                test_concurrent_memory_leaks,
                test_stress_memory_leaks,
                test_long_running_memory_leaks
            )
            
            tests = {
                "general_connection": test_connection_memory_leaks,
                "general_transaction": test_transaction_memory_leaks,
                "general_bson": test_bson_document_memory_leaks,
                "general_concurrent": test_concurrent_memory_leaks,
                "general_stress": test_stress_memory_leaks,
                "general_long_running": test_long_running_memory_leaks
            }
            
        elif test_name.startswith("c_"):
            from test_c_memory_leaks import (
                test_malloc_free_cycles,
                test_bson_memory_management,
                test_connection_memory_management,
                test_wal_buffer_memory,
                test_table_index_memory
            )
            
            tests = {
                "c_malloc_free": test_malloc_free_cycles,
                "c_bson": test_bson_memory_management,
                "c_connection": test_connection_memory_management,
                "c_wal": test_wal_buffer_memory,
                "c_table_index": test_table_index_memory
            }
        else:
            print(f"❌ Unknown test name: {test_name}")
            return False
        
        if test_name not in tests:
            print(f"❌ Test '{test_name}' not found")
            print(f"Available tests: {list(tests.keys())}")
            return False
        
        print(f"🧪 Running individual test: {test_name}")
        return tests[test_name]()
        
    except ImportError as e:
        print(f"❌ Failed to import test modules: {e}")
        return False
    except Exception as e:
        print(f"💥 Error running individual test: {e}")
        return False

def list_available_tests():
    """List all available tests"""
    print("📋 Available Memory Leak Tests:")
    print("\n🔍 General Memory Leak Tests:")
    print("  general_connection     - Connection memory leaks")
    print("  general_transaction    - Transaction memory leaks")
    print("  general_bson          - BSON document memory leaks")
    print("  general_concurrent    - Concurrent operation memory leaks")
    print("  general_stress        - Stress test memory leaks")
    print("  general_long_running  - Long-running memory leaks")
    
    print("\n🔧 C-Level Memory Leak Tests:")
    print("  c_malloc_free         - Malloc/free memory leaks")
    print("  c_bson               - BSON memory management")
    print("  c_connection         - Connection memory management")
    print("  c_wal                - WAL buffer memory")
    print("  c_table_index        - Table and index memory")
    
    print("\n📦 Test Suites:")
    print("  general              - Run all general memory leak tests")
    print("  c                    - Run all C-level memory leak tests")
    print("  all                  - Run all memory leak tests")

def main():
    """Main test runner function"""
    parser = argparse.ArgumentParser(
        description="Memory Leak Test Runner",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python run_memory_tests.py --all                    # Run all tests
  python run_memory_tests.py --general               # Run general tests only
  python run_memory_tests.py --c                     # Run C-level tests only
  python run_memory_tests.py --test general_connection  # Run specific test
  python run_memory_tests.py --list                  # List available tests
        """
    )
    
    parser.add_argument(
        "--all", 
        action="store_true",
        help="Run all memory leak tests"
    )
    
    parser.add_argument(
        "--general", 
        action="store_true",
        help="Run general memory leak tests only"
    )
    
    parser.add_argument(
        "--c", 
        action="store_true",
        help="Run C-level memory leak tests only"
    )
    
    parser.add_argument(
        "--test", 
        type=str,
        help="Run a specific individual test"
    )
    
    parser.add_argument(
        "--list", 
        action="store_true",
        help="List all available tests"
    )
    
    parser.add_argument(
        "--verbose", 
        action="store_true",
        help="Enable verbose output"
    )
    
    args = parser.parse_args()
    
    # Show help if no arguments provided
    if len(sys.argv) == 1:
        parser.print_help()
        return
    
    print("🧪 Memory Leak Test Runner")
    print("=" * 50)
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print()
    
    # List available tests
    if args.list:
        list_available_tests()
        return
    
    # Run specific test
    if args.test:
        success = run_individual_test(args.test)
        sys.exit(0 if success else 1)
    
    # Run test suites
    results = []
    
    if args.all or args.general:
        print("🔍 Running General Memory Leak Tests...")
        start_time = time.time()
        result = run_general_memory_tests()
        end_time = time.time()
        results.append(("General Memory Leak Tests", result, end_time - start_time))
    
    if args.all or args.c:
        print("\n🔧 Running C-Level Memory Leak Tests...")
        start_time = time.time()
        result = run_c_memory_tests()
        end_time = time.time()
        results.append(("C-Level Memory Leak Tests", result, end_time - start_time))
    
    # Summary
    if results:
        print("\n" + "=" * 60)
        print("📊 MEMORY LEAK TEST RUNNER SUMMARY")
        print("=" * 60)
        
        total_passed = 0
        total_tests = len(results)
        
        for test_suite, result, duration in results:
            status = "✅ PASS" if result else "❌ FAIL"
            print(f"{test_suite}: {status} ({duration:.2f}s)")
            if result:
                total_passed += 1
        
        print(f"\nOverall Result: {total_passed}/{total_tests} test suites passed")
        
        if total_passed == total_tests:
            print("🎉 All memory leak test suites passed!")
            sys.exit(0)
        else:
            print("⚠️  Some memory leak test suites failed.")
            sys.exit(1)
    else:
        print("❌ No tests were run. Use --help for usage information.")
        sys.exit(1)

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n⏹️  Memory leak tests interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"\n💥 Unexpected error in memory leak test runner: {e}")
        sys.exit(1)
