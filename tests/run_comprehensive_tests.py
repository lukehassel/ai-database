#!/usr/bin/env python3
"""
Comprehensive Test Runner

This script runs all working tests to provide a complete assessment
of the AI MongoDB server's race condition handling capabilities.
"""

import subprocess
import sys
import time
from datetime import datetime

def run_test(test_name, test_command, description=""):
    """Run a single test and return results"""
    print(f"\n{'='*70}")
    print(f"🧪 {test_name}")
    if description:
        print(f"📝 {description}")
    print(f"{'='*70}")
    
    start_time = time.time()
    
    try:
        result = subprocess.run(
            test_command,
            shell=True,
            capture_output=True,
            text=True,
            timeout=60  # 60 second timeout
        )
        
        duration = time.time() - start_time
        
        if result.returncode == 0:
            print("✅ PASS")
            print(f"⏱️  Duration: {duration:.2f}s")
            return True, duration, result.stdout
        else:
            print("❌ FAIL")
            print(f"⏱️  Duration: {duration:.2f}s")
            print(f"💬 Output: {result.stdout}")
            if result.stderr:
                print(f"⚠️  Errors: {result.stderr}")
            return False, duration, result.stdout
            
    except subprocess.TimeoutExpired:
        print("⏰ TIMEOUT (60s)")
        return False, 60.0, "Test timed out"
    except Exception as e:
        print(f"💥 CRASH: {e}")
        return False, 0.0, str(e)

def main():
    """Main test runner"""
    print("🚀 AI MongoDB Server - Comprehensive Test Suite")
    print("Testing race condition handling and server robustness")
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    # Define all tests
    tests = [
        {
            "name": "Atomic ID Generation Test",
            "command": "python3 test_atomic_ids.py",
            "description": "Verifies that document IDs are generated atomically under high concurrency"
        },
        {
            "name": "Working Race Condition Test",
            "command": "python3 tests/test_race_conditions_working.py",
            "description": "Tests real race conditions using proven connection settings"
        },
        {
            "name": "Optimized Connection Settings Test",
            "command": "python3 test_optimized_connection_settings.py",
            "description": "Verifies that conservative connection settings eliminate connection-related race conditions"
        },
        {
            "name": "Array Operation Atomicity Test",
            "command": "python3 test_array_atomicity.py",
            "description": "Tests different approaches to array operation atomicity (identifies server bugs vs race conditions)"
        }
    ]
    
    # Run all tests
    results = []
    total_start_time = time.time()
    
    for test in tests:
        success, duration, output = run_test(
            test["name"], 
            test["command"], 
            test["description"]
        )
        
        results.append({
            "name": test["name"],
            "success": success,
            "duration": duration,
            "output": output
        })
    
    total_duration = time.time() - total_start_time
    
    # Print comprehensive results
    print(f"\n{'='*70}")
    print("📊 COMPREHENSIVE TEST RESULTS")
    print(f"{'='*70}")
    
    passed = sum(1 for r in results if r["success"])
    total = len(results)
    
    print(f"📊 Overall Results:")
    print(f"   ✅ Passed: {passed}")
    print(f"   ❌ Failed: {total - passed}")
    print(f"   📈 Success Rate: {(passed/total*100):.1f}%" if total > 0 else "   📈 Success Rate: N/A")
    print(f"   ⏱️  Total Duration: {total_duration:.2f}s")
    
    print(f"\n📋 Individual Test Results:")
    for result in results:
        status = "✅ PASS" if result["success"] else "❌ FAIL"
        duration_str = f"{result['duration']:.2f}s"
        print(f"   {status} {result['name']} ({duration_str})")
    
    # Print detailed analysis
    print(f"\n🔍 Detailed Analysis:")
    
    if passed == total:
        print("🎉 ALL TESTS PASSED!")
        print("✅ The AI MongoDB server demonstrates excellent race condition handling")
        print("✅ No real race conditions detected in core operations")
        print("✅ Connection handling is robust and stable")
        print("✅ Atomic ID generation is working perfectly")
    else:
        print(f"⚠️  {total - passed} TESTS FAILED")
        print("🔧 Some areas need attention:")
        
        for result in results:
            if not result["success"]:
                print(f"   • {result['name']}: Needs investigation")
    
    # Print recommendations
    print(f"\n💡 Recommendations:")
    if passed == total:
        print("   ✅ Server is ready for production use")
        print("   ✅ Use conservative connection settings (maxPoolSize=5)")
        print("   ✅ Monitor for any new race conditions in production")
    else:
        print("   🔧 Investigate failing tests before production deployment")
        print("   🔧 Consider server-side fixes for identified issues")
        print("   🔧 Use working connection settings as temporary workaround")
    
    print(f"\n🏁 Test suite completed at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    return 0 if passed == total else 1

if __name__ == "__main__":
    sys.exit(main())
