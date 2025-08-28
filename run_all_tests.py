#!/usr/bin/env python3
"""
Comprehensive Test Runner for MongoDB-Compatible Database
=======================================================

This script runs all tests in the tests folder and provides detailed results.
It also manages the MongoDB server lifecycle for testing.
"""

import os
import sys
import time
import subprocess
import signal
import json
from datetime import datetime
from pathlib import Path

class TestRunner:
    def __init__(self):
        self.tests_dir = Path("tests")
        self.server_process = None
        self.test_results = {}
        self.start_time = None
        self.end_time = None
        
    def start_server(self):
        """Start the MongoDB server"""
        print("🚀 Starting MongoDB server...")
        try:
            # Kill any existing server processes
            subprocess.run(['killall', 'mongodb_server'], 
                         capture_output=True, check=False)
            subprocess.run(['pkill', '-f', 'mongodb_server'], 
                         capture_output=True, check=False)
            
            # Kill any processes using port 27017
            subprocess.run(['bash', '-c', 'lsof -ti:27017 | xargs kill -9 2>/dev/null || true'], 
                         capture_output=True, check=False)
            time.sleep(3)
            
            # Build the server first
            build_result = subprocess.run(['make', 'clean'], capture_output=True)
            if build_result.returncode != 0:
                print("⚠️ Warning: make clean failed")
                
            build_result = subprocess.run(['make'], capture_output=True)
            if build_result.returncode != 0:
                print("❌ Failed to build server")
                print(f"Build error: {build_result.stderr.decode()}")
                return False
            
            # Start server in background with proper logging
            self.server_log = open('test_server.log', 'w')
            self.server_process = subprocess.Popen(
                ['./release/bin/mongodb_server'],
                stdout=self.server_log,
                stderr=subprocess.STDOUT,
                preexec_fn=os.setsid  # Create new process group
            )
            
            # Wait for server to be ready with retries
            print("⏳ Waiting for server to be ready...")
            max_retries = 10
            retry_count = 0
            
            while retry_count < max_retries:
                time.sleep(2)
                retry_count += 1
                
                # Check if server is running
                if self.server_process.poll() is not None:
                    print("❌ Server process died during startup")
                    return False
                
                # Test connection
                try:
                    test_connection = subprocess.run([
                        'python3', '-c',
                        'from pymongo import MongoClient; '
                        'client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000); '
                        'client.admin.command("ping"); '
                        'print("Server connection successful")'
                    ], capture_output=True, timeout=15)
                    
                    if test_connection.returncode == 0:
                        print(f"✅ MongoDB server started and ready for connections (attempt {retry_count})")
                        return True
                    else:
                        print(f"⏳ Server not ready yet (attempt {retry_count}/{max_retries})")
                        if retry_count < max_retries:
                            continue
                        else:
                            print("❌ Server started but not accepting connections after all retries")
                            print(f"Connection test failed: {test_connection.stderr.decode()}")
                            return False
                        
                except subprocess.TimeoutExpired:
                    print(f"⏳ Server connection test timed out (attempt {retry_count}/{max_retries})")
                    if retry_count < max_retries:
                        continue
                    else:
                        print("❌ Server connection test timed out after all retries")
                        return False
            else:
                print("❌ Failed to start MongoDB server")
                return False
                
        except Exception as e:
            print(f"❌ Error starting server: {e}")
            import traceback
            traceback.print_exc()
            return False
    
    def stop_server(self):
        """Stop the MongoDB server"""
        print("🛑 Stopping MongoDB server...")
        try:
            # Stop the specific process if we have it
            if self.server_process:
                try:
                    # Send SIGTERM to the process group
                    os.killpg(os.getpgid(self.server_process.pid), signal.SIGTERM)
                    
                    # Wait for graceful shutdown
                    try:
                        self.server_process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        # Force kill if still running
                        os.killpg(os.getpgid(self.server_process.pid), signal.SIGKILL)
                        self.server_process.wait(timeout=2)
                        
                except (ProcessLookupError, OSError):
                    # Process already dead
                    pass
            
            # Kill any remaining mongodb_server processes
            subprocess.run(['killall', 'mongodb_server'], 
                         capture_output=True, check=False)
            subprocess.run(['pkill', '-f', 'mongodb_server'], 
                         capture_output=True, check=False)
            
            # Kill any processes using port 27017
            subprocess.run(['bash', '-c', 'lsof -ti:27017 | xargs kill -9 2>/dev/null || true'], 
                         capture_output=True, check=False)
            
            # Clean up the log file handle
            try:
                if hasattr(self, 'server_log') and self.server_log:
                    self.server_log.close()
            except:
                pass
                
            time.sleep(2)
            print("✅ MongoDB server stopped")
            
        except Exception as e:
            print(f"⚠️ Error stopping server: {e}")
    
    def get_test_files(self):
        """Get all Python test files recursively from tests folder and subfolders"""
        test_files = []
        if self.tests_dir.exists():
            # Recursively search for all Python files in tests directory and subdirectories
            for file_path in self.tests_dir.rglob("*.py"):
                if file_path.name != "__init__.py":
                    test_files.append(file_path)
        return sorted(test_files)
    
    def run_single_test(self, test_file):
        """Run a single test file"""
        print(f"\n{'='*80}")
        # Show relative path from tests directory for better organization
        relative_path = test_file.relative_to(self.tests_dir)
        print(f"🧪 Running: {relative_path}")
        print(f"{'='*80}")
        
        start_time = time.time()
        
        try:
            # Run the test
            result = subprocess.run(
                [sys.executable, str(test_file)],
                capture_output=True,
                text=True,
                timeout=120  # 2 minute timeout per test
            )
            
            end_time = time.time()
            duration = end_time - start_time
            
            # Parse test results
            success = result.returncode == 0
            output = result.stdout
            error = result.stderr
            
            # Extract test summary if available
            summary = self.extract_test_summary(output)
            
            # Store results using relative path as key
            self.test_results[str(relative_path)] = {
                'success': success,
                'duration': duration,
                'return_code': result.returncode,
                'output': output,
                'error': error,
                'summary': summary
            }
            
            # Display results
            relative_path = test_file.relative_to(self.tests_dir)
            if success:
                print(f"✅ {relative_path} - PASSED ({duration:.2f}s)")
                if summary:
                    print(f"   📊 {summary}")
            else:
                print(f"❌ {relative_path} - FAILED ({duration:.2f}s)")
                if error:
                    print(f"   🔍 Error: {error.strip()}")
            
            return success
            
        except subprocess.TimeoutExpired:
            relative_path = test_file.relative_to(self.tests_dir)
            print(f"⏰ {relative_path} - TIMEOUT (exceeded 2 minutes)")
            self.test_results[str(relative_path)] = {
                'success': False,
                'duration': 120,
                'return_code': -1,
                'output': '',
                'error': 'Test timed out after 2 minutes',
                'summary': 'TIMEOUT'
            }
            return False
            
        except Exception as e:
            relative_path = test_file.relative_to(self.tests_dir)
            print(f"💥 {relative_path} - ERROR: {e}")
            self.test_results[str(relative_path)] = {
                'success': False,
                'duration': 0,
                'return_code': -1,
                'output': '',
                'error': str(e),
                'summary': 'ERROR'
            }
            return False
    
    def extract_test_summary(self, output):
        """Extract test summary from output"""
        lines = output.split('\n')
        for line in lines:
            if 'Overall:' in line and 'tests passed' in line:
                return line.strip()
            elif 'Overall:' in line:
                return line.strip()
        return None
    
    def run_all_tests(self):
        """Run all tests"""
        print("🧪 MongoDB-Compatible Database - Comprehensive Test Suite")
        print("=" * 80)
        
        self.start_time = time.time()
        
        # Start server
        if not self.start_server():
            print("❌ Cannot run tests without server")
            return False
        
        # Get test files
        test_files = self.get_test_files()
        if not test_files:
            print("❌ No test files found in tests/ directory")
            return False
        
        print(f"\n📋 Found {len(test_files)} test files:")
        for test_file in test_files:
            # Show relative path from tests directory for better organization
            relative_path = test_file.relative_to(self.tests_dir)
            print(f"   • {relative_path}")
        
        # Run tests
        print(f"\n🚀 Starting test execution...")
        passed_tests = 0
        total_tests = len(test_files)
        
        for test_file in test_files:
            if self.run_single_test(test_file):
                passed_tests += 1
            
            # Small delay between tests to ensure server stability
            time.sleep(1)
        
        self.end_time = time.time()
        total_duration = self.end_time - self.start_time
        
        # Generate comprehensive report
        self.generate_report(passed_tests, total_tests, total_duration)
        
        return passed_tests == total_tests
    
    def generate_report(self, passed_tests, total_tests, total_duration):
        """Generate comprehensive test report"""
        print(f"\n{'='*80}")
        print("📊 COMPREHENSIVE TEST RESULTS SUMMARY")
        print(f"{'='*80}")
        
        # Overall statistics
        print(f"   🎯 Overall Results:")
        print(f"      ✅ Passed: {passed_tests}")
        print(f"      ❌ Failed: {total_tests - passed_tests}")
        print(f"      📊 Total: {total_tests}")
        print(f"      📈 Success Rate: {(passed_tests/total_tests)*100:.1f}%")
        print(f"      ⏱️ Total Duration: {total_duration:.2f}s")
        
        # Individual test results
        print(f"\n   📋 Individual Test Results:")
        for test_name, result in self.test_results.items():
            status = "✅ PASS" if result['success'] else "❌ FAIL"
            duration = f"{result['duration']:.2f}s"
            summary = result['summary'] or "No summary"
            
            print(f"      {status} {test_name} ({duration})")
            if not result['success'] and result['error']:
                print(f"         🔍 Error: {result['error'][:100]}...")
        
        # Performance analysis
        print(f"\n   ⚡ Performance Analysis:")
        if self.test_results:
            avg_duration = sum(r['duration'] for r in self.test_results.values()) / len(self.test_results)
            fastest_test = min(self.test_results.items(), key=lambda x: x[1]['duration'])
            slowest_test = max(self.test_results.items(), key=lambda x: x[1]['duration'])
            
            print(f"      📊 Average Duration: {avg_duration:.2f}s")
            print(f"      🚀 Fastest Test: {fastest_test[0]} ({fastest_test[1]['duration']:.2f}s)")
            print(f"      🐌 Slowest Test: {slowest_test[0]} ({slowest_test[1]['duration']:.2f}s)")
        
        # Final verdict
        print(f"\n   🏆 Final Verdict:")
        if passed_tests == total_tests:
            print(f"      🎉 ALL TESTS PASSED! The database is fully functional!")
        elif passed_tests > total_tests * 0.8:
            print(f"      🟡 MOST TESTS PASSED! Minor issues detected.")
        else:
            print(f"      🔴 MANY TESTS FAILED! Significant issues detected.")
        
        # Save detailed results to file
        self.save_detailed_results()
    
    def save_detailed_results(self):
        """Save detailed test results to file"""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        results_file = f"test_results_{timestamp}.json"
        
        detailed_results = {
            'timestamp': datetime.now().isoformat(),
            'summary': {
                'total_tests': len(self.test_results),
                'passed_tests': sum(1 for r in self.test_results.values() if r['success']),
                'failed_tests': sum(1 for r in self.test_results.values() if not r['success']),
                'total_duration': self.end_time - self.start_time if self.end_time else 0
            },
            'test_results': self.test_results
        }
        
        try:
            with open(results_file, 'w') as f:
                json.dump(detailed_results, f, indent=2)
            print(f"\n   💾 Detailed results saved to: {results_file}")
        except Exception as e:
            print(f"\n   ⚠️ Could not save detailed results: {e}")
    
    def cleanup(self):
        """Cleanup resources"""
        self.stop_server()
        
        # Remove temporary files
        temp_files = ['test_results_*.json']
        for pattern in temp_files:
            try:
                subprocess.run(['rm', '-f'] + list(Path('.').glob(pattern)), 
                             capture_output=True)
            except:
                pass

def main():
    """Main function"""
    runner = TestRunner()
    
    try:
        # Run all tests
        success = runner.run_all_tests()
        
        # Exit with appropriate code
        sys.exit(0 if success else 1)
        
    except KeyboardInterrupt:
        print("\n\n🛑 Test execution interrupted by user")
        sys.exit(1)
        
    except Exception as e:
        print(f"\n💥 Unexpected error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
        
    finally:
        runner.cleanup()

if __name__ == "__main__":
    main()
