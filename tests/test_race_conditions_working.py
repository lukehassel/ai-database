#!/usr/bin/env python3
"""
Working Race Condition Test Suite

This test suite focuses on REAL race conditions rather than server bugs.
It uses proven connection settings that work with the current server.
"""

import pymongo
import threading
import time
import random
import sys
import traceback
import queue
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

class WorkingRaceConditionTester:
    def __init__(self, connection_string="mongodb://localhost:27017/"):
        self.connection_string = connection_string
        self.test_db = "working_race_test_db"
        self.results = {
            "tests_passed": 0,
            "tests_failed": 0,
            "race_conditions_detected": [],
            "data_integrity_violations": []
        }
        
    def connect(self):
        """Create a MongoDB connection with proven working settings"""
        try:
            client = pymongo.MongoClient(
                self.connection_string, 
                serverSelectionTimeoutMS=5000,
                maxPoolSize=5,        # Conservative pool size
                maxConnecting=1,      # Limit concurrent connections
                retryWrites=False,    # Prevent retry-based duplication
                waitQueueTimeoutMS=5000
            )
            client.admin.command('ping')
            return client
        except Exception as e:
            raise Exception(f"Failed to connect to MongoDB: {e}")
    
    def cleanup_database(self):
        """Clean up test database"""
        try:
            client = self.connect()
            client.drop_database(self.test_db)
            client.close()
        except:
            pass
    
    def test_atomic_counter_race(self):
        """Test if counter increments are atomic under concurrency"""
        print("🧪 Test 1: Atomic Counter Race Condition")
        
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.atomic_counter_test
            
            # Create a single document with counter
            doc_id = collection.insert_one({"counter": 0}).inserted_id
            client.close()
            
            def increment_worker(worker_id, increments):
                """Worker that increments counter"""
                try:
                    client = self.connect()
                    db = client[self.test_db]
                    collection = db.atomic_counter_test
                    
                    for i in range(increments):
                        collection.update_one(
                            {"_id": doc_id},
                            {"$inc": {"counter": 1}}
                        )
                        time.sleep(0.001)  # Small delay
                    
                    client.close()
                    return worker_id, increments
                    
                except Exception as e:
                    print(f"Worker {worker_id} error: {e}")
                    return worker_id, 0
            
            # Run concurrent increments
            num_workers = 10
            increments_per_worker = 50
            
            with ThreadPoolExecutor(max_workers=num_workers) as executor:
                futures = [
                    executor.submit(increment_worker, worker_id, increments_per_worker)
                    for worker_id in range(num_workers)
                ]
                
                results = [future.result() for future in as_completed(futures)]
            
            # Check final counter value
            client = self.connect()
            db = client[self.test_db]
            collection = db.atomic_counter_test
            
            final_doc = collection.find_one({"_id": doc_id})
            final_counter = final_doc["counter"]
            expected_counter = num_workers * increments_per_worker
            
            print(f"   Expected counter: {expected_counter}")
            print(f"   Final counter: {final_counter}")
            
            if final_counter == expected_counter:
                print("   ✅ Counter increments are atomic!")
                self.results["tests_passed"] += 1
                return True
            else:
                print(f"   ❌ Counter race condition detected!")
                self.results["race_conditions_detected"].append({
                    "test": "atomic_counter_race",
                    "expected": expected_counter,
                    "actual": final_counter,
                    "difference": final_counter - expected_counter
                })
                self.results["tests_failed"] += 1
                return False
                
        except Exception as e:
            print(f"   ❌ Test failed: {e}")
            self.results["tests_failed"] += 1
            return False
    
    def test_document_field_race(self):
        """Test if document field updates are atomic"""
        print("🧪 Test 2: Document Field Update Race Condition")
        
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.field_update_test
            
            # Create document with multiple fields
            doc_id = collection.insert_one({
                "field_a": 0,
                "field_b": 0,
                "field_c": 0
            }).inserted_id
            client.close()
            
            def field_updater_worker(worker_id, updates):
                """Worker that updates different fields"""
                try:
                    client = self.connect()
                    db = client[self.test_db]
                    collection = db.field_update_test
                    
                    for i in range(updates):
                        # Update different fields based on worker ID
                        field_name = f"field_{chr(ord('a') + (worker_id % 3))}"
                        collection.update_one(
                            {"_id": doc_id},
                            {"$inc": {field_name: 1}}
                        )
                        time.sleep(0.001)
                    
                    client.close()
                    return worker_id, updates
                    
                except Exception as e:
                    print(f"Worker {worker_id} error: {e}")
                    return worker_id, 0
            
            # Run concurrent field updates
            num_workers = 9  # 3 workers per field
            updates_per_worker = 30
            
            with ThreadPoolExecutor(max_workers=num_workers) as executor:
                futures = [
                    executor.submit(field_updater_worker, worker_id, updates_per_worker)
                    for worker_id in range(num_workers)
                ]
                
                results = [future.result() for future in as_completed(futures)]
            
            # Check final field values
            client = self.connect()
            db = client[self.test_db]
            collection = db.field_update_test
            
            final_doc = collection.find_one({"_id": doc_id})
            field_a = final_doc["field_a"]
            field_b = final_doc["field_b"]
            field_c = final_doc["field_c"]
            
            expected_per_field = 3 * updates_per_worker  # 3 workers per field
            
            print(f"   Field A: {field_a} (expected: {expected_per_field})")
            print(f"   Field B: {field_b} (expected: {expected_per_field})")
            print(f"   Field C: {field_c} (expected: {expected_per_field})")
            
            all_correct = (
                field_a == expected_per_field and
                field_b == expected_per_field and
                field_c == expected_per_field
            )
            
            if all_correct:
                print("   ✅ Field updates are atomic!")
                self.results["tests_passed"] += 1
                return True
            else:
                print(f"   ❌ Field update race condition detected!")
                self.results["race_conditions_detected"].append({
                    "test": "document_field_race",
                    "field_a": {"expected": expected_per_field, "actual": field_a},
                    "field_b": {"expected": expected_per_field, "actual": field_b},
                    "field_c": {"expected": expected_per_field, "actual": field_c}
                })
                self.results["tests_failed"] += 1
                return False
                
        except Exception as e:
            print(f"   ❌ Test failed: {e}")
            self.results["tests_failed"] += 1
            return False
    
    def test_document_consistency_race(self):
        """Test if document consistency is maintained under concurrent updates"""
        print("🧪 Test 3: Document Consistency Race Condition")
        
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.consistency_test
            
            # Create document with multiple fields that should maintain consistency
            doc_id = collection.insert_one({
                "balance": 1000,
                "transactions": 0,
                "last_updated": datetime.now()
            }).inserted_id
            client.close()
            
            def consistency_worker(worker_id, operations):
                """Worker that performs consistency-critical operations"""
                try:
                    client = self.connect()
                    db = client[self.test_db]
                    collection = db.consistency_test
                    
                    for i in range(operations):
                        # Simulate a financial transaction: withdraw $10 and increment transaction count
                        # This should maintain consistency: balance + (transactions * 10) = 1000
                        collection.update_one(
                            {"_id": doc_id, "balance": {"$gte": 10}},  # Only if sufficient balance
                            {
                                "$inc": {"balance": -10, "transactions": 1},
                                "$set": {"last_updated": datetime.now()}
                            }
                        )
                        time.sleep(0.001)  # Small delay to increase race chance
                    
                    client.close()
                    return worker_id, operations
                    
                except Exception as e:
                    print(f"Worker {worker_id} error: {e}")
                    return worker_id, 0
            
            # Run concurrent consistency operations
            num_workers = 5
            operations_per_worker = 20
            
            with ThreadPoolExecutor(max_workers=num_workers) as executor:
                futures = [
                    executor.submit(consistency_worker, worker_id, operations_per_worker)
                    for worker_id in range(num_workers)
                ]
                
                results = [future.result() for future in as_completed(futures)]
            
            # Check final consistency state
            client = self.connect()
            db = client[self.test_db]
            collection = db.consistency_test
            
            final_doc = collection.find_one({"_id": doc_id})
            final_balance = final_doc["balance"]
            final_transactions = final_doc["transactions"]
            
            # Calculate expected values
            total_withdrawn = final_transactions * 10
            expected_balance = 1000 - total_withdrawn
            
            print(f"   Initial balance: $1000")
            print(f"   Final balance: ${final_balance}")
            print(f"   Total transactions: {final_transactions}")
            print(f"   Total withdrawn: ${total_withdrawn}")
            print(f"   Expected balance: ${expected_balance}")
            
            # Check if consistency is maintained
            if final_balance == expected_balance:
                print("   ✅ Document consistency maintained!")
                self.results["tests_passed"] += 1
                return True
            else:
                print(f"   ❌ Document consistency race condition detected!")
                print(f"   💡 Balance and transaction count are inconsistent")
                self.results["race_conditions_detected"].append({
                    "test": "document_consistency_race",
                    "initial_balance": 1000,
                    "final_balance": final_balance,
                    "transactions": final_transactions,
                    "expected_balance": expected_balance,
                    "inconsistency": final_balance - expected_balance
                })
                self.results["tests_failed"] += 1
                return False
                
        except Exception as e:
            print(f"   ❌ Test failed: {e}")
            self.results["tests_failed"] += 1
            return False
    
    def run_working_tests(self):
        """Run all working race condition tests"""
        print("🚀 Working Race Condition Test Suite")
        print("Focusing on REAL race conditions, not server bugs")
        print("=" * 70)
        
        # Clean up before starting
        self.cleanup_database()
        
        # Run tests
        tests = [
            ("Atomic Counter Race", self.test_atomic_counter_race),
            ("Document Field Race", self.test_document_field_race),
            ("Document Consistency Race", self.test_document_consistency_race)
        ]
        
        for test_name, test_func in tests:
            print(f"\n{test_name}:")
            try:
                test_func()
            except Exception as e:
                print(f"   ❌ Test crashed: {e}")
                self.results["tests_failed"] += 1
        
        # Print results
        print("\n" + "=" * 70)
        print("📊 WORKING RACE CONDITION TEST RESULTS")
        print("=" * 70)
        
        passed = self.results["tests_passed"]
        failed = self.results["tests_failed"]
        total = passed + failed
        
        print(f"📊 Overall Results:")
        print(f"   ✅ Passed: {passed}")
        print(f"   ❌ Failed: {failed}")
        print(f"   📈 Success Rate: {(passed/total*100):.1f}%" if total > 0 else "   📈 Success Rate: N/A")
        
        if self.results["race_conditions_detected"]:
            print(f"\n⚠️  Race Conditions Detected ({len(self.results['race_conditions_detected'])}):")
            for rc in self.results["race_conditions_detected"]:
                print(f"   • {rc['test']}: {rc}")
        
        if passed == total:
            print("\n🎉 ALL TESTS PASSED!")
            print("✅ No real race conditions detected in core operations")
        else:
            print(f"\n⚠️  {failed} TESTS FAILED")
            print("🔧 Real race conditions found that need fixing")
        
        # Clean up after tests
        self.cleanup_database()
        
        return passed == total

def main():
    """Main test runner"""
    tester = WorkingRaceConditionTester()
    
    try:
        success = tester.run_working_tests()
        return 0 if success else 1
        
    except Exception as e:
        print(f"❌ Test suite crashed: {e}")
        traceback.print_exc()
        return 1

if __name__ == "__main__":
    sys.exit(main())
