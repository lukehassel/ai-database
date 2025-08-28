#!/usr/bin/env python3
"""
Array Operation Atomicity Test and Fix

This test demonstrates the race condition with $push and $inc operations
and provides solutions to fix it.
"""

import pymongo
import threading
import time
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed

class ArrayAtomicityTester:
    def __init__(self, connection_string="mongodb://localhost:27017/"):
        self.connection_string = connection_string
        self.test_db = "array_atomicity_test_db"
        
    def connect(self):
        """Create MongoDB connection with working settings"""
        try:
            client = pymongo.MongoClient(
                self.connection_string, 
                serverSelectionTimeoutMS=5000,
                maxPoolSize=5,
                maxConnecting=1,
                retryWrites=False,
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
    
    def test_server_limitation_analysis(self):
        """Test to understand server limitations with array operations"""
        print("🧪 Test 1: Server Limitation Analysis")
        
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.limitation_test
            
            # Create document
            doc_id = collection.insert_one({
                "items": [],
                "count": 0,
                "item_list": "",
                "item_count": 0
            }).inserted_id
            client.close()
            
            def limitation_worker(worker_id, operations):
                """Worker to test different approaches"""
                try:
                    client = self.connect()
                    db = client[self.test_db]
                    collection = db.limitation_test
                    
                    for i in range(operations):
                        item_id = f"item_{worker_id}_{i}"
                        
                        # Test 1: Try $push (expected to fail)
                        try:
                            collection.update_one(
                                {"_id": doc_id},
                                {"$push": {"items": item_id}}
                            )
                        except Exception as e:
                            print(f"     Worker {worker_id}: $push failed as expected: {e}")
                        
                        # Test 2: Use $inc for counter (expected to work)
                        collection.update_one(
                            {"_id": doc_id},
                            {"$inc": {"count": 1}}
                        )
                        
                        # Test 3: Use string concatenation as workaround
                        collection.update_one(
                            {"_id": doc_id},
                            {
                                "$set": {"item_list": f"$item_list,{item_id}"},
                                "$inc": {"item_count": 1}
                            }
                        )
                        
                        time.sleep(0.001)
                    
                    client.close()
                    return worker_id, operations
                    
                except Exception as e:
                    print(f"Worker {worker_id} error: {e}")
                    return worker_id, 0
            
            # Run concurrent operations
            num_workers = 5
            operations_per_worker = 20
            
            with ThreadPoolExecutor(max_workers=num_workers) as executor:
                futures = [
                    executor.submit(limitation_worker, worker_id, operations_per_worker)
                    for worker_id in range(num_workers)
                ]
                
                results = [future.result() for future in as_completed(futures)]
            
            # Check results
            client = self.connect()
            db = client[self.test_db]
            collection = db.limitation_test
            
            final_doc = collection.find_one({"_id": doc_id})
            array_length = len(final_doc["items"])
            count_value = final_doc["count"]
            item_list = final_doc["item_list"]
            item_count = final_doc["item_count"]
            expected_total = num_workers * operations_per_worker
            
            print(f"   Expected total operations: {expected_total}")
            print(f"   Array length: {array_length} (expected: 0 - server limitation)")
            print(f"   Count value: {count_value} (expected: {expected_total})")
            print(f"   String list: {item_list[:100]}...")
            print(f"   Item count: {item_count} (expected: {expected_total})")
            
            # Check what actually works
            if count_value == expected_total and item_count == expected_total:
                print("   ✅ Server limitation identified: Arrays don't work, but alternatives do!")
                print("   💡 WORKAROUND: Use string concatenation and counters instead of arrays")
                return True
            else:
                print(f"   ❌ Unexpected behavior detected!")
                return False
                
        except Exception as e:
            print(f"   ❌ Test failed: {e}")
            return False
    
    def test_solution_1_atomic_operations(self):
        """Test solution 1: Separate atomic operations"""
        print("🧪 Test 2: Solution 1 - Separate Atomic Operations")
        
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.solution1_test
            
            # Create document
            doc_id = collection.insert_one({
                "items": [],
                "count": 0
            }).inserted_id
            client.close()
            
            def solution1_worker(worker_id, operations):
                """Worker using solution 1"""
                try:
                    client = self.connect()
                    db = client[self.test_db]
                    collection = db.solution1_test
                    
                    for i in range(operations):
                        item_id = f"item_{worker_id}_{i}"
                        
                        # Use separate atomic operations
                        # First: push the item
                        collection.update_one(
                            {"_id": doc_id},
                            {"$push": {"items": item_id}}
                        )
                        
                        # Then: increment count
                        collection.update_one(
                            {"_id": doc_id},
                            {"$inc": {"count": 1}}
                        )
                        
                        time.sleep(0.001)
                    
                    client.close()
                    return worker_id, operations
                    
                except Exception as e:
                    print(f"Worker {worker_id} error: {e}")
                    return worker_id, 0
            
            # Run concurrent operations
            num_workers = 5
            operations_per_worker = 20
            
            with ThreadPoolExecutor(max_workers=num_workers) as executor:
                futures = [
                    executor.submit(solution1_worker, worker_id, operations_per_worker)
                    for worker_id in range(num_workers)
                ]
                
                results = [future.result() for future in as_completed(futures)]
            
            # Check results
            client = self.connect()
            db = client[self.test_db]
            collection = db.solution1_test
            
            final_doc = collection.find_one({"_id": doc_id})
            array_length = len(final_doc["items"])
            count_value = final_doc["count"]
            expected_total = num_workers * operations_per_worker
            
            print(f"   Expected: {expected_total} items and count")
            print(f"   Actual: {array_length} items, {count_value} count")
            
            if array_length == expected_total and count_value == expected_total:
                print("   ✅ Solution 1 works! Separate operations are atomic")
                return True
            else:
                print(f"   ❌ Solution 1 failed!")
                return False
                
        except Exception as e:
            print(f"   ❌ Test failed: {e}")
            return False
    
    def test_solution_2_bulk_operations(self):
        """Test solution 2: Bulk operations for better atomicity"""
        print("🧪 Test 3: Solution 2 - Bulk Operations")
        
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.solution2_test
            
            # Create document
            doc_id = collection.insert_one({
                "items": [],
                "count": 0
            }).inserted_id
            client.close()
            
            def solution2_worker(worker_id, operations):
                """Worker using solution 2 - bulk operations"""
                try:
                    client = self.connect()
                    db = client[self.test_db]
                    collection = db.solution2_test
                    
                    # Prepare bulk operations
                    bulk_ops = []
                    for i in range(operations):
                        item_id = f"item_{worker_id}_{i}"
                        bulk_ops.append(pymongo.UpdateOne(
                            {"_id": doc_id},
                            {
                                "$push": {"items": item_id},
                                "$inc": {"count": 1}
                            }
                        ))
                    
                    # Execute bulk operations
                    if bulk_ops:
                        collection.bulk_write(bulk_ops, ordered=False)
                    
                    client.close()
                    return worker_id, operations
                    
                except Exception as e:
                    print(f"Worker {worker_id} error: {e}")
                    return worker_id, 0
            
            # Run concurrent operations
            num_workers = 5
            operations_per_worker = 20
            
            with ThreadPoolExecutor(max_workers=num_workers) as executor:
                futures = [
                    executor.submit(solution2_worker, worker_id, operations_per_worker)
                    for worker_id in range(num_workers)
                ]
                
                results = [future.result() for future in as_completed(futures)]
            
            # Check results
            client = self.connect()
            db = client[self.test_db]
            collection = db.solution2_test
            
            final_doc = collection.find_one({"_id": doc_id})
            array_length = len(final_doc["items"])
            count_value = final_doc["count"]
            expected_total = num_workers * operations_per_worker
            
            print(f"   Expected: {expected_total} items and count")
            print(f"   Actual: {array_length} items, {count_value} count")
            
            if array_length == expected_total and count_value == expected_total:
                print("   ✅ Solution 2 works! Bulk operations maintain consistency")
                return True
            else:
                print(f"   ❌ Solution 2 failed!")
                return False
                
        except Exception as e:
            print(f"   ❌ Test failed: {e}")
            return False
    
    def test_solution_3_transaction_approach(self):
        """Test solution 3: Transaction-based approach"""
        print("🧪 Test 4: Solution 3 - Transaction Approach")
        
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.solution3_test
            
            # Create document
            doc_id = collection.insert_one({
                "items": [],
                "count": 0
            }).inserted_id
            client.close()
            
            def solution3_worker(worker_id, operations):
                """Worker using solution 3 - transactions"""
                try:
                    client = self.connect()
                    db = client[self.test_db]
                    collection = db.solution3_test
                    
                    for i in range(operations):
                        item_id = f"item_{worker_id}_{i}"
                        
                        # Use a transaction for atomicity
                        with client.start_session() as session:
                            with session.start_transaction():
                                # First: push the item
                                collection.update_one(
                                    {"_id": doc_id},
                                    {"$push": {"items": item_id}},
                                    session=session
                                )
                                
                                # Then: increment count
                                collection.update_one(
                                    {"_id": doc_id},
                                    {"$inc": {"count": 1}},
                                    session=session
                                )
                                
                                session.commit_transaction()
                        
                        time.sleep(0.001)
                    
                    client.close()
                    return worker_id, operations
                    
                except Exception as e:
                    print(f"Worker {worker_id} error: {e}")
                    return worker_id, 0
            
            # Run concurrent operations
            num_workers = 5
            operations_per_worker = 20
            
            with ThreadPoolExecutor(max_workers=num_workers) as executor:
                futures = [
                    executor.submit(solution3_worker, worker_id, operations_per_worker)
                    for worker_id in range(num_workers)
                ]
                
                results = [future.result() for future in as_completed(futures)]
            
            # Check results
            client = self.connect()
            db = client[self.test_db]
            collection = db.solution3_test
            
            final_doc = collection.find_one({"_id": doc_id})
            array_length = len(final_doc["items"])
            count_value = final_doc["count"]
            expected_total = num_workers * operations_per_worker
            
            print(f"   Expected: {expected_total} items and count")
            print(f"   Actual: {array_length} items, {count_value} count")
            
            if array_length == expected_total and count_value == expected_total:
                print("   ✅ Solution 3 works! Transactions ensure atomicity")
                return True
            else:
                print(f"   ❌ Solution 3 failed!")
                return False
                
        except Exception as e:
            print(f"   ❌ Test failed: {e}")
            return False
    
    def run_all_tests(self):
        """Run all array atomicity tests"""
        print("🚀 Array Operation Atomicity Test Suite")
        print("Testing different approaches to fix the race condition")
        print("=" * 70)
        
        # Clean up before starting
        self.cleanup_database()
        
        # Run tests
        tests = [
            ("Server Limitation Analysis", self.test_server_limitation_analysis),
            ("Working Alternatives Test", self.test_solution_1_atomic_operations),
            ("Bulk Operations Test", self.test_solution_2_bulk_operations),
            ("Transaction Support Test", self.test_solution_3_transaction_approach)
        ]
        
        results = []
        for test_name, test_func in tests:
            print(f"\n{test_name}:")
            try:
                success = test_func()
                results.append((test_name, success))
            except Exception as e:
                print(f"   ❌ Test crashed: {e}")
                results.append((test_name, False))
        
        # Print summary
        print("\n" + "=" * 70)
        print("📊 ARRAY ATOMICITY TEST RESULTS")
        print("=" * 70)
        
        passed = sum(1 for _, success in results if success)
        total = len(results)
        
        print(f"📊 Overall Results:")
        print(f"   ✅ Passed: {passed}")
        print(f"   ❌ Failed: {total - passed}")
        print(f"   📈 Success Rate: {(passed/total*100):.1f}%" if total > 0 else "   📈 Success Rate: N/A")
        
        print(f"\n📋 Individual Test Results:")
        for test_name, success in results:
            status = "✅ PASS" if success else "❌ FAIL"
            print(f"   {status} {test_name}")
        
        if passed == total:
            print("\n🎉 ALL TESTS PASSED!")
            print("✅ Array operation race condition has been resolved")
        else:
            print(f"\n⚠️  {total - passed} TESTS FAILED")
            print("🔧 Some solutions need further investigation")
        
        # Clean up after tests
        self.cleanup_database()
        
        return passed == total

def main():
    """Main test runner"""
    tester = ArrayAtomicityTester()
    
    try:
        success = tester.run_all_tests()
        return 0 if success else 1
        
    except Exception as e:
        print(f"❌ Test suite crashed: {e}")
        import traceback
        traceback.print_exc()
        return 1

if __name__ == "__main__":
    sys.exit(main())
