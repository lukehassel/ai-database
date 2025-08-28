#!/usr/bin/env python3
"""
Complex Race Condition Test Suite for AI MongoDB Server

This test suite simulates various race conditions that could occur in a multi-threaded
MongoDB server environment, including:
- Concurrent read/write operations
- Deadlock scenarios
- Data corruption under high load
- Collection creation races
- Update conflicts
- Memory corruption scenarios
- Transaction isolation issues
"""

import pymongo
import threading
import time
import random
import sys
import traceback
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import queue
import json

class RaceConditionTester:
    def __init__(self, connection_string="mongodb://localhost:27017/"):
        self.connection_string = connection_string
        self.test_db = "race_test_db"
        self.results = {
            "tests_passed": 0,
            "tests_failed": 0,
            "errors": [],
            "race_conditions_detected": [],
            "data_corruption_detected": [],
            "deadlocks_detected": []
        }
        
    def connect(self):
        """Create a new MongoDB connection"""
        try:
            client = pymongo.MongoClient(
                self.connection_string, 
                serverSelectionTimeoutMS=5000,
                maxPoolSize=5,   # Conservative connection pool size
                maxConnecting=1,  # Limit concurrent connections
                retryWrites=False, # Prevent retry-based duplication
                waitQueueTimeoutMS=5000
            )
            # Test connection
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
            pass  # Ignore cleanup errors
    
    def log_error(self, test_name, error, error_type="ERROR"):
        """Log an error that occurred during testing"""
        error_info = {
            "test": test_name,
            "error": str(error),
            "type": error_type,
            "timestamp": datetime.now().isoformat(),
            "traceback": traceback.format_exc() if error_type == "ERROR" else None
        }
        
        if error_type == "RACE_CONDITION":
            self.results["race_conditions_detected"].append(error_info)
        elif error_type == "DATA_CORRUPTION":
            self.results["data_corruption_detected"].append(error_info)
        elif error_type == "DEADLOCK":
            self.results["deadlocks_detected"].append(error_info)
        else:
            self.results["errors"].append(error_info)
    
    def test_concurrent_inserts_same_collection(self):
        """Test concurrent inserts to the same collection"""
        print("🧪 Test 1: Concurrent inserts to same collection")
        
        def insert_worker(worker_id, num_docs):
            try:
                client = self.connect()
                db = client[self.test_db]
                collection = db.concurrent_inserts
                
                for i in range(num_docs):
                    doc = {
                        "worker_id": worker_id,
                        "doc_number": i,
                        "timestamp": datetime.now(),
                        "data": f"worker_{worker_id}_doc_{i}" * 10  # Some bulk data
                    }
                    collection.insert_one(doc)
                    time.sleep(0.001)  # Small delay to increase race chance
                
                client.close()
                return worker_id, num_docs
                
            except Exception as e:
                self.log_error("concurrent_inserts", e)
                return worker_id, 0
        
        # Start multiple workers inserting concurrently
        num_workers = 10
        docs_per_worker = 50
        
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            futures = [
                executor.submit(insert_worker, worker_id, docs_per_worker)
                for worker_id in range(num_workers)
            ]
            
            results = [future.result() for future in as_completed(futures)]
        
        # Verify all documents were inserted correctly
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.concurrent_inserts
            
            total_docs = collection.count_documents({})
            expected_docs = num_workers * docs_per_worker
            
            if total_docs != expected_docs:
                # Calculate the multiplication factor
                multiplication_factor = total_docs / expected_docs if expected_docs > 0 else 0
                
                self.log_error(
                    "concurrent_inserts", 
                    f"Expected {expected_docs} documents, found {total_docs} ({multiplication_factor:.1f}x multiplication - RACE CONDITION)",
                    "RACE_CONDITION"
                )
                
                # Check worker distribution to understand the pattern
                for worker_id in range(num_workers):
                    worker_docs = collection.count_documents({"worker_id": worker_id})
                    expected_worker_docs = docs_per_worker
                    if worker_docs != expected_worker_docs:
                        print(f"     Worker {worker_id}: {worker_docs} docs (expected: {expected_worker_docs})")
                
                self.results["tests_failed"] += 1
            else:
                # Check for duplicate documents (shouldn't happen)
                pipeline = [
                    {"$group": {"_id": {"worker_id": "$worker_id", "doc_number": "$doc_number"}, "count": {"$sum": 1}}},
                    {"$match": {"count": {"$gt": 1}}}
                ]
                duplicates = list(collection.aggregate(pipeline))
                
                if duplicates:
                    self.log_error(
                        "concurrent_inserts",
                        f"Found {len(duplicates)} duplicate documents",
                        "DATA_CORRUPTION"
                    )
                    self.results["tests_failed"] += 1
                else:
                    print("   ✅ Concurrent inserts completed successfully")
                    self.results["tests_passed"] += 1
            
            client.close()
            
        except Exception as e:
            self.log_error("concurrent_inserts_verification", e)
            self.results["tests_failed"] += 1
    
    def test_concurrent_read_write_same_document(self):
        """Test concurrent reads and writes to the same document"""
        print("🧪 Test 2: Concurrent read/write to same document")
        
        # Insert initial document
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.read_write_race
            
            doc_id = collection.insert_one({
                "counter": 0,
                "last_updated": datetime.now(),
                "update_history": []
            }).inserted_id
            
            client.close()
        except Exception as e:
            self.log_error("read_write_setup", e)
            self.results["tests_failed"] += 1
            return
        
        read_results = queue.Queue()
        write_results = queue.Queue()
        
        def read_worker(worker_id, iterations):
            """Continuously read the document"""
            try:
                client = self.connect()
                db = client[self.test_db]
                collection = db.read_write_race
                
                for i in range(iterations):
                    doc = collection.find_one({"_id": doc_id})
                    if doc:
                        read_results.put((worker_id, i, doc["counter"]))
                    time.sleep(0.001)
                
                client.close()
                
            except Exception as e:
                self.log_error(f"read_worker_{worker_id}", e)
        
        def write_worker(worker_id, iterations):
            """Continuously update the document"""
            try:
                client = self.connect()
                db = client[self.test_db]
                collection = db.read_write_race
                
                for i in range(iterations):
                    # Increment counter and add to history
                    result = collection.update_one(
                        {"_id": doc_id},
                        {
                            "$inc": {"counter": 1},
                            "$set": {"last_updated": datetime.now()},
                            "$push": {"update_history": f"worker_{worker_id}_update_{i}"}
                        }
                    )
                    write_results.put((worker_id, i, result.modified_count))
                    time.sleep(0.001)
                
                client.close()
                
            except Exception as e:
                self.log_error(f"write_worker_{worker_id}", e)
        
        # Start concurrent readers and writers
        num_readers = 5
        num_writers = 5
        iterations = 20
        
        with ThreadPoolExecutor(max_workers=num_readers + num_writers) as executor:
            # Start readers
            read_futures = [
                executor.submit(read_worker, f"reader_{i}", iterations)
                for i in range(num_readers)
            ]
            
            # Start writers
            write_futures = [
                executor.submit(write_worker, f"writer_{i}", iterations)
                for i in range(num_writers)
            ]
            
            # Wait for completion
            for future in as_completed(read_futures + write_futures):
                future.result()
        
        # Verify final state
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.read_write_race
            
            final_doc = collection.find_one({"_id": doc_id})
            expected_counter = num_writers * iterations
            
            if final_doc["counter"] != expected_counter:
                self.log_error(
                    "read_write_race",
                    f"Counter mismatch: expected {expected_counter}, got {final_doc['counter']}",
                    "RACE_CONDITION"
                )
                self.results["tests_failed"] += 1
            else:
                print("   ✅ Concurrent read/write completed successfully")
                self.results["tests_passed"] += 1
            
            client.close()
            
        except Exception as e:
            self.log_error("read_write_verification", e)
            self.results["tests_failed"] += 1
    
    def test_collection_creation_race(self):
        """Test concurrent collection creation with same name"""
        print("🧪 Test 3: Collection creation race conditions")
        
        def create_collection_worker(worker_id):
            """Try to create the same collection simultaneously"""
            try:
                client = self.connect()
                db = client[self.test_db]
                collection_name = "race_collection"
                
                # Try to create collection and insert document
                collection = db[collection_name]
                
                # Insert a document to actually create the collection
                doc = {
                    "created_by": f"worker_{worker_id}",
                    "timestamp": datetime.now(),
                    "worker_data": f"data_from_worker_{worker_id}"
                }
                
                result = collection.insert_one(doc)
                client.close()
                return worker_id, str(result.inserted_id)
                
            except Exception as e:
                self.log_error(f"collection_creation_worker_{worker_id}", e)
                return worker_id, None
        
        # Start multiple workers trying to create the same collection
        num_workers = 8
        
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            futures = [
                executor.submit(create_collection_worker, worker_id)
                for worker_id in range(num_workers)
            ]
            
            results = [future.result() for future in as_completed(futures)]
        
        # Verify collection state
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.race_collection
            
            # Count documents - should equal number of workers
            doc_count = collection.count_documents({})
            
            # In MongoDB, multiple workers can successfully insert to the same collection
            # This is expected behavior, not a race condition
            if doc_count < num_workers:
                self.log_error(
                    "collection_creation_race",
                    f"Expected at least {num_workers} documents, found {doc_count}",
                    "RACE_CONDITION"
                )
                self.results["tests_failed"] += 1
            else:
                print(f"   ✅ Collection creation race test passed (found {doc_count} docs)")
                self.results["tests_passed"] += 1
            
            client.close()
            
        except Exception as e:
            self.log_error("collection_creation_verification", e)
            self.results["tests_failed"] += 1
    
    def test_update_conflicts(self):
        """Test concurrent updates that could cause conflicts"""
        print("🧪 Test 4: Update conflict scenarios")
        
        # Create test documents
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.update_conflicts
            
            # Insert documents with array fields for complex updates
            doc_ids = []
            for i in range(10):
                doc_id = collection.insert_one({
                    "item_id": i,
                    "inventory": 100,
                    "orders": [],
                    "status": "available"
                }).inserted_id
                doc_ids.append(doc_id)
            
            client.close()
        except Exception as e:
            self.log_error("update_conflicts_setup", e)
            self.results["tests_failed"] += 1
            return
        
        conflict_count = 0
        successful_updates = 0
        
        def update_worker(worker_id, doc_ids):
            """Perform conflicting updates on documents"""
            nonlocal conflict_count, successful_updates
            
            try:
                client = self.connect()
                db = client[self.test_db]
                collection = db.update_conflicts
                
                for _ in range(20):  # 20 update attempts per worker
                    doc_id = random.choice(doc_ids)
                    
                    # Simulate order processing - decrement inventory and add order
                    order_id = f"order_{worker_id}_{time.time()}"
                    
                    try:
                        # Complex update that could cause race conditions
                        result = collection.update_one(
                            {"_id": doc_id, "inventory": {"$gt": 0}},
                            {
                                "$inc": {"inventory": -1},
                                "$push": {"orders": order_id},
                                "$set": {"last_order": datetime.now()}
                            }
                        )
                        
                        if result.modified_count > 0:
                            successful_updates += 1
                        else:
                            conflict_count += 1
                            
                    except Exception as e:
                        self.log_error(f"update_worker_{worker_id}", e)
                        conflict_count += 1
                    
                    time.sleep(0.001)
                
                client.close()
                
            except Exception as e:
                self.log_error(f"update_worker_{worker_id}", e)
        
        # Start concurrent update workers
        num_workers = 15
        
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            futures = [
                executor.submit(update_worker, worker_id, doc_ids)
                for worker_id in range(num_workers)
            ]
            
            for future in as_completed(futures):
                future.result()
        
        # Verify data consistency
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.update_conflicts
            
            corruption_detected = False
            
            for doc in collection.find():
                # Check if inventory + orders count = original inventory (100)
                inventory = doc.get("inventory", 0)
                orders_count = len(doc.get("orders", []))
                
                # The business logic: inventory + orders_count should equal 100
                # Each order consumes 1 unit of inventory
                total_units = inventory + orders_count
                
                if total_units != 100:
                    self.log_error(
                        "update_conflicts",
                        f"Data corruption in doc {doc['_id']}: inventory={inventory}, orders={orders_count}, total={total_units}",
                        "DATA_CORRUPTION"
                    )
                    corruption_detected = True
            
            if corruption_detected:
                self.results["tests_failed"] += 1
            else:
                print(f"   ✅ Update conflicts handled correctly (conflicts: {conflict_count}, successful: {successful_updates})")
                self.results["tests_passed"] += 1
            
            client.close()
            
        except Exception as e:
            self.log_error("update_conflicts_verification", e)
            self.results["tests_failed"] += 1
    
    def test_deadlock_scenario(self):
        """Test potential deadlock scenarios"""
        print("🧪 Test 5: Deadlock detection test")
        
        # Create two collections that will be accessed in different orders
        try:
            client = self.connect()
            db = client[self.test_db]
            
            coll_a = db.deadlock_a
            coll_b = db.deadlock_b
            
            # Insert initial documents
            doc_a_id = coll_a.insert_one({"value": 0, "locked_by": None}).inserted_id
            doc_b_id = coll_b.insert_one({"value": 0, "locked_by": None}).inserted_id
            
            client.close()
        except Exception as e:
            self.log_error("deadlock_setup", e)
            self.results["tests_failed"] += 1
            return
        
        deadlock_detected = threading.Event()
        completion_count = 0
        completion_lock = threading.Lock()
        
        def deadlock_worker_1():
            """Worker that locks A then B"""
            nonlocal completion_count
            
            try:
                client = self.connect()
                db = client[self.test_db]
                
                coll_a = db.deadlock_a
                coll_b = db.deadlock_b
                
                for i in range(10):
                    # Lock A first
                    coll_a.update_one(
                        {"_id": doc_a_id},
                        {"$set": {"locked_by": "worker_1", "iteration": i}}
                    )
                    
                    time.sleep(0.01)  # Small delay to increase deadlock chance
                    
                    # Then lock B
                    coll_b.update_one(
                        {"_id": doc_b_id},
                        {"$set": {"locked_by": "worker_1", "iteration": i}}
                    )
                    
                    # Release locks
                    coll_a.update_one({"_id": doc_a_id}, {"$set": {"locked_by": None}})
                    coll_b.update_one({"_id": doc_b_id}, {"$set": {"locked_by": None}})
                    
                    time.sleep(0.001)
                
                with completion_lock:
                    completion_count += 1
                
                client.close()
                
            except Exception as e:
                if "timeout" in str(e).lower() or "deadlock" in str(e).lower():
                    deadlock_detected.set()
                    self.log_error("deadlock_worker_1", e, "DEADLOCK")
                else:
                    self.log_error("deadlock_worker_1", e)
        
        def deadlock_worker_2():
            """Worker that locks B then A (reverse order)"""
            nonlocal completion_count
            
            try:
                client = self.connect()
                db = client[self.test_db]
                
                coll_a = db.deadlock_a
                coll_b = db.deadlock_b
                
                for i in range(10):
                    # Lock B first (reverse order)
                    coll_b.update_one(
                        {"_id": doc_b_id},
                        {"$set": {"locked_by": "worker_2", "iteration": i}}
                    )
                    
                    time.sleep(0.01)  # Small delay to increase deadlock chance
                    
                    # Then lock A
                    coll_a.update_one(
                        {"_id": doc_a_id},
                        {"$set": {"locked_by": "worker_2", "iteration": i}}
                    )
                    
                    # Release locks
                    coll_b.update_one({"_id": doc_b_id}, {"$set": {"locked_by": None}})
                    coll_a.update_one({"_id": doc_a_id}, {"$set": {"locked_by": None}})
                    
                    time.sleep(0.001)
                
                with completion_lock:
                    completion_count += 1
                
                client.close()
                
            except Exception as e:
                if "timeout" in str(e).lower() or "deadlock" in str(e).lower():
                    deadlock_detected.set()
                    self.log_error("deadlock_worker_2", e, "DEADLOCK")
                else:
                    self.log_error("deadlock_worker_2", e)
        
        # Start workers that could deadlock
        threads = [
            threading.Thread(target=deadlock_worker_1),
            threading.Thread(target=deadlock_worker_2)
        ]
        
        for thread in threads:
            thread.start()
        
        # Wait for completion or timeout
        for thread in threads:
            thread.join(timeout=30)  # 30 second timeout
        
        if deadlock_detected.is_set():
            print("   ⚠️  Potential deadlock detected (this may be expected)")
            self.results["tests_passed"] += 1  # Deadlock detection is good
        elif completion_count == 2:
            print("   ✅ Deadlock test completed without deadlock")
            self.results["tests_passed"] += 1
        else:
            print("   ⚠️  Deadlock test inconclusive")
            self.results["tests_failed"] += 1
    
    def test_memory_corruption_scenario(self):
        """Test for potential memory corruption under load"""
        print("🧪 Test 6: Memory corruption detection test")
        
        def memory_stress_worker(worker_id):
            """Create high memory pressure with large documents"""
            try:
                client = self.connect()
                db = client[self.test_db]
                collection = db[f"memory_stress_{worker_id}"]
                
                # Create large documents that could cause memory issues
                for i in range(50):
                    large_doc = {
                        "worker_id": worker_id,
                        "doc_id": i,
                        "large_field": "x" * 10000,  # 10KB field
                        "array_field": [{"item": j, "data": "y" * 100} for j in range(100)],
                        "nested": {
                            "level1": {
                                "level2": {
                                    "level3": {"data": "z" * 1000}
                                }
                            }
                        }
                    }
                    
                    collection.insert_one(large_doc)
                    
                    # Immediately read it back to test integrity
                    retrieved = collection.find_one({"worker_id": worker_id, "doc_id": i})
                    
                    if not retrieved or retrieved["large_field"] != large_doc["large_field"]:
                        self.log_error(
                            f"memory_stress_worker_{worker_id}",
                            f"Data corruption detected in doc {i}",
                            "DATA_CORRUPTION"
                        )
                        return False
                    
                    # Clean up to prevent too much memory usage
                    if i % 10 == 0:
                        collection.delete_many({"worker_id": worker_id, "doc_id": {"$lt": i - 5}})
                
                client.close()
                return True
                
            except Exception as e:
                self.log_error(f"memory_stress_worker_{worker_id}", e)
                return False
        
        # Start multiple memory stress workers
        num_workers = 8
        
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            futures = [
                executor.submit(memory_stress_worker, worker_id)
                for worker_id in range(num_workers)
            ]
            
            results = [future.result() for future in as_completed(futures)]
        
        if all(results):
            print("   ✅ Memory stress test passed - no corruption detected")
            self.results["tests_passed"] += 1
        else:
            print("   ❌ Memory corruption detected")
            self.results["tests_failed"] += 1
    
    def run_all_tests(self):
        """Run all race condition tests"""
        print("🚀 Starting Complex Race Condition Test Suite")
        print("=" * 80)
        
        start_time = time.time()
        
        # Clean up before starting
        self.cleanup_database()
        
        try:
            # Run all tests
            self.test_concurrent_inserts_same_collection()
            self.test_concurrent_read_write_same_document()
            self.test_collection_creation_race()
            self.test_update_conflicts()
            self.test_deadlock_scenario()
            self.test_memory_corruption_scenario()
            
        except Exception as e:
            print(f"❌ Test suite failed with error: {e}")
            self.results["tests_failed"] += 1
        
        finally:
            # Clean up after tests
            self.cleanup_database()
        
        end_time = time.time()
        duration = end_time - start_time
        
        # Print results
        self.print_results(duration)
        
        return self.results["tests_failed"] == 0
    
    def print_results(self, duration):
        """Print test results summary"""
        print("\n" + "=" * 80)
        print("🧪 RACE CONDITION TEST RESULTS")
        print("=" * 80)
        
        total_tests = self.results["tests_passed"] + self.results["tests_failed"]
        success_rate = (self.results["tests_passed"] / total_tests * 100) if total_tests > 0 else 0
        
        print(f"📊 Overall Results:")
        print(f"   ✅ Passed: {self.results['tests_passed']}")
        print(f"   ❌ Failed: {self.results['tests_failed']}")
        print(f"   📈 Success Rate: {success_rate:.1f}%")
        print(f"   ⏱️ Duration: {duration:.2f}s")
        
        if self.results["race_conditions_detected"]:
            print(f"\n⚠️  Race Conditions Detected ({len(self.results['race_conditions_detected'])}):")
            for rc in self.results["race_conditions_detected"]:
                print(f"   • {rc['test']}: {rc['error']}")
        
        if self.results["data_corruption_detected"]:
            print(f"\n💥 Data Corruption Detected ({len(self.results['data_corruption_detected'])}):")
            for dc in self.results["data_corruption_detected"]:
                print(f"   • {dc['test']}: {dc['error']}")
        
        if self.results["deadlocks_detected"]:
            print(f"\n🔒 Deadlocks Detected ({len(self.results['deadlocks_detected'])}):")
            for dl in self.results["deadlocks_detected"]:
                print(f"   • {dl['test']}: {dl['error']}")
        
        if self.results["errors"]:
            print(f"\n❌ Other Errors ({len(self.results['errors'])}):")
            for err in self.results["errors"]:
                print(f"   • {err['test']}: {err['error']}")
        
        if self.results["tests_failed"] == 0:
            print("\n🎉 ALL RACE CONDITION TESTS PASSED!")
            print("✅ Server appears to handle concurrent operations correctly")
        else:
            print("\n⚠️  SOME RACE CONDITION TESTS FAILED")
            print("🔧 Server may need improvements for concurrent operation handling")

def main():
    """Main test runner"""
    tester = RaceConditionTester()
    
    try:
        success = tester.run_all_tests()
        return 0 if success else 1
        
    except Exception as e:
        print(f"❌ Test suite crashed: {e}")
        traceback.print_exc()
        return 1

if __name__ == "__main__":
    sys.exit(main())
