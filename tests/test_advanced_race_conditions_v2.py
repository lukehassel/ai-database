#!/usr/bin/env python3
"""
Advanced Race Condition Tests v2.0
Comprehensive testing of concurrent operations, transaction isolation, and edge cases
Based on database testing best practices and ACID properties
"""

import threading
import time
import random
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pymongo import MongoClient
from pymongo.errors import PyMongoError
import sys

def create_client():
    """Create MongoDB client with proper error handling"""
    try:
        client = MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=5000)
        client.admin.command('ping')
        return client
    except Exception as e:
        print(f"Failed to connect to MongoDB: {e}")
        return None

def test_phantom_read_race():
    """Test for phantom read race condition - new documents appearing during range scan"""
    print("\n🔍 Testing Phantom Read Race Condition...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.phantom_read_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial documents
    for i in range(5):
        collection.insert_one({"value": i, "category": "initial"})
    
    results = {"phantom_reads": 0, "consistent_reads": 0, "total_runs": 100}
    
    def reader_worker():
        """Worker that reads a range of documents"""
        nonlocal results
        try:
            # Read documents with value < 10
            docs = list(collection.find({"value": {"$lt": 10}}))
            count = len(docs)
            
            # If we see more than 5 docs, we have a phantom read
            if count > 5:
                results["phantom_reads"] += 1
            else:
                results["consistent_reads"] += 1
                
        except Exception as e:
            print(f"Reader error: {e}")
    
    def inserter_worker():
        """Worker that inserts new documents during reads"""
        try:
            # Insert documents that should be visible to range queries
            for i in range(5, 10):
                collection.insert_one({"value": i, "category": "phantom"})
                time.sleep(0.001)  # Small delay to increase race condition probability
        except Exception as e:
            print(f"Inserter error: {e}")
    
    # Run concurrent readers and inserters
    with ThreadPoolExecutor(max_workers=20) as executor:
        # Submit reader tasks
        reader_futures = [executor.submit(reader_worker) for _ in range(50)]
        
        # Submit inserter tasks
        inserter_futures = [executor.submit(inserter_worker) for _ in range(10)]
        
        # Wait for all to complete
        for future in as_completed(reader_futures + inserter_futures):
            try:
                future.result()
            except Exception as e:
                print(f"Worker error: {e}")
    
    phantom_rate = (results["phantom_reads"] / results["total_runs"]) * 100
    print(f"Phantom reads detected: {results['phantom_reads']}/{results['total_runs']} ({phantom_rate:.1f}%)")
    
    client.close()
    return results["phantom_reads"] == 0

def test_write_skew_race():
    """Test for write skew race condition - two transactions reading same data, writing different data"""
    print("\n⚖️ Testing Write Skew Race Condition...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.write_skew_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial documents representing constraints
    collection.insert_one({"name": "Alice", "balance": 100, "constraint": "total_balance_200"})
    collection.insert_one({"name": "Bob", "balance": 100, "constraint": "total_balance_200"})
    
    results = {"write_skews": 0, "consistent_writes": 0, "total_runs": 50}
    
    def transfer_worker(worker_id):
        """Worker that transfers money between accounts"""
        nonlocal results
        try:
            # Read both accounts
            alice = collection.find_one({"name": "Alice"})
            bob = collection.find_one({"name": "Bob"})
            
            if alice and bob:
                total_balance = alice["balance"] + bob["balance"]
                
                # Check constraint: total balance should not exceed 200
                if total_balance <= 200:
                    # Transfer 50 from Alice to Bob
                    collection.update_one(
                        {"name": "Alice"}, 
                        {"$inc": {"balance": -50}}
                    )
                    collection.update_one(
                        {"name": "Bob"}, 
                        {"$inc": {"balance": 50}}
                    )
                    
                    # Verify constraint still holds
                    alice_after = collection.find_one({"name": "Alice"})
                    bob_after = collection.find_one({"name": "Bob"})
                    
                    if alice_after and bob_after:
                        final_total = alice_after["balance"] + bob_after["balance"]
                        if final_total > 200:
                            results["write_skews"] += 1
                        else:
                            results["consistent_writes"] += 1
                            
        except Exception as e:
            print(f"Transfer worker {worker_id} error: {e}")
    
    # Run concurrent transfer operations
    with ThreadPoolExecutor(max_workers=15) as executor:
        futures = [executor.submit(transfer_worker, i) for i in range(50)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    # Reset balances for next test
    collection.update_one({"name": "Alice"}, {"$set": {"balance": 100}})
    collection.update_one({"name": "Bob"}, {"$set": {"balance": 100}})
    
    write_skew_rate = (results["write_skews"] / results["total_runs"]) * 100
    print(f"Write skews detected: {results['write_skews']}/{results['total_runs']} ({write_skew_rate:.1f}%)")
    
    client.close()
    return results["write_skews"] == 0

def test_lost_update_race():
    """Test for lost update race condition - updates overwriting each other"""
    print("\n💾 Testing Lost Update Race Condition...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.lost_update_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial document
    collection.insert_one({"counter": 0, "updates": 0})
    
    results = {"lost_updates": 0, "consistent_updates": 0, "total_runs": 100}
    
    def increment_worker(worker_id):
        """Worker that increments a counter"""
        nonlocal results
        try:
            # Read current value
            doc = collection.find_one({})
            if doc:
                current_value = doc["counter"]
                current_updates = doc["updates"]
                
                # Simulate some processing time
                time.sleep(0.001)
                
                # Update counter and increment update count
                result = collection.update_one(
                    {}, 
                    {
                        "$set": {
                            "counter": current_value + 1,
                            "updates": current_updates + 1
                        }
                    }
                )
                
                if result.modified_count > 0:
                    results["consistent_updates"] += 1
                else:
                    results["lost_updates"] += 1
                    
        except Exception as e:
            print(f"Increment worker {worker_id} error: {e}")
    
    # Run concurrent increment operations
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(increment_worker, i) for i in range(100)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    # Check final state
    final_doc = collection.find_one({})
    if final_doc:
        expected_counter = 100
        actual_counter = final_doc["counter"]
        
        if actual_counter < expected_counter:
            lost_count = expected_counter - actual_counter
            results["lost_updates"] += lost_count
            results["consistent_updates"] -= lost_count
    
    lost_update_rate = (results["lost_updates"] / results["total_runs"]) * 100
    print(f"Lost updates detected: {results['lost_updates']}/{results['total_runs']} ({lost_update_rate:.1f}%)")
    print(f"Final counter value: {final_doc['counter'] if final_doc else 'N/A'} (expected: 100)")
    
    client.close()
    return results["lost_updates"] == 0

def test_dirty_read_race():
    """Test for dirty read race condition - reading uncommitted data"""
    print("\n👁️ Testing Dirty Read Race Condition...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.dirty_read_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial document
    collection.insert_one({"status": "clean", "value": 42})
    
    results = {"dirty_reads": 0, "clean_reads": 0, "total_runs": 100}
    
    def updater_worker():
        """Worker that updates document status"""
        try:
            # Update to dirty status
            collection.update_one({}, {"$set": {"status": "dirty", "value": 999}})
            
            # Simulate long transaction
            time.sleep(0.01)
            
            # Rollback - restore clean status
            collection.update_one({}, {"$set": {"status": "clean", "value": 42}})
            
        except Exception as e:
            print(f"Updater error: {e}")
    
    def reader_worker():
        """Worker that reads document during update"""
        nonlocal results
        try:
            doc = collection.find_one({})
            if doc:
                if doc["status"] == "dirty" and doc["value"] == 999:
                    results["dirty_reads"] += 1
                else:
                    results["clean_reads"] += 1
                    
        except Exception as e:
            print(f"Reader error: {e}")
    
    # Run concurrent updater and readers
    with ThreadPoolExecutor(max_workers=25) as executor:
        # Start updater
        updater_future = executor.submit(updater_worker)
        
        # Submit many readers during the update
        reader_futures = [executor.submit(reader_worker) for _ in range(100)]
        
        # Wait for all to complete
        for future in as_completed([updater_future] + reader_futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    dirty_read_rate = (results["dirty_reads"] / results["total_runs"]) * 100
    print(f"Dirty reads detected: {results['dirty_reads']}/{results['total_runs']} ({dirty_read_rate:.1f}%)")
    
    client.close()
    return results["dirty_reads"] == 0

def test_deadlock_detection():
    """Test for deadlock detection and resolution"""
    print("\n🔒 Testing Deadlock Detection and Resolution...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.deadlock_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert documents for deadlock scenario
    collection.insert_one({"id": "A", "value": 1})
    collection.insert_one({"id": "B", "value": 2})
    
    results = {"deadlocks": 0, "successful_operations": 0, "total_runs": 50}
    
    def deadlock_worker_a():
        """Worker A: tries to update A then B"""
        nonlocal results
        try:
            # Update document A
            collection.update_one({"id": "A"}, {"$inc": {"value": 1}})
            
            # Small delay to increase deadlock probability
            time.sleep(0.001)
            
            # Try to update document B
            result = collection.update_one({"id": "B"}, {"$inc": {"value": 1}})
            
            if result.modified_count > 0:
                results["successful_operations"] += 1
                
        except Exception as e:
            if "deadlock" in str(e).lower() or "timeout" in str(e).lower():
                results["deadlocks"] += 1
            print(f"Worker A error: {e}")
    
    def deadlock_worker_b():
        """Worker B: tries to update B then A (opposite order)"""
        nonlocal results
        try:
            # Update document B
            collection.update_one({"id": "B"}, {"$inc": {"value": 1}})
            
            # Small delay to increase deadlock probability
            time.sleep(0.001)
            
            # Try to update document A
            result = collection.update_one({"id": "A"}, {"$inc": {"value": 1}})
            
            if result.modified_count > 0:
                results["successful_operations"] += 1
                
        except Exception as e:
            if "deadlock" in str(e).lower() or "timeout" in str(e).lower():
                results["deadlocks"] += 1
            print(f"Worker B error: {e}")
    
    # Run concurrent deadlock-prone operations
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = []
        
        # Submit workers in pairs to create deadlock scenarios
        for i in range(25):
            futures.append(executor.submit(deadlock_worker_a))
            futures.append(executor.submit(deadlock_worker_b))
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    deadlock_rate = (results["deadlocks"] / results["total_runs"]) * 100
    print(f"Deadlocks detected: {results['deadlocks']}/{results['total_runs']} ({deadlock_rate:.1f}%)")
    print(f"Successful operations: {results['successful_operations']}")
    
    client.close()
    return results["deadlocks"] == 0

def test_cross_collection_race():
    """Test for race conditions across multiple collections"""
    print("\n🔄 Testing Cross-Collection Race Conditions...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection_a = db.cross_collection_a
    collection_b = db.cross_collection_b
    
    # Clear collections
    collection_a.delete_many({})
    collection_b.delete_many({})
    
    # Insert initial documents
    collection_a.insert_one({"id": "ref", "value": 100, "collection": "A"})
    collection_b.insert_one({"id": "ref", "value": 200, "collection": "B"})
    
    results = {"cross_races": 0, "consistent_operations": 0, "total_runs": 100}
    
    def cross_collection_worker(worker_id):
        """Worker that operates on both collections"""
        nonlocal results
        try:
            # Read from collection A
            doc_a = collection_a.find_one({"id": "ref"})
            
            # Read from collection B
            doc_b = collection_b.find_one({"id": "ref"})
            
            if doc_a and doc_b:
                # Update both collections atomically (should be consistent)
                collection_a.update_one(
                    {"id": "ref"}, 
                    {"$inc": {"value": 1}}
                )
                
                collection_b.update_one(
                    {"id": "ref"}, 
                    {"$inc": {"value": 1}}
                )
                
                # Verify consistency
                doc_a_after = collection_a.find_one({"id": "ref"})
                doc_b_after = collection_b.find_one({"id": "ref"})
                
                if doc_a_after and doc_b_after:
                    # Check if both collections were updated consistently
                    if (doc_a_after["value"] - doc_a["value"]) == (doc_b_after["value"] - doc_b["value"]):
                        results["consistent_operations"] += 1
                    else:
                        results["cross_races"] += 1
                        
        except Exception as e:
            print(f"Cross-collection worker {worker_id} error: {e}")
    
    # Run concurrent cross-collection operations
    with ThreadPoolExecutor(max_workers=15) as executor:
        futures = [executor.submit(cross_collection_worker, i) for i in range(100)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    cross_race_rate = (results["cross_races"] / results["total_runs"]) * 100
    print(f"Cross-collection races detected: {results['cross_races']}/{results['total_runs']} ({cross_race_rate:.1f}%)")
    
    client.close()
    return results["cross_races"] == 0

def test_high_frequency_race():
    """Test for race conditions under extremely high frequency operations"""
    print("\n⚡ Testing High-Frequency Race Conditions...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.high_frequency_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial document
    collection.insert_one({"counter": 0, "operations": []})
    
    results = {"race_conditions": 0, "successful_operations": 0, "total_runs": 1000}
    
    def high_frequency_worker(worker_id):
        """Worker that performs high-frequency operations"""
        nonlocal results
        try:
            for i in range(10):  # 10 operations per worker
                # Read-modify-write operation
                doc = collection.find_one({})
                if doc:
                    current_counter = doc["counter"]
                    current_ops = doc.get("operations", [])
                    
                    # Add operation record
                    new_ops = current_ops + [f"worker_{worker_id}_op_{i}"]
                    
                    # Update atomically
                    result = collection.update_one(
                        {}, 
                        {
                            "$set": {
                                "counter": current_counter + 1,
                                "operations": new_ops
                            }
                        }
                    )
                    
                    if result.modified_count > 0:
                        results["successful_operations"] += 1
                    else:
                        results["race_conditions"] += 1
                        
                # Minimal delay to increase race condition probability
                time.sleep(0.0001)
                
        except Exception as e:
            print(f"High-frequency worker {worker_id} error: {e}")
    
    # Run many high-frequency workers
    with ThreadPoolExecutor(max_workers=100) as executor:
        futures = [executor.submit(high_frequency_worker, i) for i in range(100)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    # Check final state
    final_doc = collection.find_one({})
    if final_doc:
        expected_counter = 1000  # 100 workers * 10 operations
        actual_counter = final_doc["counter"]
        
        if actual_counter < expected_counter:
            missing_ops = expected_counter - actual_counter
            results["race_conditions"] += missing_ops
            results["successful_operations"] -= missing_ops
    
    race_rate = (results["race_conditions"] / results["total_runs"]) * 100
    print(f"Race conditions detected: {results['race_conditions']}/{results['total_runs']} ({race_rate:.1f}%)")
    print(f"Final counter value: {final_doc['counter'] if final_doc else 'N/A'} (expected: 1000)")
    
    client.close()
    return results["race_conditions"] == 0

def main():
    """Run all advanced race condition tests"""
    print("🚀 Advanced Race Condition Tests v2.0")
    print("=" * 50)
    
    tests = [
        ("Phantom Read Race", test_phantom_read_race),
        ("Write Skew Race", test_write_skew_race),
        ("Lost Update Race", test_lost_update_race),
        ("Dirty Read Race", test_dirty_read_race),
        ("Deadlock Detection", test_deadlock_detection),
        ("Cross-Collection Race", test_cross_collection_race),
        ("High-Frequency Race", test_high_frequency_race)
    ]
    
    results = []
    
    for test_name, test_func in tests:
        try:
            print(f"\n🧪 Running: {test_name}")
            start_time = time.time()
            
            success = test_func()
            
            end_time = time.time()
            duration = end_time - start_time
            
            status = "✅ PASS" if success else "❌ FAIL"
            print(f"{status} - {test_name} completed in {duration:.2f}s")
            
            results.append((test_name, success, duration))
            
        except Exception as e:
            print(f"❌ ERROR - {test_name} failed with exception: {e}")
            results.append((test_name, False, 0))
    
    # Summary
    print("\n" + "=" * 50)
    print("📊 TEST SUMMARY")
    print("=" * 50)
    
    passed = sum(1 for _, success, _ in results if success)
    total = len(results)
    
    for test_name, success, duration in results:
        status = "✅ PASS" if success else "❌ FAIL"
        print(f"{status} {test_name:<25} {duration:>6.2f}s")
    
    print(f"\nOverall: {passed}/{total} tests passed ({passed/total*100:.1f}%)")
    
    if passed == total:
        print("🎉 All race condition tests passed! Your database has excellent concurrency control.")
    else:
        print("⚠️  Some race condition tests failed. Consider improving transaction isolation.")
    
    return passed == total

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
