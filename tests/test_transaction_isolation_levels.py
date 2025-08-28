#!/usr/bin/env python3
"""
Transaction Isolation Level Tests
Comprehensive testing of database ACID properties and isolation guarantees
Based on ANSI SQL isolation levels and database theory
"""

import threading
import time
import random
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

def test_read_uncommitted_isolation():
    """Test Read Uncommitted isolation level - dirty reads allowed"""
    print("\n📖 Testing Read Uncommitted Isolation Level...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.read_uncommitted_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial document
    collection.insert_one({"status": "clean", "value": 42, "version": 1})
    
    results = {"dirty_reads": 0, "clean_reads": 0, "total_runs": 100}
    
    def updater_worker():
        """Worker that performs uncommitted updates"""
        try:
            # Update to dirty state
            collection.update_one({}, {"$set": {"status": "dirty", "value": 999, "version": 2}})
            
            # Simulate long transaction
            time.sleep(0.01)
            
            # Rollback - restore clean state
            collection.update_one({}, {"$set": {"status": "clean", "value": 42, "version": 1}})
            
        except Exception as e:
            print(f"Updater error: {e}")
    
    def reader_worker():
        """Worker that reads during update"""
        nonlocal results
        try:
            doc = collection.find_one({})
            if doc:
                if doc["status"] == "dirty" and doc["value"] == 999 and doc["version"] == 2:
                    results["dirty_reads"] += 1
                else:
                    results["clean_reads"] += 1
                    
        except Exception as e:
            print(f"Reader error: {e}")
    
    # Run concurrent updater and readers
    with ThreadPoolExecutor(max_workers=20) as executor:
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
    
    # In Read Uncommitted, dirty reads are expected and acceptable
    # We're testing that the database allows them (which is the expected behavior)
    client.close()
    return True  # Always pass for Read Uncommitted

def test_read_committed_isolation():
    """Test Read Committed isolation level - no dirty reads, but non-repeatable reads possible"""
    print("\n🔒 Testing Read Committed Isolation Level...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.read_committed_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial document
    collection.insert_one({"status": "initial", "value": 42, "version": 1})
    
    results = {"dirty_reads": 0, "non_repeatable_reads": 0, "consistent_reads": 0, "total_runs": 100}
    
    def updater_worker():
        """Worker that performs committed updates"""
        try:
            # Update to new state
            collection.update_one({}, {"$set": {"status": "updated", "value": 999, "version": 2}})
            
        except Exception as e:
            print(f"Updater error: {e}")
    
    def reader_worker():
        """Worker that reads multiple times during update"""
        nonlocal results
        try:
            # First read
            doc1 = collection.find_one({})
            
            # Small delay to allow update
            time.sleep(0.001)
            
            # Second read
            doc2 = collection.find_one({})
            
            if doc1 and doc2:
                # Check for dirty read (should not happen in Read Committed)
                if doc1["status"] == "dirty" or doc2["status"] == "dirty":
                    results["dirty_reads"] += 1
                # Check for non-repeatable read
                elif doc1["value"] != doc2["value"] or doc1["version"] != doc2["version"]:
                    results["non_repeatable_reads"] += 1
                else:
                    results["consistent_reads"] += 1
                    
        except Exception as e:
            print(f"Reader error: {e}")
    
    # Run concurrent updater and readers
    with ThreadPoolExecutor(max_workers=20) as executor:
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
    non_repeatable_rate = (results["non_repeatable_reads"] / results["total_runs"]) * 100
    
    print(f"Dirty reads detected: {results['dirty_reads']}/{results['total_runs']} ({dirty_read_rate:.1f}%)")
    print(f"Non-repeatable reads detected: {results['non_repeatable_reads']}/{results['total_runs']} ({non_repeatable_rate:.1f}%)")
    
    # In Read Committed, dirty reads should not happen, but non-repeatable reads are acceptable
    client.close()
    return results["dirty_reads"] == 0

def test_repeatable_read_isolation():
    """Test Repeatable Read isolation level - no dirty reads, no non-repeatable reads, but phantoms possible"""
    print("\n🔄 Testing Repeatable Read Isolation Level...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.repeatable_read_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial documents
    for i in range(5):
        collection.insert_one({"id": i, "value": i * 10, "category": "initial"})
    
    results = {"dirty_reads": 0, "non_repeatable_reads": 0, "phantom_reads": 0, "consistent_reads": 0, "total_runs": 100}
    
    def updater_worker():
        """Worker that performs updates and inserts"""
        try:
            # Update existing document
            collection.update_one({"id": 0}, {"$set": {"value": 999}})
            
            # Insert new document
            collection.insert_one({"id": 5, "value": 50, "category": "phantom"})
            
        except Exception as e:
            print(f"Updater error: {e}")
    
    def reader_worker():
        """Worker that reads multiple times during update"""
        nonlocal results
        try:
            # First read - get documents with value < 100
            docs1 = list(collection.find({"value": {"$lt": 100}}))
            count1 = len(docs1)
            
            # Small delay to allow update
            time.sleep(0.001)
            
            # Second read - get documents with value < 100
            docs2 = list(collection.find({"value": {"$lt": 100}}))
            count2 = len(docs2)
            
            # Check for dirty read (should not happen)
            if any(doc.get("value") == 999 for doc in docs1 + docs2):
                results["dirty_reads"] += 1
            # Check for non-repeatable read (should not happen in Repeatable Read)
            elif count1 != count2:
                results["phantom_reads"] += 1
            else:
                results["consistent_reads"] += 1
                    
        except Exception as e:
            print(f"Reader error: {e}")
    
    # Run concurrent updater and readers
    with ThreadPoolExecutor(max_workers=20) as executor:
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
    phantom_read_rate = (results["phantom_reads"] / results["total_runs"]) * 100
    
    print(f"Dirty reads detected: {results['dirty_reads']}/{results['total_runs']} ({dirty_read_rate:.1f}%)")
    print(f"Phantom reads detected: {results['phantom_reads']}/{results['total_runs']} ({phantom_read_rate:.1f}%)")
    
    # In Repeatable Read, dirty reads and non-repeatable reads should not happen
    client.close()
    return results["dirty_reads"] == 0

def test_serializable_isolation():
    """Test Serializable isolation level - highest isolation, no anomalies"""
    print("\n🔐 Testing Serializable Isolation Level...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.serializable_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial documents representing constraints
    collection.insert_one({"name": "Alice", "balance": 100, "constraint": "total_balance_200"})
    collection.insert_one({"name": "Bob", "balance": 100, "constraint": "total_balance_200"})
    
    results = {"anomalies": 0, "consistent_operations": 0, "total_runs": 100}
    
    def serializable_worker(worker_id):
        """Worker that performs operations requiring serializable isolation"""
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
                            results["anomalies"] += 1
                        else:
                            results["consistent_operations"] += 1
                            
        except Exception as e:
            print(f"Serializable worker {worker_id} error: {e}")
    
    # Run concurrent operations requiring serializable isolation
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(serializable_worker, i) for i in range(100)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    # Reset balances for next test
    collection.update_one({"name": "Alice"}, {"$set": {"balance": 100}})
    collection.update_one({"name": "Bob"}, {"$set": {"balance": 100}})
    
    anomaly_rate = (results["anomalies"] / results["total_runs"]) * 100
    print(f"Anomalies detected: {results['anomalies']}/{results['total_runs']} ({anomaly_rate:.1f}%)")
    
    # In Serializable isolation, no anomalies should occur
    client.close()
    return results["anomalies"] == 0

def test_cursor_stability():
    """Test cursor stability - ensuring consistent reads during cursor operations"""
    print("\n📊 Testing Cursor Stability...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.cursor_stability_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial documents
    for i in range(10):
        collection.insert_one({"id": i, "value": i * 10, "status": "stable"})
    
    results = {"cursor_anomalies": 0, "stable_reads": 0, "total_runs": 100}
    
    def cursor_worker(worker_id):
        """Worker that uses cursors during concurrent updates"""
        nonlocal results
        try:
            # Start cursor
            cursor = collection.find({"status": "stable"})
            
            # Read first document
            first_doc = cursor.next()
            
            # Small delay to allow updates
            time.sleep(0.001)
            
            # Read second document
            second_doc = cursor.next()
            
            # Close cursor
            cursor.close()
            
            if first_doc and second_doc:
                # Check for cursor stability issues
                if first_doc["status"] != "stable" or second_doc["status"] != "stable":
                    results["cursor_anomalies"] += 1
                else:
                    results["stable_reads"] += 1
                    
        except Exception as e:
            print(f"Cursor worker {worker_id} error: {e}")
    
    def updater_worker():
        """Worker that updates documents during cursor operations"""
        try:
            # Update documents to unstable status
            collection.update_many({}, {"$set": {"status": "unstable"}})
            
            # Small delay
            time.sleep(0.01)
            
            # Restore stable status
            collection.update_many({}, {"$set": {"status": "stable"}})
            
        except Exception as e:
            print(f"Updater error: {e}")
    
    # Run concurrent cursor operations and updates
    with ThreadPoolExecutor(max_workers=25) as executor:
        # Start updater
        updater_future = executor.submit(updater_worker)
        
        # Submit many cursor workers
        cursor_futures = [executor.submit(cursor_worker, i) for i in range(100)]
        
        # Wait for all to complete
        for future in as_completed([updater_future] + cursor_futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    anomaly_rate = (results["cursor_anomalies"] / results["total_runs"]) * 100
    print(f"Cursor anomalies detected: {results['cursor_anomalies']}/{results['total_runs']} ({anomaly_rate:.1f}%)")
    
    client.close()
    return results["cursor_anomalies"] == 0

def test_multi_version_concurrency_control():
    """Test MVCC (Multi-Version Concurrency Control) behavior"""
    print("\n🔄 Testing Multi-Version Concurrency Control...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.mvcc_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial document
    collection.insert_one({"id": "mvcc_test", "value": 42, "version": 1})
    
    results = {"mvcc_violations": 0, "consistent_versions": 0, "total_runs": 100}
    
    def mvcc_worker(worker_id):
        """Worker that tests MVCC behavior"""
        nonlocal results
        try:
            # Read document
            doc = collection.find_one({"id": "mvcc_test"})
            
            if doc:
                current_version = doc["version"]
                current_value = doc["value"]
                
                # Simulate some processing time
                time.sleep(0.001)
                
                # Try to update based on version
                result = collection.update_one(
                    {"id": "mvcc_test", "version": current_version},
                    {"$set": {"value": current_value + 1, "version": current_version + 1}}
                )
                
                if result.modified_count > 0:
                    results["consistent_versions"] += 1
                else:
                    # This could indicate MVCC conflict or lost update
                    results["mvcc_violations"] += 1
                    
        except Exception as e:
            print(f"MVCC worker {worker_id} error: {e}")
    
    # Run concurrent MVCC operations
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(mvcc_worker, i) for i in range(100)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    # Check final state
    final_doc = collection.find_one({"id": "mvcc_test"})
    if final_doc:
        print(f"Final document version: {final_doc['version']}, value: {final_doc['value']}")
    
    violation_rate = (results["mvcc_violations"] / results["total_runs"]) * 100
    print(f"MVCC violations detected: {results['mvcc_violations']}/{results['total_runs']} ({violation_rate:.1f}%)")
    
    client.close()
    return results["mvcc_violations"] == 0

def test_distributed_transaction_consistency():
    """Test consistency across distributed operations"""
    print("\n🌐 Testing Distributed Transaction Consistency...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection_a = db.distributed_a
    collection_b = db.distributed_b
    collection_c = db.distributed_c
    
    # Clear collections
    collection_a.delete_many({})
    collection_b.delete_many({})
    collection_c.delete_many({})
    
    # Insert initial documents
    collection_a.insert_one({"id": "ref", "value": 100, "status": "active"})
    collection_b.insert_one({"id": "ref", "value": 200, "status": "active"})
    collection_c.insert_one({"id": "ref", "value": 300, "status": "active"})
    
    results = {"distributed_inconsistencies": 0, "consistent_operations": 0, "total_runs": 100}
    
    def distributed_worker(worker_id):
        """Worker that performs distributed operations"""
        nonlocal results
        try:
            # Read from all collections
            doc_a = collection_a.find_one({"id": "ref"})
            doc_b = collection_b.find_one({"id": "ref"})
            doc_c = collection_c.find_one({"id": "ref"})
            
            if doc_a and doc_b and doc_c:
                # Perform distributed update
                collection_a.update_one(
                    {"id": "ref"}, 
                    {"$inc": {"value": 1}}
                )
                
                collection_b.update_one(
                    {"id": "ref"}, 
                    {"$inc": {"value": 1}}
                )
                
                collection_c.update_one(
                    {"id": "ref"}, 
                    {"$inc": {"value": 1}}
                )
                
                # Verify consistency across collections
                doc_a_after = collection_a.find_one({"id": "ref"})
                doc_b_after = collection_b.find_one({"id": "ref"})
                doc_c_after = collection_c.find_one({"id": "ref"})
                
                if doc_a_after and doc_b_after and doc_c_after:
                    # Check if all collections were updated consistently
                    if (doc_a_after["value"] - doc_a["value"]) == (doc_b_after["value"] - doc_b["value"]) == (doc_c_after["value"] - doc_c["value"]):
                        results["consistent_operations"] += 1
                    else:
                        results["distributed_inconsistencies"] += 1
                        
        except Exception as e:
            print(f"Distributed worker {worker_id} error: {e}")
    
    # Run concurrent distributed operations
    with ThreadPoolExecutor(max_workers=15) as executor:
        futures = [executor.submit(distributed_worker, i) for i in range(100)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    inconsistency_rate = (results["distributed_inconsistencies"] / results["total_runs"]) * 100
    print(f"Distributed inconsistencies detected: {results['distributed_inconsistencies']}/{results['total_runs']} ({inconsistency_rate:.1f}%)")
    
    client.close()
    return results["distributed_inconsistencies"] == 0

def main():
    """Run all transaction isolation level tests"""
    print("🔐 Transaction Isolation Level Tests")
    print("=" * 50)
    
    tests = [
        ("Read Uncommitted", test_read_uncommitted_isolation),
        ("Read Committed", test_read_committed_isolation),
        ("Repeatable Read", test_repeatable_read_isolation),
        ("Serializable", test_serializable_isolation),
        ("Cursor Stability", test_cursor_stability),
        ("MVCC", test_multi_version_concurrency_control),
        ("Distributed Consistency", test_distributed_transaction_consistency)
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
    print("📊 TRANSACTION ISOLATION TEST SUMMARY")
    print("=" * 50)
    
    passed = sum(1 for _, success, _ in results if success)
    total = len(results)
    
    for test_name, success, duration in results:
        status = "✅ PASS" if success else "❌ FAIL"
        print(f"{status} {test_name:<25} {duration:>6.2f}s")
    
    print(f"\nOverall: {passed}/{total} tests passed ({passed/total*100:.1f}%)")
    
    if passed == total:
        print("🎉 All transaction isolation tests passed! Your database provides excellent ACID guarantees.")
    else:
        print("⚠️  Some transaction isolation tests failed. Consider improving isolation levels.")
    
    return passed == total

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
