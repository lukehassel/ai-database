#!/usr/bin/env python3
"""
Edge Case Race Condition Tests
Comprehensive testing of unusual concurrency scenarios, stress testing, and boundary conditions
Based on real-world database failure patterns and edge cases
"""

import threading
import time
import random
import uuid
import gc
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

def test_memory_pressure_race():
    """Test race conditions under memory pressure and garbage collection"""
    print("\n💾 Testing Memory Pressure Race Conditions...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.memory_pressure_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial documents
    for i in range(100):
        collection.insert_one({
            "id": i, 
            "value": i * 10, 
            "large_field": "x" * 1000,  # Large string to consume memory
            "status": "active"
        })
    
    results = {"memory_races": 0, "stable_operations": 0, "total_runs": 200}
    
    def memory_pressure_worker(worker_id):
        """Worker that creates memory pressure"""
        nonlocal results
        try:
            # Create large objects to trigger garbage collection
            large_objects = []
            for i in range(100):
                large_objects.append("x" * 1000)
            
            # Perform database operations during memory pressure
            for i in range(5):
                # Read operation
                doc = collection.find_one({"id": random.randint(0, 99)})
                
                # Update operation
                if doc:
                    collection.update_one(
                        {"id": doc["id"]}, 
                        {"$inc": {"value": 1}}
                    )
                
                # Force garbage collection occasionally
                if random.random() < 0.1:
                    gc.collect()
                
                # Small delay
                time.sleep(0.001)
            
            # Clean up large objects
            del large_objects
            
            results["stable_operations"] += 1
                    
        except Exception as e:
            if "memory" in str(e).lower() or "out of memory" in str(e).lower():
                results["memory_races"] += 1
            print(f"Memory pressure worker {worker_id} error: {e}")
    
    # Run many memory pressure workers
    with ThreadPoolExecutor(max_workers=50) as executor:
        futures = [executor.submit(memory_pressure_worker, i) for i in range(200)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    # Force final garbage collection
    gc.collect()
    
    race_rate = (results["memory_races"] / results["total_runs"]) * 100
    print(f"Memory pressure races detected: {results['memory_races']}/{results['total_runs']} ({race_rate:.1f}%)")
    
    client.close()
    return results["memory_races"] == 0

def test_connection_pool_race():
    """Test race conditions in connection pool management"""
    print("\n🔌 Testing Connection Pool Race Conditions...")
    
    clients = []
    results = {"connection_races": 0, "stable_connections": 0, "total_runs": 100}
    
    def connection_worker(worker_id):
        """Worker that creates and destroys connections rapidly"""
        nonlocal results
        try:
            # Create new client
            client = MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=5000)
            clients.append(client)
            
            # Perform operation
            db = client.test_database
            collection = db.connection_test
            
            # Insert document
            result = collection.insert_one({"worker": worker_id, "timestamp": time.time()})
            
            if result.inserted_id:
                results["stable_connections"] += 1
            else:
                results["connection_races"] += 1
                
        except Exception as e:
            if "connection" in str(e).lower() or "pool" in str(e).lower():
                results["connection_races"] += 1
            print(f"Connection worker {worker_id} error: {e}")
    
    # Run many connection workers
    with ThreadPoolExecutor(max_workers=30) as executor:
        futures = [executor.submit(connection_worker, i) for i in range(100)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    # Clean up clients
    for client in clients:
        try:
            client.close()
        except:
            pass
    
    race_rate = (results["connection_races"] / results["total_runs"]) * 100
    print(f"Connection pool races detected: {results['connection_races']}/{results['total_runs']} ({race_rate:.1f}%)")
    
    return results["connection_races"] == 0

def test_large_document_race():
    """Test race conditions with very large documents"""
    print("\n📄 Testing Large Document Race Conditions...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.large_document_test
    
    # Clear collection
    collection.delete_many({})
    
    # Create very large document
    large_document = {
        "id": "large_doc",
        "value": 42,
        "large_array": [i for i in range(10000)],  # Large array
        "large_string": "x" * 100000,  # 100KB string
        "nested_objects": {
            "level1": {
                "level2": {
                    "level3": {
                        "data": "x" * 10000
                    }
                }
            }
        }
    }
    
    results = {"large_doc_races": 0, "stable_operations": 0, "total_runs": 100}
    
    def large_doc_worker(worker_id):
        """Worker that operates on large documents"""
        nonlocal results
        try:
            # Insert large document
            result = collection.insert_one(large_document.copy())
            
            if result.inserted_id:
                # Update large document
                update_result = collection.update_one(
                    {"id": "large_doc"}, 
                    {"$inc": {"value": 1}}
                )
                
                if update_result.modified_count > 0:
                    # Read large document
                    doc = collection.find_one({"id": "large_doc"})
                    
                    if doc and doc["value"] > 42:
                        results["stable_operations"] += 1
                    else:
                        results["large_doc_races"] += 1
                else:
                    results["large_doc_races"] += 1
            else:
                results["large_doc_races"] += 1
                    
        except Exception as e:
            if "large" in str(e).lower() or "size" in str(e).lower():
                results["large_doc_races"] += 1
            print(f"Large document worker {worker_id} error: {e}")
    
    # Run many large document workers
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(large_doc_worker, i) for i in range(100)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    race_rate = (results["large_doc_races"] / results["total_runs"]) * 100
    print(f"Large document races detected: {results['large_doc_races']}/{results['total_runs']} ({race_rate:.1f}%)")
    
    client.close()
    return results["large_doc_races"] == 0

def test_nested_transaction_race():
    """Test race conditions in nested transaction-like operations"""
    print("\n🔄 Testing Nested Transaction Race Conditions...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.nested_transaction_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial documents
    collection.insert_one({"id": "parent", "value": 100, "children": []})
    collection.insert_one({"id": "child1", "value": 50, "parent": "parent"})
    collection.insert_one({"id": "child2", "value": 50, "parent": "parent"})
    
    results = {"nested_races": 0, "consistent_operations": 0, "total_runs": 100}
    
    def nested_transaction_worker(worker_id):
        """Worker that performs nested transaction-like operations"""
        nonlocal results
        try:
            # Read parent
            parent = collection.find_one({"id": "parent"})
            
            if parent:
                # Read children
                children = list(collection.find({"parent": "parent"}))
                
                if len(children) == 2:
                    total_children_value = sum(child["value"] for child in children)
                    
                    # Check constraint: parent value should equal sum of children
                    if parent["value"] == total_children_value:
                        # Perform nested update
                        # Update child1
                        collection.update_one(
                            {"id": "child1"}, 
                            {"$inc": {"value": 10}}
                        )
                        
                        # Update child2
                        collection.update_one(
                            {"id": "child2"}, 
                            {"$inc": {"value": -10}}
                        )
                        
                        # Update parent to maintain constraint
                        collection.update_one(
                            {"id": "parent"}, 
                            {"$set": {"value": parent["value"]}}
                        )
                        
                        # Verify constraint still holds
                        parent_after = collection.find_one({"id": "parent"})
                        children_after = list(collection.find({"parent": "parent"}))
                        
                        if parent_after and len(children_after) == 2:
                            total_after = sum(child["value"] for child in children_after)
                            if parent_after["value"] == total_after:
                                results["consistent_operations"] += 1
                            else:
                                results["nested_races"] += 1
                        else:
                            results["nested_races"] += 1
                    else:
                        results["nested_races"] += 1
                else:
                    results["nested_races"] += 1
            else:
                results["nested_races"] += 1
                    
        except Exception as e:
            print(f"Nested transaction worker {worker_id} error: {e}")
    
    # Run many nested transaction workers
    with ThreadPoolExecutor(max_workers=25) as executor:
        futures = [executor.submit(nested_transaction_worker, i) for i in range(100)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    race_rate = (results["nested_races"] / results["total_runs"]) * 100
    print(f"Nested transaction races detected: {results['nested_races']}/{results['total_runs']} ({race_rate:.1f}%)")
    
    client.close()
    return results["nested_races"] == 0

def test_cascade_delete_race():
    """Test race conditions in cascade delete operations"""
    print("\n🗑️ Testing Cascade Delete Race Conditions...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.cascade_delete_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert hierarchical documents
    collection.insert_one({"id": "root", "type": "root", "value": 100})
    collection.insert_one({"id": "child1", "type": "child", "parent": "root", "value": 50})
    collection.insert_one({"id": "child2", "type": "child", "parent": "root", "value": 50})
    collection.insert_one({"id": "grandchild1", "type": "grandchild", "parent": "child1", "value": 25})
    collection.insert_one({"id": "grandchild2", "type": "grandchild", "parent": "child1", "value": 25})
    
    results = {"cascade_races": 0, "consistent_deletes": 0, "total_runs": 100}
    
    def cascade_delete_worker(worker_id):
        """Worker that performs cascade delete operations"""
        nonlocal results
        try:
            # Read root document
            root = collection.find_one({"id": "root"})
            
            if root:
                # Read all children
                children = list(collection.find({"parent": "root"}))
                
                if len(children) == 2:
                    # Simulate cascade delete
                    # Delete children first
                    collection.delete_many({"parent": "root"})
                    
                    # Delete grandchildren
                    collection.delete_many({"type": "grandchild"})
                    
                    # Delete root
                    collection.delete_one({"id": "root"})
                    
                    # Verify all documents are deleted
                    remaining = collection.count_documents({})
                    
                    if remaining == 0:
                        results["consistent_deletes"] += 1
                        
                        # Reinsert for next iteration
                        collection.insert_one({"id": "root", "type": "root", "value": 100})
                        collection.insert_one({"id": "child1", "type": "child", "parent": "root", "value": 50})
                        collection.insert_one({"id": "child2", "type": "child", "parent": "root", "value": 50})
                        collection.insert_one({"id": "grandchild1", "type": "grandchild", "parent": "child1", "value": 25})
                        collection.insert_one({"id": "grandchild2", "type": "grandchild", "parent": "child1", "value": 25})
                    else:
                        results["cascade_races"] += 1
                        
                        # Clean up and reinsert
                        collection.delete_many({})
                        collection.insert_one({"id": "root", "type": "root", "value": 100})
                        collection.insert_one({"id": "child1", "type": "child", "parent": "root", "value": 50})
                        collection.insert_one({"id": "child2", "type": "child", "parent": "root", "value": 50})
                        collection.insert_one({"id": "grandchild1", "type": "grandchild", "parent": "child1", "value": 25})
                        collection.insert_one({"id": "grandchild2", "type": "grandchild", "parent": "child1", "value": 25})
                else:
                    results["cascade_races"] += 1
            else:
                results["cascade_races"] += 1
                    
        except Exception as e:
            print(f"Cascade delete worker {worker_id} error: {e}")
    
    # Run many cascade delete workers
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(cascade_delete_worker, i) for i in range(100)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    race_rate = (results["cascade_races"] / results["total_runs"]) * 100
    print(f"Cascade delete races detected: {results['cascade_races']}/{results['total_runs']} ({race_rate:.1f}%)")
    
    client.close()
    return results["cascade_races"] == 0

def test_index_creation_race():
    """Test race conditions during index creation and maintenance"""
    print("\n📊 Testing Index Creation Race Conditions...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.index_creation_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert test documents
    for i in range(1000):
        collection.insert_one({
            "id": i,
            "value": i * 10,
            "category": f"cat_{i % 10}",
            "timestamp": time.time()
        })
    
    results = {"index_races": 0, "stable_operations": 0, "total_runs": 100}
    
    def index_worker(worker_id):
        """Worker that performs operations during index creation"""
        nonlocal results
        try:
            # Perform various operations
            for i in range(10):
                # Insert operation
                collection.insert_one({
                    "id": 1000 + worker_id * 10 + i,
                    "value": random.randint(0, 1000),
                    "category": f"cat_{random.randint(0, 9)}",
                    "timestamp": time.time()
                })
                
                # Query operation
                docs = list(collection.find({"category": f"cat_{i % 10}"}))
                
                # Update operation
                if docs:
                    collection.update_one(
                        {"id": docs[0]["id"]}, 
                        {"$inc": {"value": 1}}
                    )
                
                # Small delay
                time.sleep(0.001)
            
            results["stable_operations"] += 1
                    
        except Exception as e:
            if "index" in str(e).lower() or "duplicate key" in str(e).lower():
                results["index_races"] += 1
            print(f"Index worker {worker_id} error: {e}")
    
    def index_creator_worker():
        """Worker that creates indexes"""
        try:
            # Create various indexes
            collection.create_index("value")
            collection.create_index("category")
            collection.create_index("timestamp")
            
            # Drop and recreate indexes
            collection.drop_index("value")
            collection.create_index("value")
            
        except Exception as e:
            print(f"Index creator error: {e}")
    
    # Run concurrent index operations and data operations
    with ThreadPoolExecutor(max_workers=30) as executor:
        # Start index creator
        index_future = executor.submit(index_creator_worker)
        
        # Submit many data operation workers
        data_futures = [executor.submit(index_worker, i) for i in range(100)]
        
        # Wait for all to complete
        for future in as_completed([index_future] + data_futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    race_rate = (results["index_races"] / results["total_runs"]) * 100
    print(f"Index creation races detected: {results['index_races']}/{results['total_runs']} ({race_rate:.1f}%)")
    
    client.close()
    return results["index_races"] == 0

def test_stress_test_race():
    """Comprehensive stress test for race conditions"""
    print("\n⚡ Testing Stress Test Race Conditions...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.stress_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial documents
    for i in range(100):
        collection.insert_one({
            "id": i,
            "value": i * 10,
            "status": "active",
            "metadata": {
                "created": time.time(),
                "version": 1
            }
        })
    
    results = {"stress_races": 0, "stable_operations": 0, "total_runs": 500}
    
    def stress_worker(worker_id):
        """Worker that performs intensive operations"""
        nonlocal results
        try:
            operations = 0
            
            for i in range(20):  # 20 operations per worker
                operation_type = random.choice(["read", "write", "update", "delete", "query"])
                
                try:
                    if operation_type == "read":
                        # Random read
                        doc = collection.find_one({"id": random.randint(0, 99)})
                        if doc:
                            operations += 1
                    
                    elif operation_type == "write":
                        # Insert new document
                        result = collection.insert_one({
                            "id": 1000 + worker_id * 20 + i,
                            "value": random.randint(0, 1000),
                            "status": "active",
                            "metadata": {
                                "created": time.time(),
                                "version": 1
                            }
                        })
                        if result.inserted_id:
                            operations += 1
                    
                    elif operation_type == "update":
                        # Update random document
                        result = collection.update_one(
                            {"id": random.randint(0, 99)}, 
                            {"$inc": {"value": 1}}
                        )
                        if result.modified_count > 0:
                            operations += 1
                    
                    elif operation_type == "delete":
                        # Delete random document
                        result = collection.delete_one({"id": random.randint(0, 99)})
                        if result.deleted_count > 0:
                            operations += 1
                    
                    elif operation_type == "query":
                        # Complex query
                        docs = list(collection.find({
                            "value": {"$gt": random.randint(0, 500)},
                            "status": "active"
                        }))
                        operations += 1
                    
                    # Minimal delay to increase race condition probability
                    time.sleep(0.0001)
                    
                except Exception as e:
                    # Count as race condition if it's a concurrency issue
                    if any(keyword in str(e).lower() for keyword in ["duplicate", "conflict", "lock", "timeout"]):
                        results["stress_races"] += 1
                        break
            
            if operations == 20:  # All operations completed successfully
                results["stable_operations"] += 1
                    
        except Exception as e:
            print(f"Stress worker {worker_id} error: {e}")
    
    # Run many stress workers
    with ThreadPoolExecutor(max_workers=100) as executor:
        futures = [executor.submit(stress_worker, i) for i in range(500)]
        
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                print(f"Future error: {e}")
    
    # Check final state
    final_count = collection.count_documents({})
    print(f"Final document count: {final_count}")
    
    race_rate = (results["stress_races"] / results["total_runs"]) * 100
    print(f"Stress test races detected: {results['stress_races']}/{results['total_runs']} ({race_rate:.1f}%)")
    
    client.close()
    return results["stress_races"] == 0

def main():
    """Run all edge case race condition tests"""
    print("🚀 Edge Case Race Condition Tests")
    print("=" * 50)
    
    tests = [
        ("Memory Pressure Race", test_memory_pressure_race),
        ("Connection Pool Race", test_connection_pool_race),
        ("Large Document Race", test_large_document_race),
        ("Nested Transaction Race", test_nested_transaction_race),
        ("Cascade Delete Race", test_cascade_delete_race),
        ("Index Creation Race", test_index_creation_race),
        ("Stress Test Race", test_stress_test_race)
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
    print("📊 EDGE CASE RACE CONDITION TEST SUMMARY")
    print("=" * 50)
    
    passed = sum(1 for _, success, _ in results if success)
    total = len(results)
    
    for test_name, success, duration in results:
        status = "✅ PASS" if success else "❌ FAIL"
        print(f"{status} {test_name:<25} {duration:>6.2f}s")
    
    print(f"\nOverall: {passed}/{total} tests passed ({passed/total*100:.1f}%)")
    
    if passed == total:
        print("🎉 All edge case race condition tests passed! Your database handles extreme scenarios excellently.")
    else:
        print("⚠️  Some edge case race condition tests failed. Consider improving edge case handling.")
    
    return passed == total

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
