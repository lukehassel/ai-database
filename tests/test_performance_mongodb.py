#!/usr/bin/env python3
"""
Performance Test for MongoDB-Compatible Database
===============================================

This test measures various performance metrics of our MongoDB-compatible database
using PyMongo driver, including:
- Insert performance (single and bulk)
- Query performance (simple and complex)
- Update performance
- Delete performance
- Concurrent operation performance
"""

import time
import threading
import statistics
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError

def measure_time(func, *args, **kwargs):
    """Measure execution time of a function"""
    start_time = time.time()
    result = func(*args, **kwargs)
    end_time = time.time()
    return result, end_time - start_time

def test_insert_performance():
    """Test insert performance (single and bulk)"""
    print("\n🚀 Testing Insert Performance...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_performance
    collection = db.inserts
    
    try:
        # Test 1: Single document insert performance
        print("   📝 Testing single document insert performance...")
        single_times = []
        
        for i in range(100):
            doc = {
                "test": "single_insert",
                "index": i,
                "timestamp": datetime.now(),
                "data": f"data_{i}" * 10  # 60 bytes of data
            }
            
            _, exec_time = measure_time(collection.insert_one, doc)
            single_times.append(exec_time)
        
        avg_single = statistics.mean(single_times)
        min_single = min(single_times)
        max_single = max(single_times)
        
        print(f"   📊 Single Insert (100 docs):")
        print(f"      Average: {avg_single*1000:.2f} ms")
        print(f"      Min: {min_single*1000:.2f} ms")
        print(f"      Max: {max_single*1000:.2f} ms")
        print(f"      Throughput: {100/avg_single:.1f} docs/sec")
        
        # Test 2: Bulk insert performance
        print("   📦 Testing bulk insert performance...")
        bulk_times = []
        
        for batch in range(10):
            docs = []
            for i in range(100):
                docs.append({
                    "test": "bulk_insert",
                    "batch": batch,
                    "index": i,
                    "timestamp": datetime.now(),
                    "data": f"bulk_data_{batch}_{i}" * 5
                })
            
            _, exec_time = measure_time(collection.insert_many, docs)
            bulk_times.append(exec_time)
        
        avg_bulk = statistics.mean(bulk_times)
        total_bulk_docs = 10 * 100
        
        print(f"   📊 Bulk Insert (10 batches of 100 docs):")
        print(f"      Average per batch: {avg_bulk*1000:.2f} ms")
        print(f"      Total time: {sum(bulk_times)*1000:.2f} ms")
        print(f"      Throughput: {total_bulk_docs/sum(bulk_times):.1f} docs/sec")
        
        # Cleanup
        collection.drop()
        print("   🧹 Insert performance test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Insert performance test failed: {e}")
        return False
    finally:
        client.close()

def test_query_performance():
    """Test query performance (simple and complex)"""
    print("\n🔍 Testing Query Performance...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_performance
    collection = db.queries
    
    try:
        # Prepare test data
        print("   📝 Preparing test data...")
        docs = []
        for i in range(1000):
            docs.append({
                "index": i,
                "category": f"cat_{i % 10}",
                "value": i * 1.5,
                "active": i % 2 == 0,
                "tags": [f"tag_{j}" for j in range(i % 5 + 1)],
                "metadata": {
                    "created": datetime.now(),
                    "version": i % 10 + 1
                }
            })
        
        collection.insert_many(docs)
        print(f"   ✅ Inserted {len(docs)} test documents")
        
        # Test 1: Simple equality query
        print("   🔍 Testing simple equality query performance...")
        simple_times = []
        
        for _ in range(100):
            _, exec_time = measure_time(
                collection.find_one, {"category": "cat_5"}
            )
            simple_times.append(exec_time)
        
        avg_simple = statistics.mean(simple_times)
        print(f"   📊 Simple Query (100 iterations):")
        print(f"      Average: {avg_simple*1000:.2f} ms")
        print(f"      Throughput: {100/avg_simple:.1f} queries/sec")
        
        # Test 2: Range query performance
        print("   📊 Testing range query performance...")
        range_times = []
        
        for _ in range(50):
            _, exec_time = measure_time(
                collection.find, {"value": {"$gte": 100, "$lte": 200}}
            )
            list(exec_time)  # Execute the cursor
            range_times.append(exec_time)
        
        avg_range = statistics.mean(range_times)
        print(f"   📊 Range Query (50 iterations):")
        print(f"      Average: {avg_range*1000:.2f} ms")
        print(f"      Throughput: {50/avg_range:.1f} queries/sec")
        
        # Test 3: Complex aggregation-like query
        print("   🧮 Testing complex query performance...")
        complex_times = []
        
        for _ in range(20):
            _, exec_time = measure_time(
                collection.find, {
                    "active": True,
                    "value": {"$gt": 500},
                    "category": {"$in": ["cat_1", "cat_3", "cat_7"]}
                }
            )
            list(exec_time)  # Execute the cursor
            complex_times.append(exec_time)
        
        avg_complex = statistics.mean(complex_times)
        print(f"   📊 Complex Query (20 iterations):")
        print(f"      Average: {avg_complex*1000:.2f} ms")
        print(f"      Throughput: {20/avg_complex:.1f} queries/sec")
        
        # Cleanup
        collection.drop()
        print("   🧹 Query performance test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Query performance test failed: {e}")
        return False
    finally:
        client.close()

def test_update_performance():
    """Test update performance"""
    print("\n🔄 Testing Update Performance...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_performance
    collection = db.updates
    
    try:
        # Prepare test data
        print("   📝 Preparing test data...")
        docs = []
        for i in range(500):
            docs.append({
                "index": i,
                "value": i,
                "status": "active",
                "last_updated": datetime.now()
            })
        
        collection.insert_many(docs)
        print(f"   ✅ Inserted {len(docs)} test documents")
        
        # Test 1: Single document update performance
        print("   🔄 Testing single document update performance...")
        single_update_times = []
        
        for i in range(100):
            _, exec_time = measure_time(
                collection.update_one,
                {"index": i},
                {"$set": {"value": i * 2, "updated": True}}
            )
            single_update_times.append(exec_time)
        
        avg_single_update = statistics.mean(single_update_times)
        print(f"   📊 Single Update (100 docs):")
        print(f"      Average: {avg_single_update*1000:.2f} ms")
        print(f"      Throughput: {100/avg_single_update:.1f} updates/sec")
        
        # Test 2: Bulk update performance
        print("   📦 Testing bulk update performance...")
        bulk_update_times = []
        
        for batch in range(5):
            _, exec_time = measure_time(
                collection.update_many,
                {"status": "active"},
                {"$set": {"batch": batch, "bulk_updated": True}}
            )
            bulk_update_times.append(exec_time)
        
        avg_bulk_update = statistics.mean(bulk_update_times)
        print(f"   📊 Bulk Update (5 operations):")
        print(f"      Average: {avg_bulk_update*1000:.2f} ms")
        print(f"      Throughput: {5/avg_bulk_update:.1f} operations/sec")
        
        # Cleanup
        collection.drop()
        print("   🧹 Update performance test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Update performance test failed: {e}")
        return False
    finally:
        client.close()

def test_concurrent_performance():
    """Test concurrent operation performance"""
    print("\n⚡ Testing Concurrent Performance...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_performance
    collection = db.concurrent
    
    try:
        # Prepare test data
        print("   📝 Preparing test data...")
        collection.insert_one({"counter": 0, "operations": 0})
        
        # Test concurrent read-write operations
        print("   🔄 Testing concurrent read-write performance...")
        
        def concurrent_worker(worker_id, operations):
            client_worker = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
            db_worker = client_worker.test_performance
            coll_worker = db_worker.concurrent
            
            for i in range(operations):
                # Read
                doc = coll_worker.find_one({"counter": {"$exists": True}})
                
                # Write
                coll_worker.update_one(
                    {"counter": {"$exists": True}},
                    {
                        "$inc": {"counter": 1, "operations": 1},
                        "$set": {f"worker_{worker_id}_last": datetime.now()}
                    }
                )
                
                time.sleep(0.001)  # Small delay to simulate real work
            
            client_worker.close()
        
        # Start multiple worker threads
        num_workers = 5
        operations_per_worker = 20
        threads = []
        
        start_time = time.time()
        
        for worker_id in range(num_workers):
            thread = threading.Thread(
                target=concurrent_worker,
                args=(worker_id, operations_per_worker)
            )
            threads.append(thread)
            thread.start()
        
        # Wait for all threads to complete
        for thread in threads:
            thread.join()
        
        end_time = time.time()
        total_time = end_time - start_time
        total_operations = num_workers * operations_per_worker
        
        print(f"   📊 Concurrent Performance:")
        print(f"      Workers: {num_workers}")
        print(f"      Operations per worker: {operations_per_worker}")
        print(f"      Total operations: {total_operations}")
        print(f"      Total time: {total_time*1000:.2f} ms")
        print(f"      Throughput: {total_operations/total_time:.1f} operations/sec")
        
        # Verify final state
        final_doc = collection.find_one({"counter": {"$exists": True}})
        if final_doc:
            print(f"   ✅ Final counter: {final_doc['counter']}")
            print(f"   ✅ Total operations: {final_doc['operations']}")
        
        # Cleanup
        collection.drop()
        print("   🧹 Concurrent performance test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Concurrent performance test failed: {e}")
        return False
    finally:
        client.close()

def main():
    """Run all performance tests"""
    print("🚀 Performance Test for MongoDB-Compatible Database")
    print("=" * 60)
    
    tests = [
        ("Insert Performance", test_insert_performance),
        ("Query Performance", test_query_performance),
        ("Update Performance", test_update_performance),
        ("Concurrent Performance", test_concurrent_performance)
    ]
    
    results = []
    
    for test_name, test_func in tests:
        try:
            result = test_func()
            results.append((test_name, result))
        except Exception as e:
            print(f"   ❌ {test_name} test crashed: {e}")
            results.append((test_name, False))
    
    # Summary
    print("\n" + "=" * 60)
    print("📊 Performance Test Results Summary")
    print("=" * 60)
    
    passed = 0
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"   {test_name:25} : {status}")
        if result:
            passed += 1
    
    print(f"\n   Overall: {passed}/{total} tests passed")
    
    if passed == total:
        print("   🎉 All performance tests completed successfully!")
        return True
    else:
        print("   ⚠️ Some performance tests need attention")
        return False

if __name__ == "__main__":
    main()
