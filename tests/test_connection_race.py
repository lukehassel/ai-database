#!/usr/bin/env python3
"""
Test to isolate connection-related race conditions
"""

import pymongo
import threading
import time
from concurrent.futures import ThreadPoolExecutor

def test_single_connection_concurrent_inserts():
    """Test concurrent inserts using a single shared connection"""
    print("🔍 Testing Single Connection Concurrent Inserts")
    
    client = None
    try:
        # Create a single shared connection with better error handling
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=10000)
        
        # Test connection first
        client.admin.command('ping')
        
        db = client.connection_race_test
        collection = db.single_connection_test
        
        # Clear collection safely
        try:
            collection.drop()
        except Exception as e:
            print(f"Warning: Could not drop collection: {e}")
            # Continue anyway
        
        # Initialize test variables
        lock = threading.Lock()
        results = []
        
        def insert_worker(worker_id, num_docs):
            """Insert using shared connection with locking"""
            try:
                for i in range(num_docs):
                    doc = {
                        "worker_id": worker_id,
                        "doc_number": i,
                        "timestamp": time.time()
                    }
                    
                    with lock:  # Protect the shared connection
                        result = collection.insert_one(doc)
                        results.append(str(result.inserted_id))
                    
                    time.sleep(0.001)  # Small delay
                    
            except Exception as e:
                print(f"Worker {worker_id} error: {e}")
        
        # Run concurrent workers with shared connection
        num_workers = 10
        docs_per_worker = 50
        
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            futures = [
                executor.submit(insert_worker, worker_id, docs_per_worker)
                for worker_id in range(num_workers)
            ]
            
            for future in futures:
                future.result()
        
        # Check results
        try:
            expected = num_workers * docs_per_worker
            actual = collection.count_documents({})
            
            print(f"Expected: {expected}")
            print(f"Actual in DB: {actual}")
            print(f"Results captured: {len(results)}")
            print(f"Unique IDs: {len(set(results))}")
            
            result = actual == expected
            print(f"✅ Test result: {'PASSED' if result else 'FAILED'}")
            return result
            
        except Exception as e:
            print(f"❌ Error checking results: {e}")
            return False
            
    except Exception as e:
        print(f"❌ Test setup failed: {e}")
        return False
    finally:
        try:
            if client:
                client.close()
        except:
            pass

def test_multiple_connections_concurrent_inserts():
    """Test concurrent inserts using multiple connections (original approach)"""
    print("🔍 Testing Multiple Connections Concurrent Inserts")
    
    results = []
    
    def insert_worker(worker_id, num_docs):
        """Insert using separate connection per worker"""
        try:
            # Each worker creates its own connection with better error handling
            client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=10000)
            
            # Test connection
            client.admin.command('ping')
            
            db = client.connection_race_test
            collection = db.multiple_connection_test
            
            worker_results = []
            for i in range(num_docs):
                doc = {
                    "worker_id": worker_id,
                    "doc_number": i,
                    "timestamp": time.time()
                }
                
                result = collection.insert_one(doc)
                worker_results.append(str(result.inserted_id))
                
                time.sleep(0.001)  # Small delay
            
            return worker_results
                
        except Exception as e:
            print(f"Worker {worker_id} error: {e}")
            return []
        finally:
            try:
                client.close()
            except:
                pass
    
    # Clear collection first
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.connection_race_test
        collection = db.multiple_connection_test
        collection.drop()
        client.close()
    except:
        pass
    
    # Run concurrent workers with separate connections
    num_workers = 10
    docs_per_worker = 50
    
    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [
            executor.submit(insert_worker, worker_id, docs_per_worker)
            for worker_id in range(num_workers)
        ]
        
        for future in futures:
            worker_results = future.result()
            results.extend(worker_results)
    
    # Check results
    expected = num_workers * docs_per_worker
    
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.connection_race_test
        collection = db.multiple_connection_test
        actual = collection.count_documents({})
        client.close()
    except:
        actual = 0
    
    print(f"Expected: {expected}")
    print(f"Actual in DB: {actual}")
    print(f"Results captured: {len(results)}")
    print(f"Unique IDs: {len(set(results))}")
    
    return actual == expected

def test_connection_pool_behavior():
    """Test connection pool behavior under load"""
    print("🔍 Testing Connection Pool Behavior")
    
    def pool_worker(worker_id):
        """Worker that creates/destroys connections rapidly"""
        try:
            # Rapid connection creation/destruction
            for i in range(10):
                client = pymongo.MongoClient(
                    'mongodb://localhost:27017/', 
                    serverSelectionTimeoutMS=1000,
                    maxPoolSize=1  # Limit pool size
                )
                db = client.connection_race_test
                collection = db.pool_behavior_test
                
                doc = {"worker_id": worker_id, "iteration": i}
                result = collection.insert_one(doc)
                
                client.close()  # Explicitly close
                
            return 10  # Successfully inserted 10 docs
                
        except Exception as e:
            print(f"Pool worker {worker_id} error: {e}")
            return 0
    
    # Clear collection
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.connection_race_test
        collection = db.pool_behavior_test
        collection.drop()
        client.close()
    except:
        pass
    
    # Run pool test
    num_workers = 5
    
    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(pool_worker, i) for i in range(num_workers)]
        results = [future.result() for future in futures]
    
    expected = sum(results)
    
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.connection_race_test
        collection = db.pool_behavior_test
        actual = collection.count_documents({})
        client.close()
    except:
        actual = 0
    
    print(f"Expected: {expected}")
    print(f"Actual in DB: {actual}")
    
    return actual == expected

def main():
    print("🔍 Connection Race Condition Analysis")
    print("=" * 60)
    
    tests = [
        ("Single Connection Concurrent Inserts", test_single_connection_concurrent_inserts),
        ("Multiple Connections Concurrent Inserts", test_multiple_connections_concurrent_inserts),
        ("Connection Pool Behavior", test_connection_pool_behavior)
    ]
    
    results = []
    for test_name, test_func in tests:
        print(f"\n{test_name}:")
        try:
            result = test_func()
            results.append((test_name, result))
            status = "✅ PASS" if result else "❌ FAIL"
            print(f"{status}")
        except Exception as e:
            print(f"❌ ERROR: {e}")
            results.append((test_name, False))
        print()
    
    print("=" * 60)
    print("📊 CONNECTION RACE ANALYSIS RESULTS")
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    print(f"Passed: {passed}/{total}")
    
    for test_name, result in results:
        status = "✅" if result else "❌"
        print(f"{status} {test_name}")
    
    if passed == total:
        print("\n✅ No connection-related race conditions detected")
    else:
        print("\n⚠️  Connection-related race conditions found")
        print("This suggests the 4x multiplication issue is connection-related")
    
    # Exit with appropriate code
    exit(0 if passed == total else 1)

if __name__ == "__main__":
    main()
