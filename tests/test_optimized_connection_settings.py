#!/usr/bin/env python3
"""
Test optimized connection settings to work around race conditions
"""

import pymongo
import threading
import time
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

def test_conservative_connection_settings():
    """Test with conservative connection settings designed to minimize race conditions"""
    print("🔧 Testing Conservative Connection Settings")
    
    def insert_worker(worker_id, num_docs):
        """Insert worker with conservative connection settings"""
        try:
            # Use conservative connection settings
            client = pymongo.MongoClient(
                'mongodb://localhost:27017/', 
                serverSelectionTimeoutMS=3000,
                maxPoolSize=5,  # Much smaller pool
                maxIdleTimeMS=5000,  # Close idle connections faster
                waitQueueTimeoutMS=5000,
                connectTimeoutMS=3000,
                socketTimeoutMS=10000,
                # Force single connection behavior
                maxConnecting=1
            )
            db = client["race_test_db"]
            collection = db.conservative_test
            
            for i in range(num_docs):
                doc = {
                    "worker_id": worker_id,
                    "doc_number": i,
                    "timestamp": datetime.now(),
                    "data": f"worker_{worker_id}_doc_{i}" * 10
                }
                collection.insert_one(doc)
                time.sleep(0.001)  # Small delay
            
            client.close()
            return worker_id, num_docs
            
        except Exception as e:
            print(f"Worker {worker_id} error: {e}")
            return worker_id, 0
    
    # Clear collection first
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client["race_test_db"]
        collection = db.conservative_test
        collection.drop()
        client.close()
    except:
        pass
    
    # Test with same parameters as failing test
    num_workers = 10
    docs_per_worker = 50
    
    print(f"Testing {num_workers} workers, {docs_per_worker} docs each")
    print(f"Expected total: {num_workers * docs_per_worker}")
    
    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [
            executor.submit(insert_worker, worker_id, docs_per_worker)
            for worker_id in range(num_workers)
        ]
        
        results = [future.result() for future in as_completed(futures)]
    
    # Check results
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client["race_test_db"]
        collection = db.conservative_test
        
        total_docs = collection.count_documents({})
        expected_docs = num_workers * docs_per_worker
        
        print(f"Expected documents: {expected_docs}")
        print(f"Actual documents: {total_docs}")
        print(f"Ratio: {total_docs / expected_docs if expected_docs > 0 else 0:.1f}x")
        
        # Check worker distribution
        for worker_id in range(num_workers):
            worker_docs = collection.count_documents({"worker_id": worker_id})
            expected_worker_docs = docs_per_worker
            print(f"Worker {worker_id}: {worker_docs} docs (expected: {expected_worker_docs})")
            if worker_docs != expected_worker_docs:
                print(f"  ⚠️  Worker {worker_id} mismatch!")
        
        client.close()
        
        success = (total_docs == expected_docs)
        if success:
            print("✅ Conservative settings successful!")
        else:
            print(f"❌ Conservative settings failed - still have {total_docs - expected_docs} extra docs")
        
        return success
        
    except Exception as e:
        print(f"❌ Error checking results: {e}")
        return False

def test_single_connection_per_worker():
    """Test using a single connection with proper connection management"""
    print("🔧 Testing Single Connection Per Worker")
    
    def insert_worker_single_conn(worker_id, num_docs):
        """Worker that uses one connection for all operations"""
        try:
            # Single connection with minimal settings
            client = pymongo.MongoClient(
                'mongodb://localhost:27017/', 
                serverSelectionTimeoutMS=3000,
                maxPoolSize=1,  # Single connection only
                retryWrites=False,  # Disable retries that might duplicate
                w=1,  # Wait for acknowledgment
                j=True,  # Wait for journal sync
            )
            db = client["race_test_db"]
            collection = db.single_conn_test
            
            # Batch insert to minimize connection reuse
            docs_to_insert = []
            for i in range(num_docs):
                doc = {
                    "worker_id": worker_id,
                    "doc_number": i,
                    "timestamp": datetime.now(),
                    "data": f"worker_{worker_id}_doc_{i}" * 5
                }
                docs_to_insert.append(doc)
            
            # Single batch insert
            collection.insert_many(docs_to_insert)
            
            client.close()
            return worker_id, num_docs
            
        except Exception as e:
            print(f"Worker {worker_id} error: {e}")
            return worker_id, 0
    
    # Clear collection first
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client["race_test_db"]
        collection = db.single_conn_test
        collection.drop()
        client.close()
    except:
        pass
    
    # Test parameters
    num_workers = 10
    docs_per_worker = 50
    
    print(f"Testing {num_workers} workers, {docs_per_worker} docs each (batch inserts)")
    print(f"Expected total: {num_workers * docs_per_worker}")
    
    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [
            executor.submit(insert_worker_single_conn, worker_id, docs_per_worker)
            for worker_id in range(num_workers)
        ]
        
        results = [future.result() for future in as_completed(futures)]
    
    # Check results
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client["race_test_db"]
        collection = db.single_conn_test
        
        total_docs = collection.count_documents({})
        expected_docs = num_workers * docs_per_worker
        
        print(f"Expected documents: {expected_docs}")
        print(f"Actual documents: {total_docs}")
        print(f"Ratio: {total_docs / expected_docs if expected_docs > 0 else 0:.1f}x")
        
        client.close()
        
        success = (total_docs == expected_docs)
        if success:
            print("✅ Single connection approach successful!")
        else:
            print(f"❌ Single connection approach failed")
        
        return success
        
    except Exception as e:
        print(f"❌ Error checking results: {e}")
        return False

def main():
    print("🔧 Optimized Connection Settings Test")
    print("Finding PyMongo settings that work well with current server")
    print("=" * 70)
    
    tests = [
        ("Conservative Connection Settings", test_conservative_connection_settings),
        ("Single Connection Per Worker", test_single_connection_per_worker)
    ]
    
    results = []
    for test_name, test_func in tests:
        print(f"\n{test_name}:")
        result = test_func()
        results.append((test_name, result))
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{status}")
        print()
    
    print("=" * 70)
    print("📊 OPTIMIZED CONNECTION SETTINGS RESULTS")
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    print(f"Passed: {passed}/{total}")
    
    for test_name, result in results:
        status = "✅" if result else "❌"
        print(f"{status} {test_name}")
    
    if passed > 0:
        print("\n🎉 SUCCESS: Found working connection settings!")
        print("💡 SOLUTION: Use conservative PyMongo settings:")
        print("   • maxPoolSize=5 (instead of 50)")
        print("   • maxConnecting=1")
        print("   • retryWrites=False") 
        print("   • Or use batch inserts with single connections")
    else:
        print("\n⚠️  No configuration workaround found - server-side fix needed")

if __name__ == "__main__":
    main()
