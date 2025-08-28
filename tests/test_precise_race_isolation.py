#!/usr/bin/env python3
"""
Precise Race Condition Isolation Test

This test isolates exactly where race conditions occur by testing specific
scenarios with detailed instrumentation.
"""

import pymongo
import threading
import time
import sys
from concurrent.futures import ThreadPoolExecutor
import collections

def test_exact_duplicate_insertion():
    """Test the exact scenario that causes duplicate insertions"""
    print("🎯 Testing Exact Duplicate Insertion Scenario")
    
    def identical_insert_worker(worker_id):
        """All workers insert the exact same document to force collision"""
        try:
            client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
            db = client.precise_race_test
            collection = db.exact_duplicate_test
            
            # All workers insert the EXACT same document
            doc = {
                "test_field": "identical_value",
                "worker_id": worker_id,  # Only this differs
                "collision_field": "SAME_FOR_ALL_WORKERS"
            }
            
            result = collection.insert_one(doc)
            client.close()
            
            return str(result.inserted_id)
            
        except Exception as e:
            print(f"Worker {worker_id} error: {e}")
            return None
    
    # Clear collection
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.precise_race_test
        collection = db.exact_duplicate_test
        collection.drop()
        client.close()
    except:
        pass
    
    # Run multiple workers simultaneously
    num_workers = 50  # Many workers to increase collision chance
    
    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(identical_insert_worker, i) for i in range(num_workers)]
        
        results = [future.result() for future in futures]
    
    # Filter out None results
    successful_ids = [r for r in results if r is not None]
    
    # Check database state
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.precise_race_test
        collection = db.exact_duplicate_test
        
        actual_count = collection.count_documents({})
        unique_ids = set(successful_ids)
        
        print(f"   Workers: {num_workers}")
        print(f"   Successful insertions: {len(successful_ids)}")
        print(f"   Unique IDs: {len(unique_ids)}")
        print(f"   Documents in DB: {actual_count}")
        print(f"   ID duplicates: {len(successful_ids) - len(unique_ids)}")
        
        # Check for content duplicates
        pipeline = [
            {"$group": {"_id": {"collision_field": "$collision_field"}, "count": {"$sum": 1}}},
            {"$match": {"count": {"$gt": 1}}}
        ]
        content_duplicates = list(collection.aggregate(pipeline))
        print(f"   Content duplicates: {len(content_duplicates)}")
        
        if len(content_duplicates) > 0:
            print(f"   ❌ Found content duplicates: {content_duplicates}")
        
        client.close()
        
        return len(content_duplicates) == 0 and len(successful_ids) == len(unique_ids)
        
    except Exception as e:
        print(f"   ❌ Error checking results: {e}")
        return False

def test_rapid_sequential_inserts():
    """Test rapid sequential inserts to identify timing windows"""
    print("🎯 Testing Rapid Sequential Inserts")
    
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.precise_race_test
        collection = db.rapid_insert_test
        collection.drop()
        
        # Insert documents as fast as possible in sequence
        start_time = time.time()
        inserted_ids = []
        
        for i in range(100):
            doc = {
                "sequence": i,
                "timestamp": time.time(),
                "rapid_test": True
            }
            result = collection.insert_one(doc)
            inserted_ids.append(str(result.inserted_id))
        
        end_time = time.time()
        
        # Check for duplicates
        actual_count = collection.count_documents({})
        unique_ids = set(inserted_ids)
        
        print(f"   Duration: {end_time - start_time:.4f}s")
        print(f"   Insert rate: {100 / (end_time - start_time):.1f} docs/sec")
        print(f"   IDs generated: {len(inserted_ids)}")
        print(f"   Unique IDs: {len(unique_ids)}")
        print(f"   Documents in DB: {actual_count}")
        print(f"   ID duplicates: {len(inserted_ids) - len(unique_ids)}")
        
        client.close()
        
        return len(inserted_ids) == len(unique_ids) and actual_count == 100
        
    except Exception as e:
        print(f"   ❌ Error in rapid insert test: {e}")
        return False

def test_concurrent_collection_creation():
    """Test if race conditions occur during collection creation"""
    print("🎯 Testing Concurrent Collection Creation Race")
    
    def collection_creator(worker_id):
        """Create collections and insert documents simultaneously"""
        try:
            client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
            db = client.precise_race_test
            
            # Each worker tries to create the same collection
            collection_name = "concurrent_creation_test"
            collection = db[collection_name]
            
            # Insert a document (this creates the collection)
            doc = {
                "creator_worker": worker_id,
                "creation_timestamp": time.time()
            }
            
            result = collection.insert_one(doc)
            client.close()
            
            return str(result.inserted_id)
            
        except Exception as e:
            print(f"Collection creator {worker_id} error: {e}")
            return None
    
    # Clear any existing collection
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.precise_race_test
        db.drop_collection("concurrent_creation_test")
        client.close()
    except:
        pass
    
    # Run concurrent collection creators
    num_workers = 20
    
    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(collection_creator, i) for i in range(num_workers)]
        results = [future.result() for future in futures]
    
    successful_ids = [r for r in results if r is not None]
    
    # Check results
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.precise_race_test
        collection = db.concurrent_creation_test
        
        actual_count = collection.count_documents({})
        unique_ids = set(successful_ids)
        
        print(f"   Workers: {num_workers}")
        print(f"   Successful insertions: {len(successful_ids)}")
        print(f"   Unique IDs: {len(unique_ids)}")
        print(f"   Documents in DB: {actual_count}")
        
        client.close()
        
        return len(successful_ids) == len(unique_ids) and actual_count == len(successful_ids)
        
    except Exception as e:
        print(f"   ❌ Error checking collection creation: {e}")
        return False

def run_precise_isolation_tests():
    """Run all precise isolation tests"""
    print("🎯 Precise Race Condition Isolation Tests")
    print("=" * 60)
    
    tests = [
        ("Exact Duplicate Insertion", test_exact_duplicate_insertion),
        ("Rapid Sequential Inserts", test_rapid_sequential_inserts), 
        ("Concurrent Collection Creation", test_concurrent_collection_creation)
    ]
    
    results = []
    for test_name, test_func in tests:
        try:
            result = test_func()
            results.append((test_name, result))
            status = "✅ PASS" if result else "❌ FAIL"
            print(f"{status} {test_name}")
            print()
        except Exception as e:
            print(f"❌ FAIL {test_name}: {e}")
            results.append((test_name, False))
            print()
    
    # Summary
    passed = sum(1 for _, result in results if result)
    total = len(results)
    
    print("=" * 60)
    print(f"🎯 PRECISE ISOLATION TEST RESULTS")
    print(f"Passed: {passed}/{total}")
    
    if passed == total:
        print("✅ All precise tests passed - race conditions appear resolved!")
    else:
        print("⚠️  Some tests failed - race conditions still present")
        for test_name, result in results:
            if not result:
                print(f"   ❌ {test_name}")
    
    return passed == total

if __name__ == "__main__":
    success = run_precise_isolation_tests()
    sys.exit(0 if success else 1)
