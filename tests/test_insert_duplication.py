#!/usr/bin/env python3
"""
Test to diagnose insert duplication issue
"""

import pymongo
import time

def test_single_insert():
    """Test a single insert to see if it gets duplicated"""
    print("🔍 Testing Single Insert")
    
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.insert_duplication_test
        collection = db.single_insert_test
        
        # Clear collection
        collection.drop()
        
        # Insert one document
        doc = {"test": "single_insert", "timestamp": time.time()}
        result = collection.insert_one(doc)
        print(f"Insert result: {result.inserted_id}")
        
        # Check how many documents are actually in the collection
        count = collection.count_documents({})
        print(f"Documents in collection: {count}")
        
        # Get all documents
        docs = list(collection.find())
        print(f"Actual documents: {len(docs)}")
        for i, doc in enumerate(docs):
            print(f"  Doc {i}: {doc}")
        
        client.close()
        
        return count == 1
        
    except Exception as e:
        print(f"Error: {e}")
        return False

def test_batch_insert():
    """Test batch insert to see duplication pattern"""
    print("🔍 Testing Batch Insert")
    
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.insert_duplication_test
        collection = db.batch_insert_test
        
        # Clear collection
        collection.drop()
        
        # Insert 5 documents in sequence
        inserted_ids = []
        for i in range(5):
            doc = {"sequence": i, "test": "batch_insert", "timestamp": time.time()}
            result = collection.insert_one(doc)
            inserted_ids.append(result.inserted_id)
            print(f"Inserted doc {i}: {result.inserted_id}")
        
        # Check final count
        count = collection.count_documents({})
        print(f"Expected: 5, Found: {count}")
        
        # Check for duplicates by sequence number
        for i in range(5):
            seq_count = collection.count_documents({"sequence": i})
            print(f"Sequence {i}: {seq_count} documents")
        
        client.close()
        
        return count == 5
        
    except Exception as e:
        print(f"Error: {e}")
        return False

def test_concurrent_identical_inserts():
    """Test concurrent inserts of identical documents"""
    print("🔍 Testing Concurrent Identical Inserts")
    
    from concurrent.futures import ThreadPoolExecutor
    
    def insert_worker(worker_id):
        try:
            client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
            db = client.insert_duplication_test
            collection = db.concurrent_identical_test
            
            # All workers insert documents with the same content structure
            doc = {"worker_id": worker_id, "shared_field": "SAME_VALUE"}
            result = collection.insert_one(doc)
            client.close()
            
            return str(result.inserted_id)
            
        except Exception as e:
            print(f"Worker {worker_id} error: {e}")
            return None
    
    # Clear collection
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.insert_duplication_test
        collection = db.concurrent_identical_test
        collection.drop()
        client.close()
    except:
        pass
    
    # Run 10 workers
    num_workers = 10
    
    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(insert_worker, i) for i in range(num_workers)]
        results = [future.result() for future in futures]
    
    successful_results = [r for r in results if r is not None]
    
    # Check results
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.insert_duplication_test
        collection = db.concurrent_identical_test
        
        actual_count = collection.count_documents({})
        
        print(f"Workers: {num_workers}")
        print(f"Successful inserts: {len(successful_results)}")
        print(f"Documents in DB: {actual_count}")
        print(f"Unique IDs: {len(set(successful_results))}")
        
        # Check if any worker_id appears multiple times
        for i in range(num_workers):
            worker_count = collection.count_documents({"worker_id": i})
            print(f"Worker {i} documents: {worker_count}")
        
        client.close()
        
        return actual_count == num_workers
        
    except Exception as e:
        print(f"Error: {e}")
        return False

def main():
    print("🔍 Insert Duplication Diagnosis")
    print("=" * 50)
    
    tests = [
        ("Single Insert", test_single_insert),
        ("Batch Insert", test_batch_insert),
        ("Concurrent Identical Inserts", test_concurrent_identical_inserts)
    ]
    
    results = []
    for test_name, test_func in tests:
        print(f"\n{test_name}:")
        result = test_func()
        results.append((test_name, result))
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{status}")
    
    print("\n" + "=" * 50)
    print("📊 DIAGNOSIS RESULTS")
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    print(f"Passed: {passed}/{total}")
    
    for test_name, result in results:
        status = "✅" if result else "❌"
        print(f"{status} {test_name}")
    
    if passed == total:
        print("\n✅ No insert duplication detected")
    else:
        print("\n⚠️  Insert duplication issues found")

if __name__ == "__main__":
    main()
