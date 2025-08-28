#!/usr/bin/env python3
"""
Test the exact concurrent insert scenario from the original race condition test
"""

import pymongo
import threading
import time
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

def test_exact_original_scenario():
    """Replicate the exact concurrent insert test from the original race condition test"""
    print("🔍 Testing Exact Original Concurrent Insert Scenario")
    
    def connect():
        """Create a new MongoDB connection (copied from original)"""
        try:
            client = pymongo.MongoClient(
                'mongodb://localhost:27017/', 
                serverSelectionTimeoutMS=5000,
                maxPoolSize=50,  # Allow many concurrent connections
                waitQueueTimeoutMS=10000
            )
            # Test connection
            client.admin.command('ping')
            return client
        except Exception as e:
            raise Exception(f"Failed to connect to MongoDB: {e}")
    
    def insert_worker(worker_id, num_docs):
        """Exact copy of insert_worker from original test"""
        try:
            client = connect()
            db = client["race_test_db"]  # Same DB name as original
            collection = db.concurrent_inserts  # Same collection name
            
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
            print(f"Worker {worker_id} error: {e}")
            return worker_id, 0
    
    # Clear the collection first
    try:
        client = connect()
        db = client["race_test_db"]
        collection = db.concurrent_inserts
        collection.drop()
        client.close()
    except:
        pass
    
    # Exact same parameters as original test
    num_workers = 10
    docs_per_worker = 50
    
    print(f"Starting {num_workers} workers, {docs_per_worker} docs each")
    print(f"Expected total: {num_workers * docs_per_worker}")
    
    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [
            executor.submit(insert_worker, worker_id, docs_per_worker)
            for worker_id in range(num_workers)
        ]
        
        results = [future.result() for future in as_completed(futures)]
    
    # Verify all documents were inserted correctly
    try:
        client = connect()
        db = client["race_test_db"]
        collection = db.concurrent_inserts
        
        total_docs = collection.count_documents({})
        expected_docs = num_workers * docs_per_worker
        
        print(f"Expected documents: {expected_docs}")
        print(f"Actual documents: {total_docs}")
        print(f"Ratio: {total_docs / expected_docs if expected_docs > 0 else 0:.1f}x")
        
        # Check for duplicates like in original test
        pipeline = [
            {"$group": {"_id": {"worker_id": "$worker_id", "doc_number": "$doc_number"}, "count": {"$sum": 1}}},
            {"$match": {"count": {"$gt": 1}}}
        ]
        duplicates = list(collection.aggregate(pipeline))
        print(f"Content duplicates found: {len(duplicates)}")
        
        # Check worker distribution
        for worker_id in range(num_workers):
            worker_docs = collection.count_documents({"worker_id": worker_id})
            print(f"Worker {worker_id}: {worker_docs} docs (expected: {docs_per_worker})")
        
        client.close()
        
        if total_docs != expected_docs:
            print(f"❌ RACE CONDITION: Expected {expected_docs}, found {total_docs}")
            return False
        elif len(duplicates) > 0:
            print(f"❌ DUPLICATE CONTENT: Found {len(duplicates)} duplicates")
            return False
        else:
            print("✅ Test passed - no race conditions detected")
            return True
            
    except Exception as e:
        print(f"❌ Error checking results: {e}")
        return False

def main():
    print("🔍 Isolated Concurrent Insert Test")
    print("Replicating exact scenario from failing race condition test")
    print("=" * 70)
    
    success = test_exact_original_scenario()
    
    print("\n" + "=" * 70)
    if success:
        print("✅ SUCCESS: No race conditions in isolated test")
        print("The 4x multiplication issue may be caused by test interaction")
    else:
        print("❌ FAILURE: Race condition reproduced in isolated test")
        print("The issue is in the core concurrent insert logic")

if __name__ == "__main__":
    main()
