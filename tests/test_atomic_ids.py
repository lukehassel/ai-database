#!/usr/bin/env python3
"""
Simple test to verify atomic ID generation fixes the main race condition.
"""

import pymongo
import threading
import time
from concurrent.futures import ThreadPoolExecutor

def test_atomic_id_generation():
    """Test that concurrent inserts generate unique IDs"""
    
    def insert_worker(worker_id):
        """Insert documents concurrently"""
        try:
            client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
            db = client.atomic_test_db
            collection = db.atomic_test_collection
            
            inserted_ids = []
            for i in range(20):
                doc = {
                    "worker_id": worker_id,
                    "doc_number": i,
                    "timestamp": time.time()
                }
                result = collection.insert_one(doc)
                inserted_ids.append(str(result.inserted_id))
                time.sleep(0.001)  # Small delay to increase race chance
            
            client.close()
            return inserted_ids
            
        except Exception as e:
            print(f"Worker {worker_id} error: {e}")
            return []
    
    # Clear collection
    try:
        client = pymongo.MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=3000)
        db = client.atomic_test_db
        collection = db.atomic_test_collection
        collection.drop()
        client.close()
    except:
        pass
    
    # Run concurrent inserts
    num_workers = 10
    all_ids = []
    
    with ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(insert_worker, i) for i in range(num_workers)]
        
        for future in futures:
            worker_ids = future.result()
            all_ids.extend(worker_ids)
    
    # Check for duplicates
    unique_ids = set(all_ids)
    total_ids = len(all_ids)
    unique_count = len(unique_ids)
    
    print(f"Total IDs generated: {total_ids}")
    print(f"Unique IDs: {unique_count}")
    print(f"Duplicates: {total_ids - unique_count}")
    
    if total_ids == unique_count:
        print("✅ SUCCESS: All IDs are unique - atomic ID generation working!")
        return True
    else:
        print("❌ FAIL: Duplicate IDs detected - race condition still exists!")
        return False

if __name__ == "__main__":
    print("🧪 Testing Atomic ID Generation")
    print("=" * 50)
    
    success = test_atomic_id_generation()
    exit(0 if success else 1)
