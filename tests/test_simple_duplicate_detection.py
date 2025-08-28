#!/usr/bin/env python3
"""
Simple Duplicate Detection Test
Tests the improved duplicate detection logic without extreme concurrency
"""

from pymongo import MongoClient
import time

def create_client():
    """Create MongoDB client with proper error handling"""
    try:
        client = MongoClient('mongodb://localhost:27017/', serverSelectionTimeoutMS=5000)
        client.admin.command('ping')
        return client
    except Exception as e:
        print(f"Failed to connect to MongoDB: {e}")
        return None

def test_basic_duplicate_detection():
    """Test basic duplicate detection functionality"""
    print("🧪 Testing Basic Duplicate Detection...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.basic_duplicate_test
    
    # Clear collection
    collection.delete_many({})
    
    # Test 1: Insert first document
    print("  📝 Inserting first document...")
    doc1 = {'name': 'Alice', 'email': 'alice@example.com', 'age': 25}
    result1 = collection.insert_one(doc1)
    print(f"    ✅ First document inserted with ID: {result1.inserted_id}")
    
    # Test 2: Try to insert duplicate content
    print("  🔍 Testing duplicate content detection...")
    doc2 = {'name': 'Alice', 'email': 'alice@example.com', 'age': 25}
    result2 = collection.insert_one(doc2)
    
    if result2.inserted_id:
        print(f"    ⚠️  Second document inserted with ID: {result2.inserted_id}")
    else:
        print("    ✅ Duplicate content properly rejected")
    
    # Test 3: Check final count
    count = collection.count_documents({})
    print(f"  📊 Final document count: {count}")
    
    if count == 1:
        print("    ✅ Duplicate detection working correctly")
        success = True
    else:
        print(f"    ❌ Expected 1 document, got {count}")
        success = False
    
    client.close()
    return success

def test_multiple_duplicates():
    """Test multiple duplicate scenarios"""
    print("\n🧪 Testing Multiple Duplicate Scenarios...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.multiple_duplicate_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert unique documents
    unique_docs = [
        {'name': 'Bob', 'email': 'bob@example.com', 'age': 30},
        {'name': 'Charlie', 'email': 'charlie@example.com', 'age': 35},
        {'name': 'Diana', 'email': 'diana@example.com', 'age': 28}
    ]
    
    print("  📝 Inserting unique documents...")
    for doc in unique_docs:
        result = collection.insert_one(doc)
        print(f"    ✅ Inserted: {doc['name']} (ID: {result.inserted_id})")
    
    # Try to insert duplicates
    duplicate_docs = [
        {'name': 'Bob', 'email': 'bob@example.com', 'age': 30},  # Exact duplicate
        {'name': 'Charlie', 'email': 'charlie@example.com', 'age': 35},  # Exact duplicate
        {'name': 'Eve', 'email': 'eve@example.com', 'age': 32}  # New unique document
    ]
    
    print("  🔍 Testing duplicate detection...")
    for doc in duplicate_docs:
        result = collection.insert_one(doc)
        if result.inserted_id:
            print(f"    ⚠️  Inserted: {doc.get('name', 'Unknown')} (ID: {result.inserted_id})")
        else:
            print(f"    ✅ Rejected: {doc.get('name', 'Unknown')} (duplicate)")
    
    # Check final count
    count = collection.count_documents({})
    expected_count = 4  # 3 unique + 1 new unique
    print(f"  📊 Final document count: {count} (expected: {expected_count})")
    
    if count == expected_count:
        print("    ✅ Multiple duplicate detection working correctly")
        success = True
    else:
        print(f"    ❌ Expected {expected_count} documents, got {count}")
        success = False
    
    client.close()
    return success

def test_concurrent_duplicates():
    """Test duplicate detection under moderate concurrency"""
    print("\n🧪 Testing Concurrent Duplicate Detection...")
    
    client = create_client()
    if not client:
        return False
    
    db = client.test_database
    collection = db.concurrent_duplicate_test
    
    # Clear collection
    collection.delete_many({})
    
    # Insert initial document
    print("  📝 Inserting initial document...")
    initial_doc = {'name': 'Frank', 'email': 'frank@example.com', 'age': 40}
    result = collection.insert_one(initial_doc)
    print(f"    ✅ Initial document inserted with ID: {result.inserted_id}")
    
    # Try concurrent duplicate insertions
    print("  🔄 Testing concurrent duplicate insertions...")
    import threading
    
    results = []
    def insert_duplicate(worker_id):
        try:
            doc = {'name': 'Frank', 'email': 'frank@example.com', 'age': 40}
            result = collection.insert_one(doc)
            if result.inserted_id:
                results.append(('inserted', worker_id))
            else:
                results.append(('rejected', worker_id))
        except Exception as e:
            results.append(('error', worker_id))
    
    # Start multiple threads
    threads = []
    for i in range(5):
        thread = threading.Thread(target=insert_duplicate, args=(i,))
        threads.append(thread)
        thread.start()
    
    # Wait for all threads to complete
    for thread in threads:
        thread.join()
    
    # Analyze results
    inserted = sum(1 for status, _ in results if status == 'inserted')
    rejected = sum(1 for status, _ in results if status == 'rejected')
    errors = sum(1 for status, _ in results if status == 'error')
    
    print(f"    📊 Results: {inserted} inserted, {rejected} rejected, {errors} errors")
    
    # Check final count
    count = collection.count_documents({})
    print(f"  📊 Final document count: {count}")
    
    if count == 1:
        print("    ✅ Concurrent duplicate detection working correctly")
        success = True
    else:
        print(f"    ❌ Expected 1 document, got {count}")
        success = False
    
    client.close()
    return success

def main():
    """Run all duplicate detection tests"""
    print("🔍 Simple Duplicate Detection Tests")
    print("=" * 50)
    
    tests = [
        ("Basic Duplicate Detection", test_basic_duplicate_detection),
        ("Multiple Duplicates", test_multiple_duplicates),
        ("Concurrent Duplicates", test_concurrent_duplicates)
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
    print("📊 DUPLICATE DETECTION TEST SUMMARY")
    print("=" * 50)
    
    passed = sum(1 for _, success, _ in results if success)
    total = len(results)
    
    for test_name, success, duration in results:
        status = "✅ PASS" if success else "❌ FAIL"
        print(f"{status} {test_name:<25} {duration:>6.2f}s")
    
    print(f"\nOverall: {passed}/{total} tests passed ({passed/total*100:.1f}%)")
    
    if passed == total:
        print("🎉 All duplicate detection tests passed! The race condition is fixed.")
    else:
        print("⚠️  Some duplicate detection tests failed. The race condition may still exist.")
    
    return passed == total

if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
