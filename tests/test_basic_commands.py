#!/usr/bin/env python3
import time
import signal
import threading
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

class TimeoutError(Exception):
    pass

def timeout_handler(signum, frame):
    raise TimeoutError("Operation timed out")

def run_with_timeout(func, timeout_seconds=10):
    """Run a function with a timeout"""
    result = [None]
    exception = [None]
    
    def target():
        try:
            result[0] = func()
        except Exception as e:
            exception[0] = e
    
    thread = threading.Thread(target=target)
    thread.daemon = True
    thread.start()
    thread.join(timeout_seconds)
    
    if thread.is_alive():
        print(f"   ⏰ Operation timed out after {timeout_seconds} seconds")
        return None, TimeoutError(f"Operation timed out after {timeout_seconds} seconds")
    
    if exception[0]:
        return None, exception[0]
    
    return result[0], None

def test_connection():
    """Test basic connection and isMaster"""
    print("\n🧪 Testing connection and isMaster...")
    
    def connect_test():
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        # Test isMaster command
        result = client.admin.command('isMaster')
        client.close()
        return result
    
    result, error = run_with_timeout(connect_test, 5)
    if error:
        print(f"   ❌ Connection test failed: {error}")
        return False
    else:
        print(f"   ✅ Connected successfully. isMaster: {result.get('ismaster', False)}")
        return True

def test_clear_collection():
    """Clear collection before testing"""
    print("\n🧪 Clearing collection for fresh start...")
    
    def clear_test():
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        db = client.test_commands
        collection = db.test_collection
        result = collection.delete_many({})
        client.close()
        return result.deleted_count
    
    result, error = run_with_timeout(clear_test, 8)
    if error:
        print(f"   ❌ Collection clear failed: {error}")
        return False
    else:
        print(f"   ✅ Collection cleared, removed {result} documents")
        return True

def test_insert_test_data():
    """Insert test data for deletion testing"""
    print("\n🧪 Inserting test data for deletion test...")
    
    def insert_test_data():
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        db = client.test_commands
        collection = db.test_collection
        
        # Insert multiple test documents
        test_docs = [
            {"name": "Alice", "age": 25, "test_type": "deletion_test"},
            {"name": "Bob", "age": 30, "test_type": "deletion_test"},
            {"name": "Charlie", "age": 35, "test_type": "deletion_test"},
            {"name": "Diana", "age": 28, "test_type": "deletion_test"}
        ]
        
        result = collection.insert_many(test_docs)
        client.close()
        return len(result.inserted_ids)
    
    result, error = run_with_timeout(insert_test_data, 8)
    if error:
        print(f"   ❌ Test data insertion failed: {error}")
        return False
    else:
        print(f"   ✅ Test data inserted successfully, added {result} documents")
        return True

def test_delete_many_with_data():
    """Test delete_many command on the inserted test data"""
    print("\n🧪 Testing delete_many with test data...")
    
    def delete_test():
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=3000, 
                           directConnection=True,
                           socketTimeoutMS=3000)
        db = client.test_commands
        collection = db.test_collection
        
        # Delete all documents with test_type: "deletion_test"
        result = collection.delete_many({"test_type": "deletion_test"})
        client.close()
        return result.deleted_count
    
    result, error = run_with_timeout(delete_test, 8)
    if error:
        print(f"   ❌ delete_many test failed: {error}")
        return False
    else:
        print(f"   ✅ delete_many succeeded, deleted {result} documents")
        return True

def test_verify_deletion():
    """Verify that the test data has been deleted"""
    print("\n🧪 Verifying data has been deleted...")
    
    def verify_test():
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        db = client.test_commands
        collection = db.test_collection
        
        # Count remaining documents with test_type: "deletion_test"
        remaining_count = collection.count_documents({"test_type": "deletion_test"})
        
        # Also get total document count
        total_count = collection.count_documents({})
        
        client.close()
        return {"remaining": remaining_count, "total": total_count}
    
    result, error = run_with_timeout(verify_test, 8)
    if error:
        print(f"   ❌ Verification test failed: {error}")
        return False
    else:
        remaining = result["remaining"]
        total = result["total"]
        if remaining == 0:
            print(f"   ✅ Verification successful: 0 test documents remain, {total} total documents in collection")
            return True
        else:
            print(f"   ❌ Verification failed: {remaining} test documents still exist, {total} total documents in collection")
            return False

def test_insert_one():
    """Test single document insert"""
    print("\n🧪 Testing insert_one command...")
    
    def insert_test():
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        db = client.test_commands
        collection = db.test_collection
        result = collection.insert_one({"test": "insert_one", "value": "single"})
        client.close()
        return result.inserted_id
    
    result, error = run_with_timeout(insert_test, 8)
    if error:
        print(f"   ❌ insert_one test failed: {error}")
        return False
    else:
        print(f"   ✅ insert_one succeeded, ID: {result}")
        return True

def test_insert_many():
    """Test insert_many command"""
    print("\n🧪 Testing insert_many command...")
    
    def insert_many_test():
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        db = client.test_commands
        collection = db.test_collection
        docs = [
            {"test": "insert_many", "value": 1},
            {"test": "insert_many", "value": 2}
        ]
        result = collection.insert_many(docs)
        client.close()
        return len(result.inserted_ids)
    
    result, error = run_with_timeout(insert_many_test, 8)
    if error:
        print(f"   ❌ insert_many test failed: {error}")
        return False
    else:
        print(f"   ✅ insert_many succeeded, inserted {result} documents")
        return True

def test_count_documents():
    """Test count_documents command"""
    print("\n🧪 Testing count_documents command...")
    
    def count_test():
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        db = client.test_commands
        collection = db.test_collection
        result = collection.count_documents({})
        client.close()
        return result
    
    result, error = run_with_timeout(count_test, 8)
    if error:
        print(f"   ❌ count_documents test failed: {error}")
        return False
    else:
        print(f"   ✅ count_documents succeeded, count: {result}")
        return True

def test_find():
    """Test find command"""
    print("\n🧪 Testing find command...")
    
    def find_test():
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        db = client.test_commands
        collection = db.test_collection
        cursor = collection.find({})
        docs = list(cursor)
        client.close()
        return len(docs)
    
    result, error = run_with_timeout(find_test, 8)
    if error:
        print(f"   ❌ find test failed: {error}")
        return False
    else:
        print(f"   ✅ find succeeded, found {result} documents")
        return True

def test_delete_one():
    """Test delete_one command"""
    print("\n🧪 Testing delete_one command...")
    
    def delete_one_test():
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        db = client.test_commands
        collection = db.test_collection
        
        # First, insert a specific document to delete
        test_doc = {"test": "delete_one_target", "unique_id": "delete_me_123", "value": "target_document"}
        insert_result = collection.insert_one(test_doc)
        inserted_id = insert_result.inserted_id
        
        # Now delete the specific document using delete_one
        delete_result = collection.delete_one({"unique_id": "delete_me_123"})
        deleted_count = delete_result.deleted_count
        
        # Verify the document was deleted by trying to find it
        remaining_doc = collection.find_one({"unique_id": "delete_me_123"})
        
        client.close()
        return {
            "inserted_id": str(inserted_id), 
            "deleted_count": deleted_count,
            "document_found": remaining_doc is not None
        }
    
    result, error = run_with_timeout(delete_one_test, 8)
    if error:
        print(f"   ❌ delete_one test failed: {error}")
        return False
    else:
        deleted_count = result["deleted_count"]
        document_found = result["document_found"]
        inserted_id = result["inserted_id"]
        
        if deleted_count == 1 and not document_found:
            print(f"   ✅ delete_one succeeded: deleted {deleted_count} document, verified document removal")
            return True
        else:
            print(f"   ❌ delete_one failed: deleted {deleted_count} documents, document still exists: {document_found}")
            return False

if __name__ == "__main__":
    print("🧪 MongoDB Basic Commands Test with Timeouts")
    print("=" * 50)
    
    tests = [
        test_connection,
        test_clear_collection,
        test_insert_test_data,
        test_delete_many_with_data,
        test_verify_deletion,
        test_insert_one,
        test_insert_many,
        test_count_documents,
        test_find,
        test_delete_one,
    ]
    
    passed = 0
    total = len(tests)
    
    for test_func in tests:
        try:
            if test_func():
                passed += 1
        except Exception as e:
            print(f"   ❌ Test {test_func.__name__} crashed: {e}")
    
    print("\n" + "=" * 50)
    print(f"📊 Results: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 All tests passed!")
        exit(0)
    else:
        print("⚠️ Some tests failed")
        exit(1)
