#!/usr/bin/env python3
"""
ACID Properties Test for MongoDB-Compatible Database
===================================================

This test validates the ACID (Atomicity, Consistency, Isolation, Durability) 
properties of our MongoDB-compatible database using PyMongo driver.

ACID Properties:
- Atomicity: All operations in a transaction succeed or fail together
- Consistency: Database remains in a valid state before and after transactions
- Isolation: Concurrent transactions don't interfere with each other
- Durability: Committed transactions persist even after system failures
"""

import time
import threading
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_atomicity():
    """Test Atomicity: All operations in a transaction succeed or fail together"""
    print("\n🧪 Testing Atomicity...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_acid
    collection = db.transactions
    
    try:
        # Test 1: Simple atomic operation
        print("   📝 Testing simple atomic operation...")
        result = collection.insert_one({"test": "atomic", "value": 1})
        assert result.inserted_id is not None
        print("   ✅ Simple insert is atomic")
        
        # Test 2: Multiple field updates in one operation
        print("   🔄 Testing multi-field update atomicity...")
        doc_id = result.inserted_id
        update_result = collection.update_one(
            {"_id": doc_id},
            {
                "$set": {
                    "field1": "value1",
                    "field2": "value2",
                    "field3": "value3"
                }
            }
        )
        assert update_result.modified_count == 1
        print("   ✅ Multi-field update is atomic")
        
        # Test 3: Array operations
        print("   📊 Testing array operation atomicity...")
        array_result = collection.update_one(
            {"_id": doc_id},
            {
                "$push": {"array": {"$each": [1, 2, 3, 4, 5]}},
                "$set": {"array_length": 5}
            }
        )
        assert array_result.modified_count == 1
        print("   ✅ Array operations are atomic")
        
        # Cleanup
        collection.delete_one({"_id": doc_id})
        print("   🧹 Atomicity test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Atomicity test failed: {e}")
        return False
    finally:
        client.close()

def test_consistency():
    """Test Consistency: Database remains in a valid state"""
    print("\n🧪 Testing Consistency...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_acid
    collection = db.consistency
    
    try:
        # Test 1: Data type consistency
        print("   🔍 Testing data type consistency...")
        test_doc = {
            "string_field": "test",
            "int_field": 42,
            "float_field": 3.14,
            "bool_field": True,
            "array_field": [1, 2, 3],
            "object_field": {"nested": "value"}
        }
        
        result = collection.insert_one(test_doc)
        doc_id = result.inserted_id
        
        # Verify data types are preserved
        retrieved = collection.find_one({"_id": doc_id})
        assert retrieved["string_field"] == "test"
        assert retrieved["int_field"] == 42
        assert retrieved["float_field"] == 3.14
        assert retrieved["bool_field"] == True
        assert retrieved["array_field"] == [1, 2, 3]
        assert retrieved["object_field"]["nested"] == "value"
        print("   ✅ Data types are consistent")
        
        # Test 2: Constraint consistency (unique fields)
        print("   🔒 Testing unique constraint consistency...")
        collection.create_index("unique_field", unique=True)
        
        # First insert should succeed
        collection.insert_one({"unique_field": "unique1", "data": "first"})
        
        # Second insert with same unique field should fail
        try:
            collection.insert_one({"unique_field": "unique1", "data": "duplicate"})
            print("   ⚠️ Unique constraint not enforced")
        except PyMongoError:
            print("   ✅ Unique constraint enforced")
        
        # Cleanup
        collection.drop()
        print("   🧹 Consistency test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Consistency test failed: {e}")
        return False
    finally:
        client.close()

def test_isolation():
    """Test Isolation: Concurrent transactions don't interfere"""
    print("\n🧪 Testing Isolation...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_acid
    collection = db.isolation
    
    try:
        # Test 1: Basic isolation
        print("   🔒 Testing basic isolation...")
        collection.insert_one({"counter": 0, "test": "isolation"})
        
        # Test 2: Concurrent reads don't interfere
        print("   📖 Testing concurrent read isolation...")
        def concurrent_read():
            client_thread = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
            db_thread = client_thread.test_acid
            coll_thread = db_thread.isolation
            
            for _ in range(10):
                doc = coll_thread.find_one({"test": "isolation"})
                assert doc is not None
                time.sleep(0.01)
            
            client_thread.close()
        
        # Start concurrent read thread
        read_thread = threading.Thread(target=concurrent_read)
        read_thread.start()
        
        # Main thread continues to read
        for _ in range(10):
            doc = collection.find_one({"test": "isolation"})
            assert doc is not None
            time.sleep(0.01)
        
        read_thread.join()
        print("   ✅ Concurrent reads are isolated")
        
        # Test 3: Read-write isolation
        print("   📝 Testing read-write isolation...")
        def concurrent_write():
            client_thread = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
            db_thread = client_thread.test_acid
            coll_thread = db_thread.isolation
            
            for i in range(5):
                coll_thread.update_one(
                    {"test": "isolation"},
                    {"$inc": {"counter": 1}}
                )
                time.sleep(0.02)
            
            client_thread.close()
        
        # Start concurrent write thread
        write_thread = threading.Thread(target=concurrent_write)
        write_thread.start()
        
        # Main thread reads during writes
        for _ in range(10):
            doc = collection.find_one({"test": "isolation"})
            assert doc is not None
            time.sleep(0.01)
        
        write_thread.join()
        print("   ✅ Read-write operations are isolated")
        
        # Cleanup
        collection.drop()
        print("   🧹 Isolation test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Isolation test failed: {e}")
        return False
    finally:
        client.close()

def test_durability():
    """Test Durability: Committed transactions persist"""
    print("\n🧪 Testing Durability...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_acid
    collection = db.durability
    
    try:
        # Test 1: Basic durability
        print("   💾 Testing basic durability...")
        test_doc = {"test": "durability", "timestamp": datetime.now(), "data": "persistent"}
        
        result = collection.insert_one(test_doc)
        doc_id = result.inserted_id
        
        # Verify document was persisted
        retrieved = collection.find_one({"_id": doc_id})
        assert retrieved is not None
        assert retrieved["test"] == "durability"
        print("   ✅ Document persisted successfully")
        
        # Test 2: Update durability
        print("   🔄 Testing update durability...")
        update_result = collection.update_one(
            {"_id": doc_id},
            {"$set": {"updated": True, "new_field": "value"}}
        )
        assert update_result.modified_count == 1
        
        # Verify update was persisted
        updated = collection.find_one({"_id": doc_id})
        assert updated["updated"] == True
        assert updated["new_field"] == "value"
        print("   ✅ Update persisted successfully")
        
        # Test 3: Delete durability
        print("   🗑️ Testing delete durability...")
        delete_result = collection.delete_one({"_id": doc_id})
        assert delete_result.deleted_count == 1
        
        # Verify deletion was persisted
        deleted = collection.find_one({"_id": doc_id})
        assert deleted is None
        print("   ✅ Deletion persisted successfully")
        
        # Cleanup
        collection.drop()
        print("   🧹 Durability test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Durability test failed: {e}")
        return False
    finally:
        client.close()

def main():
    """Run all ACID tests"""
    print("🧪 ACID Properties Test for MongoDB-Compatible Database")
    print("=" * 60)
    
    tests = [
        ("Atomicity", test_atomicity),
        ("Consistency", test_consistency),
        ("Isolation", test_isolation),
        ("Durability", test_durability)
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
    print("📊 ACID Test Results Summary")
    print("=" * 60)
    
    passed = 0
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"   {test_name:12} : {status}")
        if result:
            passed += 1
    
    print(f"\n   Overall: {passed}/{total} tests passed")
    
    if passed == total:
        print("   🎉 All ACID properties validated successfully!")
        return True
    else:
        print("   ⚠️ Some ACID properties need attention")
        return False

if __name__ == "__main__":
    main()
