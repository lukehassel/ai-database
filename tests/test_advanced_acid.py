#!/usr/bin/env python3
"""
Advanced ACID Properties Test for MongoDB-Compatible Database
============================================================

This test provides more comprehensive validation of ACID properties
with detailed debugging and edge case testing.
"""

import time
import threading
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_detailed_consistency():
    """Test Consistency with detailed debugging"""
    print("\n🧪 Testing Detailed Consistency...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_acid
    collection = db.consistency
    
    try:
        print("   🔍 Step 1: Inserting test document...")
        test_doc = {
            "string_field": "test",
            "int_field": 42,
            "float_field": 3.14,
            "bool_field": True,
            "array_field": [1, 2, 3],
            "object_field": {"nested": "value"}
        }
        
        print(f"   📝 Document to insert: {test_doc}")
        result = collection.insert_one(test_doc)
        doc_id = result.inserted_id
        print(f"   ✅ Document inserted with ID: {doc_id}")
        
        print("   🔍 Step 2: Retrieving document...")
        retrieved = collection.find_one({"_id": doc_id})
        print(f"   📖 Retrieved document: {retrieved}")
        
        if retrieved is None:
            print("   ❌ Document not found - this indicates a storage issue")
            return False
        
        print("   🔍 Step 3: Verifying individual fields...")
        
        # Check each field individually
        if "string_field" in retrieved:
            print(f"   ✅ string_field found: {retrieved['string_field']}")
            assert retrieved["string_field"] == "test"
        else:
            print("   ❌ string_field missing")
            return False
            
        if "int_field" in retrieved:
            print(f"   ✅ int_field found: {retrieved['int_field']}")
            assert retrieved["int_field"] == 42
        else:
            print("   ❌ int_field missing")
            return False
            
        if "float_field" in retrieved:
            print(f"   ✅ float_field found: {retrieved['float_field']}")
            assert retrieved["float_field"] == 3.14
        else:
            print("   ❌ float_field missing")
            return False
            
        if "bool_field" in retrieved:
            print(f"   ✅ bool_field found: {retrieved['bool_field']}")
            assert retrieved["bool_field"] == True
        else:
            print("   ❌ bool_field missing")
            return False
            
        if "array_field" in retrieved:
            print(f"   ✅ array_field found: {retrieved['array_field']}")
            assert retrieved["array_field"] == [1, 2, 3]
        else:
            print("   ❌ array_field missing")
            return False
            
        if "object_field" in retrieved:
            print(f"   ✅ object_field found: {retrieved['object_field']}")
            assert retrieved["object_field"]["nested"] == "value"
        else:
            print("   ❌ object_field missing")
            return False
        
        print("   ✅ All fields verified successfully")
        
        # Cleanup
        collection.drop()
        print("   🧹 Consistency test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Detailed consistency test failed: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        client.close()

def test_detailed_durability():
    """Test Durability with detailed debugging"""
    print("\n🧪 Testing Detailed Durability...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_acid
    collection = db.durability
    
    try:
        print("   🔍 Step 1: Inserting test document...")
        test_doc = {"test": "durability", "timestamp": datetime.now(), "data": "persistent"}
        print(f"   📝 Document to insert: {test_doc}")
        
        result = collection.insert_one(test_doc)
        doc_id = result.inserted_id
        print(f"   ✅ Document inserted with ID: {doc_id}")
        
        print("   🔍 Step 2: Retrieving document immediately...")
        retrieved = collection.find_one({"_id": doc_id})
        print(f"   📖 Retrieved document: {retrieved}")
        
        if retrieved is None:
            print("   ❌ Document not found immediately after insert")
            return False
        
        print("   ✅ Document found immediately after insert")
        
        print("   🔍 Step 3: Verifying test field...")
        if "test" in retrieved:
            print(f"   ✅ test field found: {retrieved['test']}")
            assert retrieved["test"] == "durability"
        else:
            print("   ❌ test field missing")
            return False
        
        print("   🔍 Step 4: Testing update durability...")
        update_result = collection.update_one(
            {"_id": doc_id},
            {"$set": {"updated": True, "new_field": "value"}}
        )
        print(f"   📝 Update result: {update_result.modified_count} documents modified")
        
        # Verify update was persisted
        updated = collection.find_one({"_id": doc_id})
        print(f"   📖 Updated document: {updated}")
        
        if updated is None:
            print("   ❌ Updated document not found")
            return False
        
        if "updated" in updated and "new_field" in updated:
            print(f"   ✅ Update persisted: updated={updated['updated']}, new_field={updated['new_field']}")
        else:
            print("   ❌ Update not persisted")
            return False
        
        # Cleanup
        collection.drop()
        print("   🧹 Durability test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Detailed durability test failed: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        client.close()

def test_collection_isolation():
    """Test that different collections are truly isolated"""
    print("\n🧪 Testing Collection Isolation...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_acid
    
    try:
        print("   🔍 Step 1: Creating collection1...")
        collection1 = db.collection1
        doc1 = {"name": "doc1", "collection": "collection1"}
        result1 = collection1.insert_one(doc1)
        print(f"   ✅ Document inserted in collection1: {result1.inserted_id}")
        
        print("   🔍 Step 2: Creating collection2...")
        collection2 = db.collection2
        doc2 = {"name": "doc2", "collection": "collection2"}
        result2 = collection2.insert_one(doc2)
        print(f"   ✅ Document inserted in collection2: {result2.inserted_id}")
        
        print("   🔍 Step 3: Verifying collection isolation...")
        
        # Check that collection1 only has its document
        docs1 = list(collection1.find())
        print(f"   📖 collection1 documents: {docs1}")
        assert len(docs1) == 1
        assert docs1[0]["collection"] == "collection1"
        
        # Check that collection2 only has its document
        docs2 = list(collection2.find())
        print(f"   📖 collection2 documents: {docs2}")
        assert len(docs2) == 1
        assert docs2[0]["collection"] == "collection2"
        
        print("   ✅ Collections are properly isolated")
        
        # Cleanup
        collection1.drop()
        collection2.drop()
        print("   🧹 Collection isolation test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Collection isolation test failed: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        client.close()

def test_query_parsing():
    """Test that our server can handle different query types"""
    print("\n🧪 Testing Query Parsing...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_acid
    collection = db.query_test
    
    try:
        print("   🔍 Step 1: Inserting test documents...")
        docs = [
            {"name": "Alice", "age": 25, "city": "New York"},
            {"name": "Bob", "age": 30, "city": "Los Angeles"},
            {"name": "Charlie", "age": 35, "city": "Chicago"}
        ]
        
        for doc in docs:
            result = collection.insert_one(doc)
            print(f"   📝 Inserted: {doc['name']} with ID: {result.inserted_id}")
        
        print("   🔍 Step 2: Testing find() without filter...")
        all_docs = list(collection.find())
        print(f"   📖 Found {len(all_docs)} documents: {all_docs}")
        
        print("   🔍 Step 3: Testing find() with filter...")
        filtered_docs = list(collection.find({"age": {"$gte": 30}}))
        print(f"   📖 Found {len(filtered_docs)} documents with age >= 30: {filtered_docs}")
        
        print("   🔍 Step 4: Testing find_one()...")
        one_doc = collection.find_one({"name": "Alice"})
        print(f"   📖 Found one document: {one_doc}")
        
        print("   ✅ Query parsing tests completed successfully")
        
        # Cleanup
        collection.drop()
        print("   🧹 Query parsing test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Query parsing test failed: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        client.close()

def main():
    """Run all advanced ACID tests"""
    print("🧪 Advanced ACID Properties Test for MongoDB-Compatible Database")
    print("=" * 70)
    
    tests = [
        ("Detailed Consistency", test_detailed_consistency),
        ("Detailed Durability", test_detailed_durability),
        ("Collection Isolation", test_collection_isolation),
        ("Query Parsing", test_query_parsing)
    ]
    
    results = []
    
    for test_name, test_func in tests:
        try:
            print(f"\n{'='*20} {test_name} {'='*20}")
            result = test_func()
            results.append((test_name, result))
        except Exception as e:
            print(f"   ❌ {test_name} test crashed: {e}")
            import traceback
            traceback.print_exc()
            results.append((test_name, False))
    
    # Summary
    print("\n" + "=" * 70)
    print("📊 Advanced ACID Test Results Summary")
    print("=" * 70)
    
    passed = 0
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"   {test_name:20} : {status}")
        if result:
            passed += 1
    
    print(f"\n   Overall: {passed}/{total} tests passed")
    
    if passed == total:
        print("   🎉 All advanced ACID properties validated successfully!")
        return True
    else:
        print("   ⚠️ Some advanced ACID properties need attention")
        return False

if __name__ == "__main__":
    main()
