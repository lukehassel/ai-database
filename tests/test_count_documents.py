#!/usr/bin/env python3

import time
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_count_documents():
    print("\n🧪 Testing count_documents functionality...")
    client = None
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        
        db = client.test_commands
        collection = db.test_count_collection
        
        # 1. Clear collection to ensure clean state
        print("   -> Clearing collection...")
        clear_result = collection.delete_many({})
        print(f"   -> Collection cleared, removed {clear_result.deleted_count} documents")
        
        # 2. Verify collection is empty
        initial_count = collection.count_documents({})
        print(f"   -> Initial count: {initial_count}")
        
        # 3. Insert some test documents
        print("   -> Inserting test documents...")
        docs_to_insert = [
            {"name": "doc1", "category": "A", "value": 10},
            {"name": "doc2", "category": "B", "value": 20},
            {"name": "doc3", "category": "A", "value": 30},
            {"name": "doc4", "category": "C", "value": 40},
            {"name": "doc5", "category": "A", "value": 50}
        ]
        
        for i, doc in enumerate(docs_to_insert):
            result = collection.insert_one(doc)
            print(f"   -> Inserted doc {i+1}: {result.inserted_id}")
        
        # 4. Test count_documents with empty filter (should count all)
        print("   -> Testing count_documents({})...")
        total_count = collection.count_documents({})
        print(f"   -> Total documents: {total_count}")
        
        # 5. Test count_documents with filter
        print("   -> Testing count_documents with filter...")
        category_a_count = collection.count_documents({"category": "A"})
        print(f"   -> Category A documents: {category_a_count}")
        
        category_b_count = collection.count_documents({"category": "B"})
        print(f"   -> Category B documents: {category_b_count}")
        
        # 6. Test find() to verify documents exist
        print("   -> Verifying with find()...")
        all_docs = list(collection.find({}))
        print(f"   -> find() returned {len(all_docs)} documents")
        for doc in all_docs:
            print(f"      - {doc}")
        
        # 7. Test estimated_document_count (if available)
        try:
            estimated_count = collection.estimated_document_count()
            print(f"   -> estimated_document_count(): {estimated_count}")
        except Exception as e:
            print(f"   -> estimated_document_count() not available: {e}")
        
        # 8. Results analysis
        print("\n   📊 Results Analysis:")
        print(f"   -> Documents inserted: {len(docs_to_insert)}")
        print(f"   -> count_documents({{}}): {total_count}")
        print(f"   -> find() count: {len(all_docs)}")
        print(f"   -> count_documents({{'category': 'A'}}): {category_a_count}")
        print(f"   -> Expected category A: 3")
        
        # Validate results
        success = True
        if total_count != len(docs_to_insert):
            print(f"   ❌ FAIL: count_documents total mismatch. Expected {len(docs_to_insert)}, got {total_count}")
            success = False
        else:
            print(f"   ✅ PASS: count_documents total correct")
            
        if category_a_count != 3:
            print(f"   ❌ FAIL: count_documents category filter mismatch. Expected 3, got {category_a_count}")
            success = False
        else:
            print(f"   ✅ PASS: count_documents filter correct")
            
        if len(all_docs) != len(docs_to_insert):
            print(f"   ❌ FAIL: find() count mismatch. Expected {len(docs_to_insert)}, got {len(all_docs)}")
            success = False
        else:
            print(f"   ✅ PASS: find() count correct")
        
        if success:
            print("\n   🎉 All count_documents tests PASSED!")
        else:
            print("\n   ⚠️ Some count_documents tests FAILED!")
            
        return success
        
    except ConnectionFailure as e:
        print(f"   ❌ Connection to MongoDB failed: {e}")
        return False
    except ServerSelectionTimeoutError as e:
        print(f"   ❌ Server selection timed out: {e}")
        return False
    except PyMongoError as e:
        print(f"   ❌ PyMongo error: {e}")
        return False
    except Exception as e:
        print(f"   ❌ An unexpected error occurred: {e}")
        return False
    finally:
        if client:
            client.close()

if __name__ == "__main__":
    print("🧪 Count Documents Test")
    print("=" * 50)
    
    success = test_count_documents()
    
    print("\n" + "=" * 50)
    if success:
        print("🎉 Count Documents Test PASSED!")
    else:
        print("❌ Count Documents Test FAILED!")
    
    exit(0 if success else 1)
