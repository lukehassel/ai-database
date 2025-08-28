#!/usr/bin/env python3

import time
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_update_one_command():
    print("\n🧪 Testing updateOne command functionality...")
    client = None
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        
        db = client.test_commands
        collection = db.test_update_collection
        
        # 1. Clear collection to ensure clean state
        print("   -> Clearing collection...")
        clear_result = collection.delete_many({})
        print(f"   -> Collection cleared, removed {clear_result.deleted_count} documents")
        
        # 2. Insert test documents
        print("   -> Inserting test documents...")
        test_docs = [
            {"name": "Alice", "age": 25, "city": "New York", "status": "active"},
            {"name": "Bob", "age": 30, "city": "Los Angeles", "status": "active"},
            {"name": "Charlie", "age": 35, "city": "Chicago", "status": "inactive"},
            {"name": "Diana", "age": 28, "city": "New York", "status": "active"},
            {"name": "Eve", "age": 32, "city": "Boston", "status": "active"}
        ]
        
        insert_result = collection.insert_many(test_docs)
        print(f"   -> Inserted {len(insert_result.inserted_ids)} documents")
        
        # 3. Test basic updateOne
        print("   -> Testing basic updateOne...")
        update_result = collection.update_one(
            {"name": "Alice"},
            {"$set": {"age": 26, "updated_at": datetime.now()}}
        )
        
        print(f"   -> Update result: matched={update_result.matched_count}, modified={update_result.modified_count}")
        
        if update_result.matched_count == 1 and update_result.modified_count == 1:
            print("   ✅ PASS: Basic updateOne working correctly")
            basic_update_success = True
        else:
            print("   ❌ FAIL: Basic updateOne not working correctly")
            basic_update_success = False
            
        # 4. Verify the update was applied
        print("   -> Verifying update was applied...")
        updated_doc = collection.find_one({"name": "Alice"})
        if updated_doc and updated_doc["age"] == 26 and "updated_at" in updated_doc:
            print(f"   ✅ PASS: Document updated correctly - Alice's age is now {updated_doc['age']}")
            verify_success = True
        else:
            print(f"   ❌ FAIL: Document update not applied correctly - {updated_doc}")
            verify_success = False
        
        # 5. Test updateOne with filter that matches multiple documents (should only update first)
        print("   -> Testing updateOne with multiple matches...")
        update_result = collection.update_one(
            {"city": "New York"},  # This matches both Alice and Diana
            {"$set": {"city_rank": 1}}
        )
        
        print(f"   -> Update result: matched={update_result.matched_count}, modified={update_result.modified_count}")
        
        if update_result.matched_count == 1 and update_result.modified_count == 1:
            print("   ✅ PASS: updateOne correctly updated only one document")
            multiple_match_success = True
        else:
            print("   ❌ FAIL: updateOne should update only one document")
            multiple_match_success = False
            
        # 6. Verify only one document was updated
        print("   -> Verifying only one document was updated...")
        docs_with_rank = list(collection.find({"city_rank": 1}))
        if len(docs_with_rank) == 1:
            print(f"   ✅ PASS: Only one document has city_rank - {docs_with_rank[0]['name']}")
            single_update_success = True
        else:
            print(f"   ❌ FAIL: Expected 1 document with city_rank, found {len(docs_with_rank)}")
            single_update_success = False
        
        # 7. Test updateOne with no matches
        print("   -> Testing updateOne with no matches...")
        update_result = collection.update_one(
            {"name": "NonExistent"},
            {"$set": {"updated": True}}
        )
        
        print(f"   -> Update result: matched={update_result.matched_count}, modified={update_result.modified_count}")
        
        if update_result.matched_count == 0 and update_result.modified_count == 0:
            print("   ✅ PASS: updateOne correctly handled no matches")
            no_match_success = True
        else:
            print("   ❌ FAIL: updateOne should not update when no documents match")
            no_match_success = False
        
        # 8. Test updateOne with complex filter and update
        print("   -> Testing updateOne with complex operations...")
        update_result = collection.update_one(
            {"age": {"$gte": 30}, "status": "active"},
            {
                "$set": {"category": "senior", "last_updated": datetime.now()},
                "$inc": {"age": 1}
            }
        )
        
        print(f"   -> Update result: matched={update_result.matched_count}, modified={update_result.modified_count}")
        
        if update_result.matched_count == 1 and update_result.modified_count == 1:
            print("   ✅ PASS: Complex updateOne working correctly")
            complex_update_success = True
        else:
            print("   ❌ FAIL: Complex updateOne not working correctly")
            complex_update_success = False
            
        # 9. Verify complex update was applied
        print("   -> Verifying complex update...")
        updated_doc = collection.find_one({"category": "senior"})
        if updated_doc and "last_updated" in updated_doc:
            original_age = next((doc["age"] for doc in test_docs if doc["name"] == updated_doc["name"]), None)
            if original_age and updated_doc["age"] == original_age + 1:
                print(f"   ✅ PASS: Complex update applied correctly - {updated_doc['name']}'s age incremented")
                complex_verify_success = True
            else:
                print(f"   ❌ FAIL: Age increment not applied correctly")
                complex_verify_success = False
        else:
            print(f"   ❌ FAIL: Complex update not applied correctly")
            complex_verify_success = False
        
        # 10. Test updateOne with upsert=False (default)
        print("   -> Testing updateOne with upsert=False...")
        update_result = collection.update_one(
            {"name": "NewPerson"},
            {"$set": {"age": 25}},
            upsert=False
        )
        
        if update_result.matched_count == 0 and update_result.modified_count == 0 and update_result.upserted_id is None:
            print("   ✅ PASS: updateOne with upsert=False correctly handled non-match")
            upsert_false_success = True
        else:
            print("   ❌ FAIL: updateOne with upsert=False should not create new document")
            upsert_false_success = False
        
        # 11. Test updateOne with upsert=True
        print("   -> Testing updateOne with upsert=True...")
        update_result = collection.update_one(
            {"name": "NewPerson"},
            {"$set": {"age": 25, "city": "Seattle", "status": "active"}},
            upsert=True
        )
        
        if update_result.matched_count == 0 and update_result.modified_count == 0 and update_result.upserted_id is not None:
            print(f"   ✅ PASS: updateOne with upsert=True created new document with ID: {update_result.upserted_id}")
            upsert_true_success = True
        else:
            print("   ❌ FAIL: updateOne with upsert=True should create new document")
            upsert_true_success = False
            
        # 12. Verify upserted document exists
        print("   -> Verifying upserted document...")
        upserted_doc = collection.find_one({"name": "NewPerson"})
        if upserted_doc and upserted_doc["age"] == 25 and upserted_doc["city"] == "Seattle":
            print(f"   ✅ PASS: Upserted document exists and is correct")
            upsert_verify_success = True
        else:
            print(f"   ❌ FAIL: Upserted document not found or incorrect")
            upsert_verify_success = False
        
        # 13. Test edge cases
        print("\n   🔍 Testing edge cases...")
        
        # Test with empty update
        print("   -> Testing updateOne with empty update...")
        try:
            update_result = collection.update_one(
                {"name": "Alice"},
                {}
            )
            if update_result.matched_count == 1 and update_result.modified_count == 0:
                print("   ✅ PASS: Empty update handled correctly")
                empty_update_success = True
            else:
                print("   ❌ FAIL: Empty update should match but not modify")
                empty_update_success = False
        except Exception as e:
            print(f"   ⚠️ WARN: Empty update raised exception: {e}")
            empty_update_success = True  # This is acceptable behavior
        
        # 14. Final document count verification
        print("   -> Verifying final document count...")
        final_count = collection.count_documents({})
        expected_count = 6  # 5 original + 1 upserted
        if final_count == expected_count:
            print(f"   ✅ PASS: Final document count correct: {final_count}")
            count_success = True
        else:
            print(f"   ❌ FAIL: Expected {expected_count} documents, found {final_count}")
            count_success = False
        
        # Overall results
        all_tests = [
            basic_update_success,
            verify_success, 
            multiple_match_success,
            single_update_success,
            no_match_success,
            complex_update_success,
            complex_verify_success,
            upsert_false_success,
            upsert_true_success,
            upsert_verify_success,
            empty_update_success,
            count_success
        ]
        
        passed_tests = sum(all_tests)
        total_tests = len(all_tests)
        
        print(f"\n   📊 Results Analysis:")
        print(f"   ✅ Passed: {passed_tests}/{total_tests} tests")
        print(f"   📈 Success Rate: {(passed_tests/total_tests)*100:.1f}%")
        
        if passed_tests == total_tests:
            print("\n   🎉 All updateOne tests PASSED!")
            return True
        else:
            print(f"\n   ⚠️ {total_tests - passed_tests} updateOne tests FAILED!")
            return False
            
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
        import traceback
        traceback.print_exc()
        return False
    finally:
        if client:
            client.close()

if __name__ == "__main__":
    print("🧪 UpdateOne Command Test")
    print("=" * 50)
    
    success = test_update_one_command()
    
    print("\n" + "=" * 50)
    if success:
        print("🎉 UpdateOne Command Test PASSED!")
    else:
        print("❌ UpdateOne Command Test FAILED!")
    
    exit(0 if success else 1)
