
import time
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_delete_one_debug():
    print("\n🧪 Debugging delete_one command...")
    client = None
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        db = client.test_commands
        collection = db.test_collection_delete_debug

        # 1. Clear collection to ensure clean state
        print("   -> Clearing collection...")
        collection.delete_many({})
        print("   -> Collection cleared.")

        # 2. Insert a specific document to delete
        test_doc = {"test": "delete_one_target", "unique_id": "delete_me_123", "value": "target_document"}
        print(f"   -> Inserting document: {test_doc}")
        insert_result = collection.insert_one(test_doc)
        inserted_id = insert_result.inserted_id
        print(f"   -> Document inserted with ID: {inserted_id}")

        # 3. Verify insertion
        found_doc_before_delete = collection.find_one({"unique_id": "delete_me_123"})
        if found_doc_before_delete:
            print(f"   -> Document found before delete: {found_doc_before_delete}")
        else:
            print("   -> ERROR: Document not found after insert!")
            assert False, "Document not found after insert"

        # 4. Now delete the specific document using delete_one
        print("   -> Attempting to delete document with unique_id: 'delete_me_123'")
        delete_result = collection.delete_one({"unique_id": "delete_me_123"})
        deleted_count = delete_result.deleted_count
        print(f"   -> delete_one reported deleted_count: {deleted_count}")

        # 5. Verify the document was deleted by trying to find it
        remaining_doc = collection.find_one({"unique_id": "delete_me_123"})
        
        if deleted_count == 1 and remaining_doc is None:
            print("   ✅ delete_one succeeded: deleted 1 document, verified document removal.")
            assert True
        else:
            print(f"   ❌ delete_one failed: deleted {deleted_count} documents, document still exists: {remaining_doc is not None}")
            assert False, "delete_one verification failed"

    except ConnectionFailure as e:
        print(f"   ❌ Connection to MongoDB failed: {e}")
        assert False, f"Connection failed: {e}"
    except ServerSelectionTimeoutError as e:
        print(f"   ❌ Server selection timed out: {e}")
        assert False, f"Server selection timed out: {e}"
    except PyMongoError as e:
        print(f"   ❌ PyMongo error: {e}")
        assert False, f"PyMongo error: {e}"
    except Exception as e:
        print(f"   ❌ An unexpected error occurred: {e}")
        assert False, "Unexpected error: {e}"
    finally:
        if client:
            client.close()

if __name__ == "__main__":
    test_delete_one_debug()
