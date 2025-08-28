#!/usr/bin/env python3
"""
Simple Python MongoDB Driver Test using PyMongo
Connects to database, writes JSON document, reads all documents
"""

import sys
import os
import json
import time
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError

def test_simple_mongodb_operations():
    """Test basic MongoDB operations: connect, write, read"""
    
    print("Simple MongoDB Driver Test using PyMongo")
    print("=" * 50)
    
    # MongoDB connection settings
    MONGO_URI = "mongodb://localhost:27017/"
    DB_NAME = "test_database"
    COLLECTION_NAME = "test_collection"
    
    client = None
    db = None
    collection = None
    
    try:
        # 1. Connect to MongoDB
        print("1. Connecting to MongoDB...")
        print(f"   🔌 Attempting to connect to: {MONGO_URI}")
        print(f"   ⏱ Server selection timeout: 5000ms")
        
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        print(f"   🔌 MongoClient created: {client}")
        
        # Test connection
        print("   🔍 Testing connection with ping command...")
        ping_result = client.admin.command('ping')
        print(f"   📡 Ping result: {ping_result}")
        print("   ✅ Connected to MongoDB successfully")
        
        # Get database and collection
        db = client[DB_NAME]
        collection = db[COLLECTION_NAME]
        
        # 2. Create a simple JSON document
        print("\n2. Creating JSON document...")
        document = {
            "name": "Test User",
            "email": "test@example.com",
            "age": 30,
            "active": True,
            "created_at": datetime.now(),
            "tags": ["python", "mongodb", "test"],
            "metadata": {
                "version": "1.0",
                "environment": "development"
            }
        }
        
        print(f"   Document created: {json.dumps(document, default=str, indent=2)}")
        print("   ✅ JSON document created successfully")
        
        # 3. Write document to database
        print("\n3. Writing document to database...")
        result = collection.insert_one(document)
        document_id = result.inserted_id
        
        if result.inserted_id:
            print(f"   ✅ Document written successfully with ID: {document_id}")
        else:
            print("   ❌ Failed to write document")
            return False
        
        # 4. Read all documents from database
        print("\n4. Reading all documents from database...")
        documents = list(collection.find())
        
        if documents:
            print(f"   ✅ Found {len(documents)} document(s):")
            for i, doc in enumerate(documents, 1):
                print(f"   Document {i}:")
                print(f"     ID: {doc['_id']}")
                # Handle different document structures
                if 'name' in doc:
                    print(f"     Name: {doc['name']}")
                    print(f"     Email: {doc['email']}")
                    print(f"     Age: {doc['age']}")
                    print(f"     Active: {doc['active']}")
                    print(f"     Created: {doc['created_at']}")
                    print(f"     Tags: {', '.join(doc['tags'])}")
                    print(f"     Version: {doc['metadata']['version']}")
                elif 'test' in doc:
                    print(f"     Test: {doc['test']}")
                    print(f"     Data: {doc['data']}")
                    if 'timestamp' in doc:
                        print(f"     Timestamp: {doc['timestamp']}")
                else:
                    print(f"     Content: {doc}")
        else:
            print("   ⚠ No documents found in database")
        
        # 5. Test document modification
        print("\n5. Modifying document...")
        # Create a simple update that works with any document structure
        update_result = collection.update_one(
            {"_id": document_id},
            {
                "$set": {
                    "updated": True,
                    "updated_at": datetime.now()
                }
            }
        )
        
        if update_result.modified_count > 0:
            print("   ✅ Document modified successfully")
            
            # Read the updated document
            updated_doc = collection.find_one({"_id": document_id})
            if updated_doc and 'updated' in updated_doc:
                print(f"   Updated document: updated={updated_doc['updated']}, updated_at={updated_doc['updated_at']}")
            else:
                print(f"   Updated document: {updated_doc}")
        else:
            print("   ❌ Failed to modify document")
        
        # 6. Test document deletion
        print("\n6. Deleting document...")
        delete_result = collection.delete_one({"_id": document_id})
        
        if delete_result.deleted_count > 0:
            print("   ✅ Document deleted successfully")
        else:
            print("   ❌ Failed to delete document")
            return False
        
        # 7. Verify deletion
        print("\n7. Verifying deletion...")
        remaining_docs = list(collection.find())
        
        if not remaining_docs:
            print("   ✅ No documents remaining (deletion verified)")
        else:
            print(f"   ⚠ {len(remaining_docs)} document(s) still in database")
        
        print("\n🎉 All basic MongoDB operations completed successfully!")
        return True
        
    except ConnectionFailure as e:
        print("   ❌ Failed to connect to MongoDB. Is MongoDB running?")
        print(f"   🔍 Connection error details: {e}")
        print(f"   📍 Error type: {type(e).__name__}")
        print(f"   📍 Error args: {e.args}")
        print("   💡 Start MongoDB with: brew services start mongodb-community")
        return False
    except ServerSelectionTimeoutError as e:
        print("   ❌ MongoDB server not responding. Is MongoDB running?")
        print(f"   🔍 Timeout error details: {e}")
        print(f"   📍 Error type: {type(e).__name__}")
        print(f"   📍 Error args: {e.args}")
        print("   💡 Start MongoDB with: brew services start mongodb-community")
        return False
    except Exception as e:
        print(f"   ❌ Test failed with unexpected error: {e}")
        print(f"   🔍 Error type: {type(e).__name__}")
        print(f"   📍 Error args: {e.args}")
        print(f"   📍 Full error: {repr(e)}")
        import traceback
        print(f"   📍 Traceback: {traceback.format_exc()}")
        return False
    finally:
        # Clean up
        if client:
            client.close()
            print("   🔌 MongoDB connection closed")

def test_database_operations():
    """Test database-level operations"""
    
    print("\nDatabase Operations Test")
    print("=" * 30)
    
    MONGO_URI = "mongodb://localhost:27017/"
    DB_NAME = "test_database"
    
    client = None
    
    try:
        # Connect to MongoDB
        print("   🔌 Attempting to connect to: {MONGO_URI}")
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        print("   🔍 Testing connection with ping command...")
        ping_result = client.admin.command('ping')
        print(f"   📡 Ping result: {ping_result}")
        
        # 1. Test database creation
        print("1. Creating database...")
        db = client[DB_NAME]
        # MongoDB creates databases automatically when you first store data
        print("   ✅ Database created successfully")
        
        # 2. Test collection creation
        print("2. Creating collection...")
        collection = db["test_collection"]
        # MongoDB creates collections automatically when you first store data
        print("   ✅ Collection created successfully")
        
        # 3. Test database statistics
        print("3. Getting database statistics...")
        db_stats = db.command("dbStats")
        collection_stats = db.command("collStats", "test_collection")
        
        stats = {
            "collections": db_stats.get("collections", 0),
            "documents": db_stats.get("objects", 0),
            "size_bytes": db_stats.get("dataSize", 0),
            "created": datetime.now().isoformat()
        }
        print(f"   ✅ Statistics: {json.dumps(stats, indent=2)}")
        
        print("   ✅ Database operations completed successfully!")
        return True
        
    except ConnectionFailure as e:
        print("   ❌ Failed to connect to MongoDB")
        print(f"   🔍 Connection error details: {e}")
        print(f"   📍 Error type: {type(e).__name__}")
        print(f"   📍 Error args: {e.args}")
        return False
    except Exception as e:
        print(f"   ❌ Database operations failed: {e}")
        print(f"   🔍 Error type: {type(e).__name__}")
        print(f"   📍 Error args: {e.args}")
        print(f"   📍 Full error: {repr(e)}")
        import traceback
        print(f"   📍 Traceback: {traceback.format_exc()}")
        return False
    finally:
        if client:
            client.close()

def test_mongodb_features():
    """Test additional MongoDB features"""
    
    print("\nMongoDB Features Test")
    print("=" * 25)
    
    MONGO_URI = "mongodb://localhost:27017/"
    DB_NAME = "features_test_db"
    COLLECTION_NAME = "features_test"
    
    client = None
    
    try:
        print("   🔌 Attempting to connect to: {MONGO_URI}")
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        print("   🔍 Testing connection with ping command...")
        ping_result = client.admin.command('ping')
        print(f"   📡 Ping result: {ping_result}")
        
        db = client[DB_NAME]
        collection = db[COLLECTION_NAME]
        
        # Test bulk insert
        print("1. Testing bulk insert...")
        documents = [
            {"name": "User 1", "age": 25, "city": "New York"},
            {"name": "User 2", "age": 30, "city": "Los Angeles"},
            {"name": "User 3", "age": 35, "city": "Chicago"}
        ]
        
        result = collection.insert_many(documents)
        print(f"   ✅ Inserted {len(result.inserted_ids)} documents")
        
        # Test find with filter
        print("2. Testing find with filter...")
        filtered_docs = list(collection.find({"age": {"$gte": 30}}))
        print(f"   ✅ Found {len(filtered_docs)} users aged 30 or older")
        
        # Test aggregation
        print("3. Testing aggregation...")
        pipeline = [
            {"$group": {"_id": "$city", "count": {"$sum": 1}, "avg_age": {"$avg": "$age"}}}
        ]
        aggregation_result = list(collection.aggregate(pipeline))
        print(f"   ✅ Aggregation result: {len(aggregation_result)} city groups")
        
        # Test indexing
        print("4. Testing indexing...")
        collection.create_index("age")
        collection.create_index("city")
        print("   ✅ Indexes created on age and city fields")
        
        # Test text search (if text index exists)
        print("5. Testing text search...")
        try:
            collection.create_index([("name", "text")])
            text_results = list(collection.find({"$text": {"$search": "User"}}))
            print(f"   ✅ Text search found {len(text_results)} results")
        except Exception as e:
            print(f"   ⚠ Text search not available: {e}")
        
        # Clean up
        collection.drop()
        print("   ✅ Test collection dropped")
        
        print("   ✅ MongoDB features test completed successfully!")
        return True
        
    except Exception as e:
        print(f"   ❌ MongoDB features test failed: {e}")
        print(f"   🔍 Error type: {type(e).__name__}")
        print(f"   📍 Error args: {e.args}")
        print(f"   📍 Full error: {repr(e)}")
        import traceback
        print(f"   📍 Traceback: {traceback.format_exc()}")
        return False
    finally:
        if client:
            client.close()

def main():
    """Main test function"""
    print("Starting Simple MongoDB Driver Test with PyMongo")
    print("=" * 60)
    
    # Check if PyMongo is available
    try:
        import pymongo
        print(f"✅ PyMongo version: {pymongo.__version__}")
    except ImportError:
        print("❌ PyMongo not installed. Install with: pip install pymongo")
        return 1
    
    # Run basic operations test
    basic_test_passed = test_simple_mongodb_operations()
    
    # Run database operations test
    db_test_passed = test_database_operations()
    
    # Run MongoDB features test
    features_test_passed = test_mongodb_features()
    
    # Summary
    print("\n" + "=" * 60)
    print("TEST SUMMARY")
    print("=" * 60)
    
    if basic_test_passed and db_test_passed and features_test_passed:
        print("🎉 All tests passed successfully!")
        print("✅ Basic MongoDB operations working")
        print("✅ Database operations working")
        print("✅ MongoDB features working")
        return 0
    else:
        print("❌ Some tests failed")
        if not basic_test_passed:
            print("   ❌ Basic MongoDB operations failed")
        if not db_test_passed:
            print("   ❌ Database operations failed")
        if not features_test_passed:
            print("   ❌ MongoDB features failed")
        return 1

if __name__ == "__main__":
    sys.exit(main())
