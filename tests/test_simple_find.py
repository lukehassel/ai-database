#!/usr/bin/env python3
"""
Simple Find Test for MongoDB-Compatible Database
===============================================

This is a minimal test to debug the find operation.
"""

from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError

def main():
    """Simple find test"""
    print("🔍 Simple Find Test for MongoDB-Compatible Database")
    print("=" * 60)
    
    try:
        # Connect to MongoDB
        print("1. Connecting to MongoDB...")
        client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
        
        # Test connection
        print("2. Testing connection...")
        ping_result = client.admin.command('ping')
        print(f"   📡 Ping result: {ping_result}")
        print("   ✅ Connected to MongoDB successfully")
        
        # Test find operation
        print("3. Testing find operation...")
        db = client.test_simple
        collection = db.test_collection
        
        # Try to find documents
        print("   🔍 Executing find()...")
        cursor = collection.find()
        print("   📊 Cursor created successfully")
        
        # Try to get documents from cursor
        print("   📖 Getting documents from cursor...")
        documents = list(cursor)
        print(f"   📊 Found {len(documents)} documents")
        
        if documents:
            for i, doc in enumerate(documents):
                print(f"   📄 Document {i+1}: {doc}")
        else:
            print("   ⚠️ No documents found")
        
        print("   ✅ Find operation completed successfully")
        
        # Close connection
        client.close()
        print("   🔌 MongoDB connection closed")
        
        print("\n🎉 Simple find test completed successfully!")
        return True
        
    except Exception as e:
        print(f"   ❌ Test failed: {e}")
        print(f"   🔍 Error type: {type(e).__name__}")
        print(f"   📍 Error args: {e.args}")
        import traceback
        print(f"   📍 Traceback: {traceback.format_exc()}")
        return False

if __name__ == "__main__":
    main()
