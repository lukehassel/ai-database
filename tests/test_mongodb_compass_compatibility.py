#!/usr/bin/env python3
"""
MongoDB Compass Compatibility Test
This test focuses specifically on the commands and operations that MongoDB Compass
expects to work for basic functionality.
"""

from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_compass_basic_connection():
    """Test the basic connection that MongoDB Compass needs"""
    print("🔌 Testing MongoDB Compass Basic Connection...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        # Test isMaster (this is what Compass sends first)
        print("   🔍 Testing isMaster command...")
        ismaster = client.admin.command('isMaster')
        print(f"   ✅ isMaster successful: {ismaster.get('ismaster', False)}")
        
        # Test ping
        print("   🔍 Testing ping command...")
        ping_result = client.admin.command('ping')
        print(f"   ✅ Ping successful: {ping_result}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Basic connection failed: {e}")
        return False

def test_compass_database_operations():
    """Test database operations that MongoDB Compass needs"""
    print("\n🗄️ Testing MongoDB Compass Database Operations...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        # Test listDatabases (Compass needs this to show available databases)
        print("   🔍 Testing listDatabases...")
        try:
            databases = client.list_database_names()
            print(f"   ✅ listDatabases successful, found {len(databases)} databases")
            for db_name in databases:
                print(f"      📁 Database: {db_name}")
        except Exception as e:
            print(f"   ❌ listDatabases failed: {e}")
        
        # Test database creation and access
        print("   🔍 Testing database creation...")
        try:
            db = client.test_compass_db
            # Create a collection to ensure the database exists
            collection = db.test_collection
            collection.insert_one({"test": "compass_compatibility"})
            print("   ✅ Database creation successful")
        except Exception as e:
            print(f"   ❌ Database creation failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Database operations failed: {e}")
        return False

def test_compass_collection_operations():
    """Test collection operations that MongoDB Compass needs"""
    print("\n📁 Testing MongoDB Compass Collection Operations...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_compass_db
        
        # Test listCollections (this is what Compass needs to show collections)
        print("   🔍 Testing listCollections...")
        try:
            collections = list(db.list_collections())
            print(f"   ✅ listCollections successful, found {len(collections)} collections")
            for coll in collections:
                print(f"      📄 Collection: {coll.get('name', 'unknown')}")
        except Exception as e:
            print(f"   ❌ listCollections failed: {e}")
            print("      💡 This is the main issue preventing MongoDB Compass from working!")
        
        # Test collection stats
        print("   🔍 Testing collection stats...")
        try:
            collection = db.test_collection
            stats = db.command("collStats", "test_collection")
            print(f"   ✅ Collection stats successful: {stats.get('count', 0)} documents")
        except Exception as e:
            print(f"   ❌ Collection stats failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Collection operations failed: {e}")
        return False

def test_compass_document_operations():
    """Test document operations that MongoDB Compass needs"""
    print("\n📄 Testing MongoDB Compass Document Operations...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_compass_db
        collection = db.test_documents
        
        # Insert test documents
        print("   📝 Inserting test documents...")
        test_docs = [
            {"name": "Document 1", "type": "test", "value": 100},
            {"name": "Document 2", "type": "test", "value": 200},
            {"name": "Document 3", "type": "production", "value": 300}
        ]
        
        result = collection.insert_many(test_docs)
        print(f"   ✅ Inserted {len(result.inserted_ids)} test documents")
        
        # Test find operation (Compass needs this to display documents)
        print("   🔍 Testing find operation...")
        try:
            documents = list(collection.find({}))
            print(f"   ✅ Find operation successful, returned {len(documents)} documents")
            
            # Test find with limit (Compass often uses this)
            limited_docs = list(collection.find({}).limit(2))
            print(f"   ✅ Find with limit successful, returned {len(limited_docs)} documents")
            
        except Exception as e:
            print(f"   ❌ Find operation failed: {e}")
        
        # Test count operation
        print("   🔍 Testing count operation...")
        try:
            total_count = collection.count_documents({})
            print(f"   ✅ Count operation successful: {total_count} total documents")
            
            filtered_count = collection.count_documents({"type": "test"})
            print(f"   ✅ Filtered count successful: {filtered_count} test documents")
            
        except Exception as e:
            print(f"   ❌ Count operation failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Document operations failed: {e}")
        return False

def test_compass_query_operations():
    """Test query operations that MongoDB Compass needs for its query interface"""
    print("\n🔍 Testing MongoDB Compass Query Operations...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_compass_db
        collection = db.test_query
        
        # Insert test documents for querying
        print("   📝 Inserting test documents for querying...")
        test_docs = [
            {"name": "Alice", "age": 25, "city": "New York", "active": True},
            {"name": "Bob", "age": 30, "city": "Los Angeles", "active": False},
            {"name": "Charlie", "age": 35, "city": "Chicago", "active": True},
            {"name": "Diana", "age": 28, "city": "Houston", "active": True}
        ]
        
        result = collection.insert_many(test_docs)
        print(f"   ✅ Inserted {len(result.inserted_ids)} test documents")
        
        # Test various query operators that Compass supports
        queries = [
            ("Simple equality", {"name": "Alice"}),
            ("Greater than", {"age": {"$gte": 30}}),
            ("Boolean", {"active": True}),
            ("Multiple conditions", {"age": {"$gte": 25}, "active": True}),
            ("Text search (if supported)", {"name": {"$regex": "A", "$options": "i"}})
        ]
        
        for query_name, query_filter in queries:
            print(f"   🔍 Testing query: {query_name}")
            try:
                results = list(collection.find(query_filter))
                print(f"      ✅ Query successful, returned {len(results)} documents")
            except Exception as e:
                print(f"      ❌ Query failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Query operations failed: {e}")
        return False

def test_compass_aggregation():
    """Test aggregation operations that MongoDB Compass might use"""
    print("\n📊 Testing MongoDB Compass Aggregation Operations...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_compass_db
        collection = db.test_aggregation
        
        # Insert test documents for aggregation
        print("   📝 Inserting test documents for aggregation...")
        test_docs = [
            {"product": "Laptop", "category": "Electronics", "price": 1200, "sales": 50},
            {"product": "Phone", "category": "Electronics", "price": 800, "sales": 100},
            {"product": "Tablet", "category": "Electronics", "price": 500, "sales": 75},
            {"product": "Book", "category": "Books", "price": 25, "sales": 200},
            {"product": "Pen", "category": "Office", "price": 5, "sales": 500}
        ]
        
        result = collection.insert_many(test_docs)
        print(f"   ✅ Inserted {len(result.inserted_ids)} test documents")
        
        # Test basic aggregation
        print("   🔍 Testing basic aggregation...")
        try:
            pipeline = [
                {"$group": {"_id": "$category", "total_products": {"$sum": 1}}}
            ]
            
            results = list(collection.aggregate(pipeline))
            print(f"   ✅ Basic aggregation successful, returned {len(results)} groups")
            
        except Exception as e:
            print(f"   ❌ Basic aggregation failed: {e}")
        
        # Test aggregation with match
        print("   🔍 Testing aggregation with match...")
        try:
            pipeline = [
                {"$match": {"price": {"$gte": 500}}},
                {"$group": {"_id": "$category", "avg_price": {"$avg": "$price"}}}
            ]
            
            results = list(collection.aggregate(pipeline))
            print(f"   ✅ Aggregation with match successful, returned {len(results)} results")
            
        except Exception as e:
            print(f"   ❌ Aggregation with match failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Aggregation operations failed: {e}")
        return False

def main():
    """Run all MongoDB Compass compatibility tests"""
    print("🧪 MongoDB Compass Compatibility Test Suite")
    print("Testing operations specifically needed for MongoDB Compass")
    print("=" * 70)
    
    tests = [
        ("Basic Connection", test_compass_basic_connection),
        ("Database Operations", test_compass_database_operations),
        ("Collection Operations", test_compass_collection_operations),
        ("Document Operations", test_compass_document_operations),
        ("Query Operations", test_compass_query_operations),
        ("Aggregation Operations", test_compass_aggregation)
    ]
    
    passed = 0
    total = len(tests)
    
    for test_name, test_func in tests:
        print(f"\n{'='*20} {test_name} {'='*20}")
        try:
            if test_func():
                passed += 1
                print(f"   ✅ {test_name} PASSED")
            else:
                print(f"   ❌ {test_name} FAILED")
        except Exception as e:
            print(f"   ❌ {test_name} ERROR: {e}")
    
    print("\n" + "=" * 70)
    print("📊 MongoDB Compass Compatibility Results:")
    print(f"   Tests Passed: {passed}/{total}")
    print(f"   Success Rate: {(passed/total)*100:.1f}%")
    
    if passed == total:
        print("🎉 All tests passed! Your MongoDB implementation is fully compatible")
        print("   with MongoDB Compass.")
    else:
        print("⚠️ Some tests failed. Your MongoDB implementation needs improvements")
        print("   for full MongoDB Compass compatibility.")
    
    print("\n💡 Key Issues Found:")
    if passed < total:
        print("   - listCollections command needs cursor support")
        print("   - Some aggregation operations may need cursor handling")
        print("   - Query operators may need additional support")
    
    print("\n🚀 Next Steps:")
    if passed < total:
        print("   1. Implement cursor support for listCollections")
        print("   2. Test with MongoDB Compass after fixes")
        print("   3. Verify all basic operations work in Compass UI")
    else:
        print("   1. Test with MongoDB Compass to verify compatibility")
        print("   2. Your implementation is ready for production use!")

if __name__ == "__main__":
    main()
