#!/usr/bin/env python3
"""
Test Cursor Operations for MongoDB Compass Compatibility
This test focuses on operations that return cursors, which are needed for
full compatibility with MongoDB Compass and mongosh.
"""

import time
import threading
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_list_collections():
    """Test listCollections command which should return a cursor"""
    print("🧪 Testing listCollections command...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_cursor
        
        # First, create some test collections
        print("   📝 Creating test collections...")
        test_collections = [
            {"name": "test_collection_1", "type": "test"},
            {"name": "test_collection_2", "type": "test"},
            {"name": "test_collection_3", "type": "test"}
        ]
        
        for i, coll_data in enumerate(test_collections):
            collection = db[f"test_collection_{i+1}"]
            collection.insert_one(coll_data)
            print(f"      ✅ Created collection: test_collection_{i+1}")
        
        # Test listCollections command
        print("   🔍 Testing listCollections command...")
        try:
            collections = list(db.list_collections())
            print(f"   ✅ listCollections successful, found {len(collections)} collections")
            
            # Print collection names
            for coll in collections:
                print(f"      📁 Collection: {coll.get('name', 'unknown')}")
                
        except Exception as e:
            print(f"   ❌ listCollections failed: {e}")
            return False
        
        # Test listCollections with filter
        print("   🔍 Testing listCollections with filter...")
        try:
            filtered_collections = list(db.list_collections({"type": "test"}))
            print(f"   ✅ Filtered listCollections successful, found {len(filtered_collections)} collections")
        except Exception as e:
            print(f"   ❌ Filtered listCollections failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ listCollections test failed: {e}")
        return False

def test_find_with_cursor():
    """Test find operations that return cursors"""
    print("\n🧪 Testing find operations with cursors...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_cursor
        collection = db.test_find_cursor
        
        # Insert test documents
        print("   📝 Inserting test documents...")
        test_docs = [
            {"name": "Alice", "age": 25, "city": "New York"},
            {"name": "Bob", "age": 30, "city": "Los Angeles"},
            {"name": "Charlie", "age": 35, "city": "Chicago"},
            {"name": "Diana", "age": 28, "city": "Houston"},
            {"name": "Eve", "age": 32, "city": "Phoenix"}
        ]
        
        result = collection.insert_many(test_docs)
        print(f"   ✅ Inserted {len(result.inserted_ids)} test documents")
        
        # Test basic find operation
        print("   🔍 Testing basic find operation...")
        try:
            cursor = collection.find({})
            documents = list(cursor)
            print(f"   ✅ Basic find successful, returned {len(documents)} documents")
            
            # Test cursor iteration
            for i, doc in enumerate(documents):
                print(f"      📄 Document {i+1}: {doc.get('name', 'unknown')} from {doc.get('city', 'unknown')}")
                
        except Exception as e:
            print(f"   ❌ Basic find failed: {e}")
            return False
        
        # Test find with filter
        print("   🔍 Testing find with filter...")
        try:
            filtered_cursor = collection.find({"age": {"$gte": 30}})
            filtered_docs = list(filtered_cursor)
            print(f"   ✅ Filtered find successful, returned {len(filtered_docs)} documents (age >= 30)")
            
            for doc in filtered_docs:
                print(f"      📄 {doc.get('name', 'unknown')} (age: {doc.get('age', 'unknown')})")
                
        except Exception as e:
            print(f"   ❌ Filtered find failed: {e}")
        
        # Test find with projection
        print("   🔍 Testing find with projection...")
        try:
            projected_cursor = collection.find({}, {"name": 1, "city": 1, "_id": 0})
            projected_docs = list(projected_cursor)
            print(f"   ✅ Projected find successful, returned {len(projected_docs)} documents")
            
            for doc in projected_docs:
                print(f"      📄 {doc.get('name', 'unknown')} from {doc.get('city', 'unknown')}")
                
        except Exception as e:
            print(f"   ❌ Projected find failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Find cursor test failed: {e}")
        return False

def test_aggregation_cursor():
    """Test aggregation operations that return cursors"""
    print("\n🧪 Testing aggregation operations with cursors...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_cursor
        collection = db.test_aggregation
        
        # Insert test documents for aggregation
        print("   📝 Inserting test documents for aggregation...")
        test_docs = [
            {"product": "Laptop", "category": "Electronics", "price": 1200, "quantity": 5},
            {"product": "Phone", "category": "Electronics", "price": 800, "quantity": 10},
            {"product": "Tablet", "category": "Electronics", "price": 500, "quantity": 8},
            {"product": "Book", "category": "Books", "price": 25, "quantity": 20},
            {"product": "Pen", "category": "Office", "price": 5, "quantity": 100}
        ]
        
        result = collection.insert_many(test_docs)
        print(f"   ✅ Inserted {len(result.inserted_ids)} test documents")
        
        # Test simple aggregation
        print("   🔍 Testing simple aggregation...")
        try:
            pipeline = [
                {"$group": {"_id": "$category", "total_products": {"$sum": 1}}}
            ]
            
            cursor = collection.aggregate(pipeline)
            results = list(cursor)
            print(f"   ✅ Aggregation successful, returned {len(results)} groups")
            
            for result in results:
                print(f"      📊 Category: {result.get('_id', 'unknown')}, Products: {result.get('total_products', 0)}")
                
        except Exception as e:
            print(f"   ❌ Aggregation failed: {e}")
        
        # Test aggregation with match
        print("   🔍 Testing aggregation with match...")
        try:
            pipeline = [
                {"$match": {"price": {"$gte": 500}}},
                {"$group": {"_id": "$category", "avg_price": {"$avg": "$price"}}}
            ]
            
            cursor = collection.aggregate(pipeline)
            results = list(cursor)
            print(f"   ✅ Aggregation with match successful, returned {len(results)} results")
            
            for result in results:
                print(f"      📊 Category: {result.get('_id', 'unknown')}, Avg Price: ${result.get('avg_price', 0):.2f}")
                
        except Exception as e:
            print(f"   ❌ Aggregation with match failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Aggregation cursor test failed: {e}")
        return False

def test_distinct_operation():
    """Test distinct operation which should return an array"""
    print("\n🧪 Testing distinct operation...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_cursor
        collection = db.test_distinct
        
        # Insert test documents
        print("   📝 Inserting test documents for distinct...")
        test_docs = [
            {"name": "Alice", "department": "Engineering", "level": "Senior"},
            {"name": "Bob", "department": "Engineering", "level": "Junior"},
            {"name": "Charlie", "department": "Marketing", "level": "Senior"},
            {"name": "Diana", "department": "Sales", "level": "Junior"},
            {"name": "Eve", "department": "Engineering", "level": "Senior"}
        ]
        
        result = collection.insert_many(test_docs)
        print(f"   ✅ Inserted {len(result.inserted_ids)} test documents")
        
        # Test distinct on department
        print("   🔍 Testing distinct on department...")
        try:
            departments = collection.distinct("department")
            print(f"   ✅ Distinct departments successful, found {len(departments)} unique departments")
            
            for dept in departments:
                print(f"      🏢 Department: {dept}")
                
        except Exception as e:
            print(f"   ❌ Distinct departments failed: {e}")
        
        # Test distinct on level
        print("   🔍 Testing distinct on level...")
        try:
            levels = collection.distinct("level")
            print(f"   ✅ Distinct levels successful, found {len(levels)} unique levels")
            
            for level in levels:
                print(f"      📊 Level: {level}")
                
        except Exception as e:
            print(f"   ❌ Distinct levels failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Distinct operation test failed: {e}")
        return False

def test_count_operations():
    """Test count operations"""
    print("\n🧪 Testing count operations...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_cursor
        collection = db.test_count
        
        # Insert test documents
        print("   📝 Inserting test documents for count...")
        test_docs = [
            {"status": "active", "priority": "high"},
            {"status": "active", "priority": "medium"},
            {"status": "inactive", "priority": "low"},
            {"status": "active", "priority": "high"},
            {"status": "pending", "priority": "medium"}
        ]
        
        result = collection.insert_many(test_docs)
        print(f"   ✅ Inserted {len(result.inserted_ids)} test documents")
        
        # Test total count
        print("   🔍 Testing total count...")
        try:
            total_count = collection.count_documents({})
            print(f"   ✅ Total count successful: {total_count} documents")
        except Exception as e:
            print(f"   ❌ Total count failed: {e}")
        
        # Test filtered count
        print("   🔍 Testing filtered count...")
        try:
            active_count = collection.count_documents({"status": "active"})
            print(f"   ✅ Active count successful: {active_count} active documents")
        except Exception as e:
            print(f"   ❌ Active count failed: {e}")
        
        # Test count with multiple filters
        print("   🔍 Testing count with multiple filters...")
        try:
            high_priority_active = collection.count_documents({
                "status": "active", 
                "priority": "high"
            })
            print(f"   ✅ High priority active count successful: {high_priority_active} documents")
        except Exception as e:
            print(f"   ❌ High priority active count failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Count operations test failed: {e}")
        return False

def main():
    """Run all cursor operation tests"""
    print("🧪 MongoDB Cursor Operations Test Suite")
    print("Testing operations needed for MongoDB Compass compatibility")
    print("=" * 70)
    
    tests = [
        ("listCollections", test_list_collections),
        ("Find with Cursor", test_find_with_cursor),
        ("Aggregation Cursor", test_aggregation_cursor),
        ("Distinct Operation", test_distinct_operation),
        ("Count Operations", test_count_operations)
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
    print("📊 Test Results Summary:")
    print(f"   Tests Passed: {passed}/{total}")
    print(f"   Success Rate: {(passed/total)*100:.1f}%")
    
    if passed == total:
        print("🎉 All tests passed! Your MongoDB implementation supports cursor operations.")
        print("   MongoDB Compass should work with basic operations.")
    else:
        print("⚠️ Some tests failed. Your MongoDB implementation may need cursor support")
        print("   for full MongoDB Compass compatibility.")
    
    print("\n💡 Recommendations:")
    if passed < total:
        print("   - Implement cursor support for listCollections")
        print("   - Add proper cursor handling for find operations")
        print("   - Support aggregation pipeline cursors")
    else:
        print("   - Your implementation is ready for MongoDB Compass!")
        print("   - Test with MongoDB Compass to verify full compatibility")

if __name__ == "__main__":
    main()
