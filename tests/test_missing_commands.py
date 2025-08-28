#!/usr/bin/env python3
"""
Test Missing Commands for MongoDB Compass
This test focuses specifically on the commands that are missing and preventing
MongoDB Compass from working properly.
"""

from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_list_databases_command():
    """Test the listDatabases command that MongoDB Compass needs"""
    print("🗄️ Testing listDatabases command...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        # Test listDatabases using the command interface
        print("   🔍 Testing listDatabases command...")
        try:
            result = client.admin.command('listDatabases')
            print(f"   ✅ listDatabases command successful")
            print(f"      📊 Total size: {result.get('totalSize', 0)} bytes")
            print(f"      📁 Databases: {len(result.get('databases', []))}")
            
            for db in result.get('databases', []):
                print(f"         📁 {db.get('name', 'unknown')} ({db.get('sizeOnDisk', 0)} bytes)")
                
        except Exception as e:
            print(f"   ❌ listDatabases command failed: {e}")
            print(f"      💡 This is preventing MongoDB Compass from showing databases!")
            return False
        
        # Test listDatabases using the client method
        print("   🔍 Testing listDatabases client method...")
        try:
            db_names = client.list_database_names()
            print(f"   ✅ listDatabaseNames successful, found {len(db_names)} databases")
            for db_name in db_names:
                print(f"      📁 {db_name}")
        except Exception as e:
            print(f"   ❌ listDatabaseNames failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ listDatabases test failed: {e}")
        return False

def test_list_collections_command():
    """Test the listCollections command that MongoDB Compass needs"""
    print("\n📁 Testing listCollections command...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_list_collections
        
        # Create some test collections first
        print("   📝 Creating test collections...")
        test_collections = [
            {"name": "users", "type": "user_data"},
            {"name": "products", "type": "product_data"},
            {"name": "orders", "type": "order_data"}
        ]
        
        for coll_data in test_collections:
            collection = db[coll_data["name"]]
            collection.insert_one(coll_data)
            print(f"      ✅ Created collection: {coll_data['name']}")
        
        # Test listCollections using the command interface
        print("   🔍 Testing listCollections command...")
        try:
            result = db.command('listCollections')
            print(f"   ✅ listCollections command successful")
            print(f"      📄 Collections: {len(result.get('cursor', {}).get('firstBatch', []))}")
            
            for coll in result.get('cursor', {}).get('firstBatch', []):
                print(f"         📄 {coll.get('name', 'unknown')} (type: {coll.get('type', 'unknown')})")
                
        except Exception as e:
            print(f"   ❌ listCollections command failed: {e}")
            print(f"      💡 This is preventing MongoDB Compass from showing collections!")
            return False
        
        # Test listCollections using the database method
        print("   🔍 Testing listCollections database method...")
        try:
            collections = list(db.list_collections())
            print(f"   ✅ listCollections method successful, found {len(collections)} collections")
            for coll in collections:
                print(f"      📄 {coll.get('name', 'unknown')}")
        except Exception as e:
            print(f"   ❌ listCollections method failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ listCollections test failed: {e}")
        return False

def test_cursor_handling():
    """Test cursor handling for operations that return cursors"""
    print("\n🔄 Testing cursor handling...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        db = client.test_cursor_handling
        collection = db.test_docs
        
        # Insert test documents
        print("   📝 Inserting test documents...")
        test_docs = [
            {"name": "Doc 1", "value": 100},
            {"name": "Doc 2", "value": 200},
            {"name": "Doc 3", "value": 300}
        ]
        
        result = collection.insert_many(test_docs)
        print(f"   ✅ Inserted {len(result.inserted_ids)} test documents")
        
        # Test find operation that should return a cursor
        print("   🔍 Testing find operation cursor...")
        try:
            cursor = collection.find({})
            print(f"   ✅ Find cursor created successfully")
            
            # Test cursor iteration
            docs = list(cursor)
            print(f"   ✅ Cursor iteration successful, returned {len(docs)} documents")
            
            # Test cursor properties
            print(f"      📊 Cursor type: {type(cursor)}")
            print(f"      📊 Cursor addressable: {hasattr(cursor, 'address')}")
            
        except Exception as e:
            print(f"   ❌ Find cursor failed: {e}")
            return False
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Cursor handling test failed: {e}")
        return False

def test_missing_command_workarounds():
    """Test potential workarounds for missing commands"""
    print("\n🔧 Testing command workarounds...")
    
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=5000,
                           directConnection=True)
        
        # Test if we can get database info another way
        print("   🔍 Testing alternative database discovery...")
        try:
            # Try to access a known database
            db = client.test_workaround
            collection = db.test_collection
            collection.insert_one({"test": "workaround"})
            print("   ✅ Can create and access databases directly")
            
            # Try to get collection info another way
            stats = db.command("collStats", "test_collection")
            print(f"   ✅ Can get collection stats: {stats.get('count', 0)} documents")
            
        except Exception as e:
            print(f"   ❌ Alternative database discovery failed: {e}")
        
        # Test if we can list collections by trying to access them
        print("   🔍 Testing collection discovery workaround...")
        try:
            # Try to access collections that might exist
            test_collections = ["users", "products", "orders", "test_collection"]
            found_collections = []
            
            for coll_name in test_collections:
                try:
                    coll = db[coll_name]
                    # Try to get stats to see if it exists
                    stats = db.command("collStats", coll_name)
                    if stats.get('count', 0) >= 0:  # Collection exists
                        found_collections.append(coll_name)
                except:
                    pass  # Collection doesn't exist
            
            print(f"   ✅ Found {len(found_collections)} collections: {found_collections}")
            
        except Exception as e:
            print(f"   ❌ Collection discovery workaround failed: {e}")
        
        client.close()
        return True
        
    except Exception as e:
        print(f"   ❌ Command workarounds test failed: {e}")
        return False

def main():
    """Run all missing command tests"""
    print("🧪 Missing Commands Test Suite")
    print("Testing commands needed for MongoDB Compass compatibility")
    print("=" * 70)
    
    tests = [
        ("listDatabases Command", test_list_databases_command),
        ("listCollections Command", test_list_collections_command),
        ("Cursor Handling", test_cursor_handling),
        ("Command Workarounds", test_missing_command_workarounds)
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
    print("📊 Missing Commands Test Results:")
    print(f"   Tests Passed: {passed}/{total}")
    print(f"   Success Rate: {(passed/total)*100:.1f}%")
    
    print("\n💡 Root Cause Analysis:")
    print("   The main issue preventing MongoDB Compass from working is:")
    print("   1. listDatabases command - needed to show available databases")
    print("   2. listCollections command - needed to show collections in a database")
    print("   3. Proper cursor handling - needed for operations that return multiple results")
    
    print("\n🚀 Implementation Requirements:")
    print("   To make MongoDB Compass work, you need to implement:")
    print("   1. listDatabases command that returns database information")
    print("   2. listCollections command that returns collection information")
    print("   3. Proper cursor handling for these commands")
    print("   4. Support for the cursor format that MongoDB expects")
    
    print("\n📋 Next Steps:")
    if passed < total:
        print("   1. Implement the missing listDatabases command")
        print("   2. Implement the missing listCollections command")
        print("   3. Add proper cursor support")
        print("   4. Test with MongoDB Compass")
    else:
        print("   1. All required commands are working!")
        print("   2. Test with MongoDB Compass to verify compatibility")

if __name__ == "__main__":
    main()
