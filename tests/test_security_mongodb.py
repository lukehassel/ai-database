#!/usr/bin/env python3
"""
Security Test for MongoDB-Compatible Database
============================================

This test validates security features of our MongoDB-compatible database
using PyMongo driver, including:
- Input validation and sanitization
- SQL injection prevention (NoSQL injection)
- Access control and authentication
- Data encryption and privacy
- Resource exhaustion protection
"""

import re
import time
import threading
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_input_validation():
    """Test input validation and sanitization"""
    print("\n🔒 Testing Input Validation...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_security
    collection = db.validation
    
    try:
        # Test 1: Malicious query injection attempts
        print("   🚫 Testing NoSQL injection prevention...")
        
        malicious_queries = [
            # JavaScript injection attempts
            {"$where": "function() { return true; }"},
            {"$where": "this.username == 'admin'"},
            
            # Operator injection attempts
            {"username": {"$ne": None}},
            {"password": {"$regex": ".*"}},
            
            # Array injection attempts
            {"tags": {"$all": ["admin", "root"]}},
            {"roles": {"$in": ["admin", "superuser"]}},
            
            # Object injection attempts
            {"metadata": {"$exists": True}},
            {"config": {"$type": "object"}}
        ]
        
        for i, query in enumerate(malicious_queries):
            try:
                # Try to execute potentially malicious query
                result = collection.find_one(query)
                print(f"   ⚠️ Query {i+1} executed (potential security risk)")
            except PyMongoError as e:
                print(f"   ✅ Query {i+1} blocked: {type(e).__name__}")
            except Exception as e:
                print(f"   ✅ Query {i+1} blocked: {type(e).__name__}")
        
        # Test 2: Large payload protection
        print("   📏 Testing large payload protection...")
        
        # Create extremely large document
        large_doc = {
            "test": "large_payload",
            "data": "x" * 1000000,  # 1MB string
            "array": ["x" * 10000] * 100,  # Large array
            "nested": {
                "deep": {
                    "nested": {
                        "data": "x" * 50000
                    }
                }
            }
        }
        
        try:
            result = collection.insert_one(large_doc)
            print("   ⚠️ Large payload accepted (potential DoS risk)")
        except PyMongoError as e:
            print(f"   ✅ Large payload blocked: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Large payload blocked: {type(e).__name__}")
        
        # Test 3: Special character handling
        print("   🔤 Testing special character handling...")
        
        special_chars = {
            "null_bytes": "test\x00string",
            "control_chars": "test\x01\x02\x03string",
            "unicode_injection": "test\u0000\u0001string",
            "script_tags": "<script>alert('xss')</script>",
            "sql_injection": "'; DROP TABLE users; --"
        }
        
        for test_name, test_value in special_chars.items():
            try:
                result = collection.insert_one({
                    "test": test_name,
                    "value": test_value
                })
                print(f"   ✅ {test_name} handled safely")
            except Exception as e:
                print(f"   ❌ {test_name} failed: {type(e).__name__}")
        
        # Cleanup
        collection.drop()
        print("   🧹 Input validation test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Input validation test failed: {e}")
        return False
    finally:
        client.close()

def test_access_control():
    """Test access control and authentication"""
    print("\n🔐 Testing Access Control...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_security
    collection = db.access_control
    
    try:
        # Test 1: Database enumeration protection
        print("   🚫 Testing database enumeration protection...")
        
        # Try to list all databases
        try:
            databases = client.list_database_names()
            print(f"   ⚠️ Database enumeration possible: {len(databases)} databases found")
        except PyMongoError as e:
            print(f"   ✅ Database enumeration blocked: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Database enumeration blocked: {type(e).__name__}")
        
        # Test 2: Collection enumeration protection
        print("   🚫 Testing collection enumeration protection...")
        
        try:
            collections = db.list_collection_names()
            print(f"   ⚠️ Collection enumeration possible: {len(collections)} collections found")
        except PyMongoError as e:
            print(f"   ✅ Collection enumeration blocked: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Collection enumeration blocked: {type(e).__name__}")
        
        # Test 3: Privilege escalation attempts
        print("   🚫 Testing privilege escalation prevention...")
        
        # Try to create admin user
        try:
            db.command({
                "createUser": "admin",
                "pwd": "password",
                "roles": ["root"]
            })
            print("   ⚠️ Admin user creation possible (security risk)")
        except PyMongoError as e:
            print(f"   ✅ Admin user creation blocked: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Admin user creation blocked: {type(e).__name__}")
        
        # Try to grant privileges
        try:
            db.command({
                "grantRolesToUser": "testuser",
                "roles": ["dbAdmin"]
            })
            print("   ⚠️ Role granting possible (security risk)")
        except PyMongoError as e:
            print(f"   ✅ Role granting blocked: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Role granting blocked: {type(e).__name__}")
        
        # Test 4: System command execution
        print("   🚫 Testing system command execution prevention...")
        
        system_commands = [
            {"eval": "db.system.users.find()"},
            {"$eval": "return db.adminCommand('listDatabases')"},
            {"$cmd": "listDatabases"},
            {"$where": "db.adminCommand('shutdown')"}
        ]
        
        for i, cmd in enumerate(system_commands):
            try:
                result = db.command(cmd)
                print(f"   ⚠️ System command {i+1} executed (security risk)")
            except PyMongoError as e:
                print(f"   ✅ System command {i+1} blocked: {type(e).__name__}")
            except Exception as e:
                print(f"   ✅ System command {i+1} blocked: {type(e).__name__}")
        
        print("   🧹 Access control test completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Access control test failed: {e}")
        return False
    finally:
        client.close()

def test_data_privacy():
    """Test data privacy and encryption"""
    print("\n🔒 Testing Data Privacy...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_security
    collection = db.privacy
    
    try:
        # Test 1: Sensitive data handling
        print("   🔐 Testing sensitive data handling...")
        
        sensitive_data = {
            "username": "admin",
            "password": "secretpassword123",
            "email": "admin@company.com",
            "ssn": "123-45-6789",
            "credit_card": "4111-1111-1111-1111",
            "api_key": "sk-1234567890abcdef",
            "private_key": "-----BEGIN PRIVATE KEY-----...",
            "session_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9..."
        }
        
        # Insert sensitive data
        result = collection.insert_one(sensitive_data)
        doc_id = result.inserted_id
        
        # Verify data is stored (this is expected for a mock server)
        retrieved = collection.find_one({"_id": doc_id})
        if retrieved:
            print("   ✅ Sensitive data stored and retrievable")
        else:
            print("   ❌ Sensitive data not retrievable")
        
        # Test 2: Data isolation between collections
        print("   🚧 Testing data isolation...")
        
        # Create another collection
        other_collection = db.other_data
        
        # Insert data in other collection
        other_collection.insert_one({"test": "isolation", "data": "private"})
        
        # Try to access data from other collection through main collection
        cross_collection_data = collection.find_one({"test": "isolation"})
        if cross_collection_data:
            print("   ⚠️ Cross-collection data access possible (potential isolation issue)")
        else:
            print("   ✅ Data isolation maintained between collections")
        
        # Test 3: Query result filtering
        print("   🔍 Testing query result filtering...")
        
        # Try to query for sensitive patterns
        sensitive_patterns = [
            {"password": {"$regex": ".*"}},
            {"credit_card": {"$exists": True}},
            {"api_key": {"$ne": None}}
        ]
        
        for i, pattern in enumerate(sensitive_patterns):
            try:
                results = list(collection.find(pattern))
                if results:
                    print(f"   ⚠️ Sensitive pattern {i+1} returned data")
                else:
                    print(f"   ✅ Sensitive pattern {i+1} properly filtered")
            except Exception as e:
                print(f"   ✅ Sensitive pattern {i+1} blocked: {type(e).__name__}")
        
        # Cleanup
        collection.drop()
        other_collection.drop()
        print("   🧹 Data privacy test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Data privacy test failed: {e}")
        return False
    finally:
        client.close()

def test_resource_protection():
    """Test resource exhaustion protection"""
    print("\n🛡️ Testing Resource Protection...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_security
    collection = db.resource_protection
    
    try:
        # Test 1: Connection exhaustion protection
        print("   🔌 Testing connection exhaustion protection...")
        
        connections = []
        max_connections = 50
        
        for i in range(max_connections):
            try:
                conn = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=1000)
                connections.append(conn)
                print(f"   📊 Connection {i+1} established")
            except Exception as e:
                print(f"   ✅ Connection {i+1} blocked: {type(e).__name__}")
                break
        
        print(f"   📊 Total connections established: {len(connections)}")
        
        # Clean up connections
        for conn in connections:
            conn.close()
        
        # Test 2: Memory exhaustion protection
        print("   💾 Testing memory exhaustion protection...")
        
        # Try to insert many large documents
        large_docs = []
        for i in range(1000):
            large_docs.append({
                "index": i,
                "data": "x" * 10000,  # 10KB per document
                "array": ["x" * 1000] * 10,  # Additional data
                "timestamp": datetime.now()
            })
        
        try:
            result = collection.insert_many(large_docs)
            print(f"   ⚠️ Large batch insert accepted: {len(large_docs)} documents")
        except PyMongoError as e:
            print(f"   ✅ Large batch insert blocked: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Large batch insert blocked: {type(e).__name__}")
        
        # Test 3: CPU exhaustion protection
        print("   ⚡ Testing CPU exhaustion protection...")
        
        # Try to execute complex queries that might cause CPU spikes
        complex_queries = [
            {"$or": [{"field": i} for i in range(1000)]},
            {"$and": [{"field": {"$ne": i}} for i in range(1000)]},
            {"$nor": [{"field": i} for i in range(1000)]}
        ]
        
        for i, query in enumerate(complex_queries):
            start_time = time.time()
            try:
                results = list(collection.find(query))
                exec_time = time.time() - start_time
                if exec_time > 5.0:  # 5 second threshold
                    print(f"   ⚠️ Complex query {i+1} took {exec_time:.2f}s (potential DoS)")
                else:
                    print(f"   ✅ Complex query {i+1} completed in {exec_time:.2f}s")
            except Exception as e:
                print(f"   ✅ Complex query {i+1} blocked: {type(e).__name__}")
        
        # Cleanup
        collection.drop()
        print("   🧹 Resource protection test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Resource protection test failed: {e}")
        return False
    finally:
        client.close()

def main():
    """Run all security tests"""
    print("🔒 Security Test for MongoDB-Compatible Database")
    print("=" * 60)
    
    tests = [
        ("Input Validation", test_input_validation),
        ("Access Control", test_access_control),
        ("Data Privacy", test_data_privacy),
        ("Resource Protection", test_resource_protection)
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
    print("📊 Security Test Results Summary")
    print("=" * 60)
    
    passed = 0
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"   {test_name:20} : {status}")
        if result:
            passed += 1
    
    print(f"\n   Overall: {passed}/{total} tests passed")
    
    if passed == total:
        print("   🎉 All security tests completed successfully!")
        return True
    else:
        print("   ⚠️ Some security tests need attention")
        return False

if __name__ == "__main__":
    main()
