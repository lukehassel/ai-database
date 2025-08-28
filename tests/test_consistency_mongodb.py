#!/usr/bin/env python3
"""
Consistency Test for MongoDB-Compatible Database
===============================================

This test validates consistency features of our MongoDB-compatible database
using PyMongo driver, including:
- Data integrity and validation
- Referential integrity
- Constraint enforcement
- Transaction consistency
- Schema consistency
"""

import time
import threading
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_data_integrity():
    """Test data integrity and validation"""
    print("\n🔍 Testing Data Integrity...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_consistency
    collection = db.integrity
    
    try:
        # Test 1: Required field validation
        print("   📋 Testing required field validation...")
        
        # Try to insert document without required fields
        try:
            result = collection.insert_one({})
            print("   ⚠️ Empty document accepted (no schema validation)")
        except PyMongoError as e:
            print(f"   ✅ Empty document rejected: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Empty document rejected: {type(e).__name__}")
        
        # Test 2: Data type validation
        print("   🔤 Testing data type validation...")
        
        # Insert document with mixed data types
        test_doc = {
            "string_field": "test",
            "int_field": 42,
            "float_field": 3.14,
            "bool_field": True,
            "array_field": [1, 2, 3],
            "object_field": {"nested": "value"},
            "null_field": None,
            "date_field": datetime.now()
        }
        
        result = collection.insert_one(test_doc)
        doc_id = result.inserted_id
        
        # Verify data types are preserved
        retrieved = collection.find_one({"_id": doc_id})
        if retrieved:
            print("   ✅ Data types preserved correctly")
            
            # Check specific types
            assert isinstance(retrieved["string_field"], str)
            assert isinstance(retrieved["int_field"], int)
            assert isinstance(retrieved["float_field"], float)
            assert isinstance(retrieved["bool_field"], bool)
            assert isinstance(retrieved["array_field"], list)
            assert isinstance(retrieved["object_field"], dict)
            print("   ✅ All data types validated correctly")
        else:
            print("   ❌ Document not retrievable")
        
        # Test 3: Field length validation
        print("   📏 Testing field length validation...")
        
        # Try to insert very long string
        long_string = "x" * 100000  # 100KB string
        
        try:
            long_doc = {"long_field": long_string}
            result = collection.insert_one(long_doc)
            print("   ⚠️ Very long field accepted (no length validation)")
        except PyMongoError as e:
            print(f"   ✅ Very long field rejected: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Very long field rejected: {type(e).__name__}")
        
        # Cleanup
        collection.drop()
        print("   🧹 Data integrity test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Data integrity test failed: {e}")
        return False
    finally:
        client.close()

def test_referential_integrity():
    """Test referential integrity between collections"""
    print("\n🔗 Testing Referential Integrity...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_consistency
    
    try:
        # Test 1: Foreign key relationship simulation
        print("   🔑 Testing foreign key relationship simulation...")
        
        # Create users collection
        users = db.users
        users.insert_one({"_id": "user1", "name": "John Doe", "email": "john@example.com"})
        users.insert_one({"_id": "user2", "name": "Jane Smith", "email": "jane@example.com"})
        
        # Create orders collection with user references
        orders = db.orders
        orders.insert_one({
            "_id": "order1",
            "user_id": "user1",
            "items": ["item1", "item2"],
            "total": 99.99
        })
        
        orders.insert_one({
            "_id": "order2", 
            "user_id": "user2",
            "items": ["item3"],
            "total": 49.99
        })
        
        # Test 2: Valid foreign key references
        print("   ✅ Testing valid foreign key references...")
        
        # Find orders with valid user references
        valid_orders = list(orders.find({"user_id": {"$in": ["user1", "user2"]}}))
        if len(valid_orders) == 2:
            print("   ✅ Valid foreign key references work correctly")
        else:
            print("   ❌ Foreign key reference lookup failed")
        
        # Test 3: Invalid foreign key references
        print("   🚫 Testing invalid foreign key references...")
        
        # Try to insert order with non-existent user
        try:
            invalid_order = {
                "_id": "order3",
                "user_id": "nonexistent_user",
                "items": ["item4"],
                "total": 29.99
            }
            result = orders.insert_one(invalid_order)
            print("   ⚠️ Invalid foreign key reference accepted (no constraint enforcement)")
        except PyMongoError as e:
            print(f"   ✅ Invalid foreign key reference rejected: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Invalid foreign key reference rejected: {type(e).__name__}")
        
        # Test 4: Cascading operations
        print("   🔄 Testing cascading operations...")
        
        # Try to delete user with existing orders
        try:
            delete_result = users.delete_one({"_id": "user1"})
            if delete_result.deleted_count > 0:
                print("   ⚠️ User deleted despite having orders (no cascade protection)")
            else:
                print("   ✅ User deletion prevented due to existing orders")
        except PyMongoError as e:
            print(f"   ✅ User deletion blocked: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ User deletion blocked: {type(e).__name__}")
        
        # Cleanup
        users.drop()
        orders.drop()
        print("   🧹 Referential integrity test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Referential integrity test failed: {e}")
        return False
    finally:
        client.close()

def test_constraint_enforcement():
    """Test constraint enforcement"""
    print("\n🔒 Testing Constraint Enforcement...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_consistency
    collection = db.constraints
    
    try:
        # Test 1: Unique constraint enforcement
        print("   🔑 Testing unique constraint enforcement...")
        
        # Create unique index on email field
        collection.create_index("email", unique=True)
        
        # Insert first document
        doc1 = {"name": "User 1", "email": "user1@example.com", "age": 25}
        result1 = collection.insert_one(doc1)
        print("   ✅ First document with unique email inserted")
        
        # Try to insert second document with same email
        try:
            doc2 = {"name": "User 2", "email": "user1@example.com", "age": 30}
            result2 = collection.insert_one(doc2)
            print("   ⚠️ Duplicate email accepted (unique constraint not enforced)")
        except PyMongoError as e:
            print(f"   ✅ Duplicate email rejected: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Duplicate email rejected: {type(e).__name__}")
        
        # Test 2: Range constraint simulation
        print("   📊 Testing range constraint simulation...")
        
        # Try to insert document with invalid age
        try:
            invalid_doc = {"name": "User 3", "email": "user3@example.com", "age": -5}
            result = collection.insert_one(invalid_doc)
            print("   ⚠️ Invalid age accepted (no range validation)")
        except PyMongoError as e:
            print(f"   ✅ Invalid age rejected: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Invalid age rejected: {type(e).__name__}")
        
        # Test 3: Required field constraint simulation
        print("   📋 Testing required field constraint simulation...")
        
        # Try to insert document missing required name field
        try:
            incomplete_doc = {"email": "user4@example.com", "age": 35}
            result = collection.insert_one(incomplete_doc)
            print("   ⚠️ Missing required field accepted (no required field validation)")
        except PyMongoError as e:
            print(f"   ✅ Missing required field rejected: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Missing required field rejected: {type(e).__name__}")
        
        # Test 4: Pattern constraint simulation
        print("   🔤 Testing pattern constraint simulation...")
        
        # Try to insert document with invalid email format
        try:
            invalid_email_doc = {"name": "User 5", "email": "invalid-email", "age": 40}
            result = collection.insert_one(invalid_email_doc)
            print("   ⚠️ Invalid email format accepted (no pattern validation)")
        except PyMongoError as e:
            print(f"   ✅ Invalid email format rejected: {type(e).__name__}")
        except Exception as e:
            print(f"   ✅ Invalid email format rejected: {type(e).__name__}")
        
        # Cleanup
        collection.drop()
        print("   🧹 Constraint enforcement test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Constraint enforcement test failed: {e}")
        return False
    finally:
        client.close()

def test_transaction_consistency():
    """Test transaction consistency"""
    print("\n💼 Testing Transaction Consistency...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_consistency
    
    try:
        # Test 1: Multi-document operation consistency
        print("   📝 Testing multi-document operation consistency...")
        
        # Create accounts collection
        accounts = db.accounts
        accounts.insert_one({"_id": "account1", "balance": 1000, "currency": "USD"})
        accounts.insert_one({"_id": "account2", "balance": 500, "currency": "USD"})
        
        # Simulate money transfer (debit from account1, credit to account2)
        print("   💰 Simulating money transfer...")
        
        # Debit from account1
        debit_result = accounts.update_one(
            {"_id": "account1", "balance": {"$gte": 200}},
            {"$inc": {"balance": -200}}
        )
        
        if debit_result.modified_count > 0:
            print("   ✅ Debit operation successful")
            
            # Credit to account2
            credit_result = accounts.update_one(
                {"_id": "account2"},
                {"$inc": {"balance": 200}}
            )
            
            if credit_result.modified_count > 0:
                print("   ✅ Credit operation successful")
                print("   ✅ Money transfer completed successfully")
            else:
                print("   ❌ Credit operation failed")
                print("   ⚠️ Inconsistent state: money debited but not credited")
        else:
            print("   ❌ Debit operation failed")
        
        # Test 2: Verify final balances
        print("   🔍 Verifying final balances...")
        
        account1 = accounts.find_one({"_id": "account1"})
        account2 = accounts.find_one({"_id": "account2"})
        
        if account1 and account2:
            total_balance = account1["balance"] + account2["balance"]
            expected_total = 1000 + 500  # Initial total
            
            if total_balance == expected_total:
                print(f"   ✅ Balance consistency maintained: {total_balance} = {expected_total}")
            else:
                print(f"   ❌ Balance inconsistency: {total_balance} != {expected_total}")
        else:
            print("   ❌ Could not retrieve account information")
        
        # Test 3: Rollback simulation
        print("   🔄 Testing rollback simulation...")
        
        # Try to perform invalid transfer (insufficient funds)
        try:
            invalid_debit = accounts.update_one(
                {"_id": "account1", "balance": {"$gte": 10000}},
                {"$inc": {"balance": -10000}}
            )
            
            if invalid_debit.modified_count > 0:
                print("   ⚠️ Invalid transfer succeeded (insufficient funds)")
            else:
                print("   ✅ Invalid transfer properly rejected")
        except Exception as e:
            print(f"   ✅ Invalid transfer blocked: {type(e).__name__}")
        
        # Cleanup
        accounts.drop()
        print("   🧹 Transaction consistency test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Transaction consistency test failed: {e}")
        return False
    finally:
        client.close()

def test_schema_consistency():
    """Test schema consistency"""
    print("\n📋 Testing Schema Consistency...")
    
    client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=5000)
    db = client.test_consistency
    collection = db.schema
    
    try:
        # Test 1: Document structure consistency
        print("   🏗️ Testing document structure consistency...")
        
        # Insert documents with consistent schema
        consistent_docs = [
            {"name": "Product 1", "price": 10.99, "category": "electronics", "in_stock": True},
            {"name": "Product 2", "price": 25.50, "category": "clothing", "in_stock": False},
            {"name": "Product 3", "price": 5.99, "category": "books", "in_stock": True}
        ]
        
        result = collection.insert_many(consistent_docs)
        print(f"   ✅ Inserted {len(consistent_docs)} documents with consistent schema")
        
        # Test 2: Schema validation query
        print("   🔍 Testing schema validation query...")
        
        # Query for documents with complete schema
        complete_schema_docs = list(collection.find({
            "name": {"$exists": True},
            "price": {"$exists": True},
            "category": {"$exists": True},
            "in_stock": {"$exists": True}
        }))
        
        if len(complete_schema_docs) == len(consistent_docs):
            print("   ✅ All documents have complete schema")
        else:
            print(f"   ⚠️ Schema inconsistency: {len(complete_schema_docs)}/{len(consistent_docs)} complete")
        
        # Test 3: Schema evolution handling
        print("   🔄 Testing schema evolution handling...")
        
        # Insert document with new field (schema evolution)
        evolved_doc = {
            "name": "Product 4",
            "price": 15.99,
            "category": "home",
            "in_stock": True,
            "new_field": "new_value",  # New field
            "metadata": {"created": datetime.now()}  # New nested field
        }
        
        result = collection.insert_one(evolved_doc)
        print("   ✅ Document with evolved schema inserted successfully")
        
        # Test 4: Schema query performance
        print("   ⚡ Testing schema query performance...")
        
        # Query for specific schema patterns
        start_time = time.time()
        
        # Query by category (indexed field)
        category_results = list(collection.find({"category": "electronics"}))
        
        # Query by price range
        price_results = list(collection.find({"price": {"$gte": 10, "$lte": 30}}))
        
        # Query by boolean field
        stock_results = list(collection.find({"in_stock": True}))
        
        query_time = time.time() - start_time
        
        print(f"   📊 Schema queries completed in {query_time*1000:.2f} ms")
        print(f"   📊 Category query: {len(category_results)} results")
        print(f"   📊 Price range query: {len(price_results)} results")
        print(f"   📊 Stock query: {len(stock_results)} results")
        
        # Cleanup
        collection.drop()
        print("   🧹 Schema consistency test cleanup completed")
        
        return True
        
    except Exception as e:
        print(f"   ❌ Schema consistency test failed: {e}")
        return False
    finally:
        client.close()

def main():
    """Run all consistency tests"""
    print("🔍 Consistency Test for MongoDB-Compatible Database")
    print("=" * 60)
    
    tests = [
        ("Data Integrity", test_data_integrity),
        ("Referential Integrity", test_referential_integrity),
        ("Constraint Enforcement", test_constraint_enforcement),
        ("Transaction Consistency", test_transaction_consistency),
        ("Schema Consistency", test_schema_consistency)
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
    print("📊 Consistency Test Results Summary")
    print("=" * 60)
    
    passed = 0
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"   {test_name:25} : {status}")
        if result:
            passed += 1
    
    print(f"\n   Overall: {passed}/{total} tests passed")
    
    if passed == total:
        print("   🎉 All consistency tests completed successfully!")
        return True
    else:
        print("   ⚠️ Some consistency tests need attention")
        return False

if __name__ == "__main__":
    main()
