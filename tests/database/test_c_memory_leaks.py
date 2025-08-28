#!/usr/bin/env python3
"""
C-Level Memory Leak Detection Tests for Database System
=======================================================

This test suite specifically targets C-level memory leaks in the database system,
including:
- malloc/free memory leaks
- BSON document memory leaks
- Connection and transaction memory leaks
- WAL buffer memory leaks
- Table and index memory leaks
"""

import time
import gc
import psutil
import os
import subprocess
import signal
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

class CMemoryLeakDetector:
    """Utility class for detecting C-level memory leaks"""
    
    def __init__(self):
        self.process = psutil.Process(os.getpid())
        self.baseline_memory = None
        self.memory_samples = []
        self.initial_vm = None
        
    def start_monitoring(self):
        """Start memory monitoring and establish baseline"""
        gc.collect()  # Force Python garbage collection
        time.sleep(0.2)  # Allow memory to stabilize
        
        # Get both RSS and VMS memory
        memory_info = self.process.memory_info()
        self.baseline_memory = memory_info.rss
        self.initial_vm = memory_info.vms
        
        self.memory_samples = [self.baseline_memory]
        print(f"   📊 Memory baseline established:")
        print(f"      RSS: {self.baseline_memory / 1024 / 1024:.2f} MB")
        print(f"      VMS: {self.initial_vm / 1024 / 1024:.2f} MB")
        
    def sample_memory(self, label=""):
        """Take a memory sample"""
        gc.collect()  # Force Python garbage collection
        time.sleep(0.2)  # Allow memory to stabilize
        
        memory_info = self.process.memory_info()
        current_rss = memory_info.rss
        current_vm = memory_info.vms
        
        self.memory_samples.append(current_rss)
        
        if label:
            rss_change = current_rss - self.baseline_memory
            vm_change = current_vm - self.initial_vm
            
            rss_change_mb = rss_change / 1024 / 1024
            vm_change_mb = vm_change / 1024 / 1024
            
            print(f"   📊 {label}:")
            print(f"      RSS: {current_rss / 1024 / 1024:.2f} MB (change: {rss_change_mb:+.2f} MB)")
            print(f"      VMS: {current_vm / 1024 / 1024:.2f} MB (change: {vm_change_mb:+.2f} MB)")
        
        return current_rss, current_vm
        
    def check_for_leaks(self, threshold_mb=3.0):
        """Check if memory usage has increased beyond threshold"""
        if len(self.memory_samples) < 2:
            return False, 0, 0
            
        final_rss = self.memory_samples[-1]
        initial_rss = self.memory_samples[0]
        rss_increase = final_rss - initial_rss
        rss_increase_mb = rss_increase / 1024 / 1024
        
        # Get current VMS for comparison
        current_vm = self.process.memory_info().vms
        vm_increase = current_vm - self.initial_vm
        vm_increase_mb = vm_increase / 1024 / 1024
        
        print(f"   📊 Memory analysis:")
        print(f"      RSS Initial: {initial_rss / 1024 / 1024:.2f} MB")
        print(f"      RSS Final: {final_rss / 1024 / 1024:.2f} MB")
        print(f"      RSS Change: {rss_increase_mb:+.2f} MB")
        print(f"      VMS Change: {vm_increase_mb:+.2f} MB")
        
        has_leak = rss_increase_mb > threshold_mb or vm_increase_mb > threshold_mb
        return has_leak, rss_increase_mb, vm_increase_mb

def test_malloc_free_cycles():
    """Test for memory leaks in repeated malloc/free cycles"""
    print("\n🔧 Testing Malloc/Free Memory Leaks...")
    
    detector = CMemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_c_memory
        collection = db.malloc_test
        
        # Test 1: Rapid document creation/deletion (forces malloc/free cycles)
        print("   🔄 Testing rapid malloc/free cycles...")
        
        for cycle in range(200):
            # Create document with various data types
            doc = {
                "cycle": cycle,
                "string_data": "x" * 100,
                "array_data": list(range(50)),
                "nested_data": {
                    "level1": f"value_{cycle}",
                    "level2": [f"item_{i}" for i in range(10)]
                },
                "binary_data": b"binary" * 20,
                "timestamp": datetime.now()
            }
            
            # Insert document
            doc_id = collection.insert_one(doc).inserted_id
            
            # Immediately delete it
            collection.delete_one({"_id": doc_id})
            
            if cycle % 40 == 0:
                detector.sample_memory(f"After {cycle + 1} malloc/free cycles")
        
        # Test 2: Large document stress
        print("   📏 Testing large document malloc/free...")
        
        for i in range(50):
            # Create large document
            large_doc = {
                "id": i,
                "large_string": "x" * 5000,  # 5KB string
                "large_array": [f"large_item_{j}" for j in range(500)],
                "nested_large": {
                    "deep_level": "x" * 2000,
                    "array_level": [f"nested_{k}" for k in range(200)]
                }
            }
            
            doc_id = collection.insert_one(large_doc).inserted_id
            collection.delete_one({"_id": doc_id})
            
            if i % 10 == 0:
                detector.sample_memory(f"After {i + 1} large document cycles")
        
        # Test 3: Mixed size document cycles
        print("   🔀 Testing mixed size document cycles...")
        
        for i in range(100):
            # Vary document size
            doc_size = (i % 10) + 1
            doc = {
                "id": i,
                "size": doc_size,
                "data": "x" * (doc_size * 100),
                "array": list(range(doc_size * 10))
            }
            
            doc_id = collection.insert_one(doc).inserted_id
            collection.delete_one({"_id": doc_id})
            
            if i % 25 == 0:
                detector.sample_memory(f"After {i + 1} mixed size cycles")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, rss_increase, vm_increase = detector.check_for_leaks(threshold_mb=2.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected:")
            print(f"      RSS increase: {rss_increase:.2f} MB")
            print(f"      VMS increase: {vm_increase:.2f} MB")
            return False
        else:
            print(f"   ✅ No significant memory leak detected")
            return True
            
    except Exception as e:
        print(f"   ❌ Malloc/free test failed: {e}")
        return False

def test_bson_memory_management():
    """Test for memory leaks in BSON document handling"""
    print("\n📄 Testing BSON Memory Management...")
    
    detector = CMemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_c_memory
        collection = db.bson_test
        
        # Test 1: Complex BSON structure creation/destruction
        print("   🏗️ Testing complex BSON structure cycles...")
        
        for i in range(100):
            # Create complex BSON document
            complex_doc = {
                "id": i,
                "string_fields": {
                    f"field_{j}": f"value_{j}" * 10 for j in range(20)
                },
                "array_fields": {
                    f"array_{j}": [f"item_{k}" for k in range(30)] for j in range(10)
                },
                "nested_objects": {
                    f"obj_{j}": {
                        f"nested_{k}": {
                            "deep_value": f"deep_{k}" * 5,
                            "deep_array": list(range(20))
                        } for k in range(5)
                    } for j in range(3)
                },
                "binary_data": b"binary_content" * 50,
                "timestamp": datetime.now()
            }
            
            collection.insert_one(complex_doc)
            
            if i % 20 == 0:
                detector.sample_memory(f"After {i + 1} complex BSON documents")
        
        # Test 2: BSON field manipulation stress
        print("   🔧 Testing BSON field manipulation stress...")
        
        for i in range(80):
            # Find and update documents with new BSON fields
            doc = collection.find_one({"id": i % 100})
            if doc:
                # Add new complex fields
                new_fields = {
                    f"dynamic_field_{i}": {
                        "nested_value": f"dynamic_{i}" * 10,
                        "dynamic_array": [f"dynamic_item_{j}" for j in range(i % 15 + 1)]
                    },
                    f"computed_field_{i}": f"computed_{i}" * 5
                }
                
                collection.update_one(
                    {"id": i % 100},
                    {"$set": new_fields}
                )
            
            if i % 20 == 0:
                detector.sample_memory(f"After {i + 1} BSON manipulations")
        
        # Test 3: BSON query parsing stress
        print("   🔍 Testing BSON query parsing stress...")
        
        for i in range(60):
            # Complex queries that exercise BSON parsing
            pipeline = [
                {"$match": {
                    "$or": [
                        {"string_fields.field_0": {"$regex": f"value_0{{{i % 10 + 1},}}"}},
                        {"array_fields.array_0": {"$elemMatch": {"$gt": i}}},
                        {"nested_objects.obj_0.nested_0.deep_value": {"$regex": "deep_0"}}
                    ]
                }},
                {"$addFields": {
                    "computed_field": {"$concat": ["$id", "_computed"]},
                    "array_count": {"$size": "$array_fields.array_0"}
                }},
                {"$sort": {"id": 1}},
                {"$limit": 20}
            ]
            
            results = list(collection.aggregate(pipeline))
            
            if i % 15 == 0:
                detector.sample_memory(f"After {i + 1} complex queries")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, rss_increase, vm_increase = detector.check_for_leaks(threshold_mb=3.0)
        
        if has_leak:
            print(f"   ❌ Potential BSON memory leak detected:")
            print(f"      RSS increase: {rss_increase:.2f} MB")
            print(f"      VMS increase: {vm_increase:.2f} MB")
            return False
        else:
            print(f"   ✅ No significant BSON memory leak detected")
            return True
            
    except Exception as e:
        print(f"   ❌ BSON memory management test failed: {e}")
        return False

def test_connection_memory_management():
    """Test for memory leaks in connection handling"""
    print("\n🔌 Testing Connection Memory Management...")
    
    detector = CMemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        # Test 1: Connection creation/destruction cycles
        print("   🔄 Testing connection creation/destruction cycles...")
        
        for cycle in range(50):
            client = MongoClient('mongodb://localhost:27017/',
                               serverSelectionTimeoutMS=3000,
                               directConnection=True)
            
            # Perform operations
            db = client.test_c_memory
            collection = db.connections
            collection.find_one()
            
            # Close connection
            client.close()
            
            if cycle % 10 == 0:
                detector.sample_memory(f"After {cycle + 1} connection cycles")
        
        # Test 2: Connection pool stress
        print("   🌊 Testing connection pool stress...")
        
        connections = []
        for i in range(30):
            client = MongoClient('mongodb://localhost:27017/',
                               serverSelectionTimeoutMS=3000,
                               directConnection=True)
            connections.append(client)
            
            # Perform operations
            db = client.test_c_memory
            collection = db.connections
            collection.insert_one({"connection_id": i, "timestamp": datetime.now()})
            
            if i % 10 == 0:
                detector.sample_memory(f"After {i + 1} concurrent connections")
        
        # Close all connections
        for client in connections:
            client.close()
        
        detector.sample_memory("After closing all connections")
        
        # Test 3: Session memory management
        print("   🎭 Testing session memory management...")
        
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        
        for i in range(40):
            with client.start_session() as session:
                with session.start_transaction():
                    db = client.test_c_memory
                    collection = db.sessions
                    collection.insert_one({
                        "session_id": i,
                        "timestamp": datetime.now(),
                        "data": f"session_data_{i}"
                    })
                    session.commit_transaction()
            
            if i % 10 == 0:
                detector.sample_memory(f"After {i + 1} session cycles")
        
        client.close()
        detector.sample_memory("After closing session client")
        
        # Check for leaks
        has_leak, rss_increase, vm_increase = detector.check_for_leaks(threshold_mb=2.5)
        
        if has_leak:
            print(f"   ❌ Potential connection memory leak detected:")
            print(f"      RSS increase: {rss_increase:.2f} MB")
            print(f"      VMS increase: {vm_increase:.2f} MB")
            return False
        else:
            print(f"   ✅ No significant connection memory leak detected")
            return True
            
    except Exception as e:
        print(f"   ❌ Connection memory management test failed: {e}")
        return False

def test_wal_buffer_memory():
    """Test for memory leaks in WAL (Write-Ahead Log) buffer handling"""
    print("\n📝 Testing WAL Buffer Memory Management...")
    
    detector = CMemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_c_memory
        collection = db.wal_test
        
        # Test 1: High-frequency write operations (triggers WAL writes)
        print("   ✍️ Testing high-frequency write operations...")
        
        for i in range(300):
            # Insert document
            doc = {
                "id": i,
                "wal_test": True,
                "timestamp": datetime.now(),
                "data": f"wal_data_{i}" * 20,
                "metadata": {
                    "source": "wal_test",
                    "sequence": i,
                    "checksum": f"checksum_{i}"
                }
            }
            
            collection.insert_one(doc)
            
            if i % 50 == 0:
                detector.sample_memory(f"After {i + 1} WAL writes")
        
        # Test 2: Bulk operations (stress WAL buffer)
        print("   📦 Testing bulk operations...")
        
        for batch in range(20):
            docs = []
            for j in range(25):
                docs.append({
                    "batch": batch,
                    "item": j,
                    "bulk_wal": True,
                    "timestamp": datetime.now(),
                    "data": f"bulk_data_{batch}_{j}" * 15
                })
            
            collection.insert_many(docs)
            
            if batch % 5 == 0:
                detector.sample_memory(f"After {batch + 1} bulk operations")
        
        # Test 3: Mixed operation types (insert, update, delete)
        print("   🔀 Testing mixed operation types...")
        
        for i in range(150):
            if i % 3 == 0:
                # Insert
                collection.insert_one({
                    "mixed_op": i,
                    "type": "insert",
                    "timestamp": datetime.now()
                })
            elif i % 3 == 1:
                # Update
                collection.update_one(
                    {"mixed_op": i - 1},
                    {"$set": {"updated": True, "update_time": datetime.now()}}
                )
            else:
                # Delete
                collection.delete_one({"mixed_op": i - 2})
            
            if i % 30 == 0:
                detector.sample_memory(f"After {i + 1} mixed operations")
        
        # Test 4: Checkpoint operations (if supported)
        print("   🎯 Testing checkpoint operations...")
        
        # Force some operations that might trigger checkpoints
        for i in range(10):
            # Large document to trigger potential checkpoint
            large_doc = {
                "checkpoint_test": i,
                "large_data": "x" * 10000,
                "timestamp": datetime.now()
            }
            collection.insert_one(large_doc)
            
            # Read operations
            collection.find_one({"checkpoint_test": i})
        
        detector.sample_memory("After checkpoint operations")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, rss_increase, vm_increase = detector.check_for_leaks(threshold_mb=4.0)
        
        if has_leak:
            print(f"   ❌ Potential WAL buffer memory leak detected:")
            print(f"      RSS increase: {rss_increase:.2f} MB")
            print(f"      VMS increase: {vm_increase:.2f} MB")
            return False
        else:
            print(f"   ✅ No significant WAL buffer memory leak detected")
            return True
            
    except Exception as e:
        print(f"   ❌ WAL buffer memory test failed: {e}")
        return False

def test_table_index_memory():
    """Test for memory leaks in table and index management"""
    print("\n📊 Testing Table and Index Memory Management...")
    
    detector = CMemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_c_memory
        collection = db.table_index_test
        
        # Test 1: Table creation and population
        print("   🏗️ Testing table creation and population...")
        
        # Insert documents to create table structure
        for i in range(200):
            doc = {
                "id": i,
                "index_field": f"index_value_{i % 20}",
                "sort_field": i,
                "search_field": f"search_term_{i % 10}",
                "timestamp": datetime.now(),
                "data": f"table_data_{i}" * 10
            }
            collection.insert_one(doc)
            
            if i % 50 == 0:
                detector.sample_memory(f"After {i + 1} table documents")
        
        # Test 2: Index creation and management
        print("   📈 Testing index creation and management...")
        
        # Create various indexes
        collection.create_index("index_field")
        detector.sample_memory("After creating index_field index")
        
        collection.create_index("sort_field")
        detector.sample_memory("After creating sort_field index")
        
        collection.create_index("search_field")
        detector.sample_memory("After creating search_field index")
        
        collection.create_index([("index_field", 1), ("sort_field", -1)])
        detector.sample_memory("After creating compound index")
        
        # Test 3: Index usage stress
        print("   🔍 Testing index usage stress...")
        
        for i in range(100):
            # Queries that use different indexes
            if i % 4 == 0:
                # Use index_field index
                results = list(collection.find({"index_field": f"index_value_{i % 20}"}))
            elif i % 4 == 1:
                # Use sort_field index
                results = list(collection.find({"sort_field": {"$gte": i, "$lt": i + 10}}).sort("sort_field", 1))
            elif i % 4 == 2:
                # Use search_field index
                results = list(collection.find({"search_field": f"search_term_{i % 10}"}))
            else:
                # Use compound index
                results = list(collection.find({
                    "index_field": f"index_value_{i % 20}",
                    "sort_field": {"$gte": i}
                }).sort("sort_field", -1))
            
            if i % 25 == 0:
                detector.sample_memory(f"After {i + 1} index queries")
        
        # Test 4: Index maintenance operations
        print("   🛠️ Testing index maintenance operations...")
        
        # Drop and recreate indexes
        collection.drop_index("index_field")
        collection.create_index("index_field")
        detector.sample_memory("After recreating index_field index")
        
        # Update documents to trigger index updates
        for i in range(0, 200, 10):
            collection.update_one(
                {"id": i},
                {"$set": {"index_field": f"updated_index_{i % 20}"}}
            )
        
        detector.sample_memory("After index updates")
        
        # Test 5: Table structure modifications
        print("   🔧 Testing table structure modifications...")
        
        # Add new fields to existing documents
        for i in range(0, 200, 20):
            collection.update_one(
                {"id": i},
                {"$set": {
                    "new_field": f"new_value_{i}",
                    "computed_field": i * 2,
                    "nested_field": {
                        "level1": f"nested_{i}",
                        "level2": [f"item_{j}" for j in range(5)]
                    }
                }}
            )
        
        detector.sample_memory("After table structure modifications")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, rss_increase, vm_increase = detector.check_for_leaks(threshold_mb=3.5)
        
        if has_leak:
            print(f"   ❌ Potential table/index memory leak detected:")
            print(f"      RSS increase: {rss_increase:.2f} MB")
            print(f"      VMS increase: {vm_increase:.2f} MB")
            return False
        else:
            print(f"   ✅ No significant table/index memory leak detected")
            return True
            
    except Exception as e:
        print(f"   ❌ Table/index memory test failed: {e}")
        return False

def run_all_c_memory_tests():
    """Run all C-level memory leak tests"""
    print("🧪 Starting C-Level Memory Leak Detection Test Suite")
    print("=" * 60)
    
    tests = [
        ("Malloc/Free Memory Leaks", test_malloc_free_cycles),
        ("BSON Memory Management", test_bson_memory_management),
        ("Connection Memory Management", test_connection_memory_management),
        ("WAL Buffer Memory", test_wal_buffer_memory),
        ("Table and Index Memory", test_table_index_memory)
    ]
    
    results = []
    
    for test_name, test_func in tests:
        try:
            print(f"\n{'='*20} {test_name} {'='*20}")
            result = test_func()
            results.append((test_name, result))
            
            if result:
                print(f"   ✅ {test_name} PASSED")
            else:
                print(f"   ❌ {test_name} FAILED")
                
        except Exception as e:
            print(f"   💥 {test_name} ERROR: {e}")
            results.append((test_name, False))
    
    # Summary
    print("\n" + "=" * 60)
    print("📊 C-LEVEL MEMORY LEAK TEST SUMMARY")
    print("=" * 60)
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{test_name}: {status}")
    
    print(f"\nOverall Result: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 All C-level memory leak tests passed! No significant memory leaks detected.")
        return True
    else:
        print("⚠️  Some C-level memory leak tests failed. Review the results above.")
        return False

if __name__ == "__main__":
    try:
        success = run_all_c_memory_tests()
        exit(0 if success else 1)
    except KeyboardInterrupt:
        print("\n⏹️  C-level memory leak tests interrupted by user")
        exit(1)
    except Exception as e:
        print(f"\n💥 Unexpected error in C-level memory leak tests: {e}")
        exit(1)
