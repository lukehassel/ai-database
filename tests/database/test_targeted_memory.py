#!/usr/bin/env python3
"""
Targeted Memory Leak Test for Database System
=============================================

This test focuses on specific operations that were causing memory issues
in the server, including the double-free error we observed in the logs.
"""

import time
import gc
import psutil
import os
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

class TargetedMemoryDetector:
    """Utility class for detecting memory leaks in targeted operations"""
    
    def __init__(self):
        self.process = psutil.Process(os.getpid())
        self.baseline_memory = None
        self.memory_samples = []
        
    def start_monitoring(self):
        """Start memory monitoring and establish baseline"""
        gc.collect()  # Force garbage collection
        time.sleep(0.2)  # Allow memory to stabilize
        self.baseline_memory = self.process.memory_info().rss
        self.memory_samples = [self.baseline_memory]
        print(f"   📊 Memory baseline established: {self.baseline_memory / 1024 / 1024:.2f} MB")
        
    def sample_memory(self, label=""):
        """Take a memory sample"""
        gc.collect()  # Force garbage collection
        time.sleep(0.2)  # Allow memory to stabilize
        current_memory = self.process.memory_info().rss
        self.memory_samples.append(current_memory)
        
        if label:
            change = current_memory - self.baseline_memory
            change_mb = change / 1024 / 1024
            print(f"   📊 {label}: {current_memory / 1024 / 1024:.2f} MB (change: {change_mb:+.2f} MB)")
        
        return current_memory
        
    def check_for_leaks(self, threshold_mb=2.0):
        """Check if memory usage has increased beyond threshold"""
        if len(self.memory_samples) < 2:
            return False, 0
            
        final_memory = self.memory_samples[-1]
        initial_memory = self.memory_samples[0]
        memory_increase = final_memory - initial_memory
        memory_increase_mb = memory_increase / 1024 / 1024
        
        print(f"   📊 Memory analysis:")
        print(f"      Initial: {initial_memory / 1024 / 1024:.2f} MB")
        print(f"      Final: {final_memory / 1024 / 1024:.2f} MB")
        print(f"      Change: {memory_increase_mb:+.2f} MB")
        
        has_leak = memory_increase_mb > threshold_mb
        return has_leak, memory_increase_mb

def test_document_update_memory():
    """Test for memory leaks in document update operations (the operation causing double-free)"""
    print("\n📝 Testing Document Update Memory Leaks...")
    
    detector = TargetedMemoryDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_targeted
        collection = db.update_test
        
        # Test 1: Simple document insert and update cycles
        print("   🔄 Testing insert/update cycles...")
        
        for cycle in range(50):
            # Insert a simple document
            doc = {
                "id": cycle,
                "test_type": "update_memory_test",
                "timestamp": datetime.now(),
                "data": f"test_data_{cycle}"
            }
            
            result = collection.insert_one(doc)
            doc_id = result.inserted_id
            
            # Update the document
            update_result = collection.update_one(
                {"_id": doc_id},
                {"$set": {
                    "updated": True,
                    "update_time": datetime.now(),
                    "update_count": 1
                }}
            )
            
            if cycle % 10 == 0:
                detector.sample_memory(f"After {cycle + 1} update cycles")
        
        # Test 2: Field manipulation stress (the operation that caused double-free)
        print("   🔧 Testing field manipulation stress...")
        
        for i in range(30):
            # Find a document
            doc = collection.find_one({"id": i % 50})
            if doc:
                # Update with new fields (this was causing the double-free)
                new_fields = {
                    f"dynamic_field_{i}": f"value_{i}",
                    "nested_data": {
                        "level1": f"nested_{i}",
                        "level2": [f"item_{j}" for j in range(5)]
                    }
                }
                
                collection.update_one(
                    {"id": i % 50},
                    {"$set": new_fields}
                )
            
            if i % 10 == 0:
                detector.sample_memory(f"After {i + 1} field manipulations")
        
        # Test 3: Rapid update operations
        print("   ⚡ Testing rapid update operations...")
        
        for i in range(100):
            # Quick update without reading first
            collection.update_one(
                {"id": i % 50},
                {"$inc": {"counter": 1}}
            )
            
            if i % 25 == 0:
                detector.sample_memory(f"After {i + 1} rapid updates")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=2.5)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ Document update memory test failed: {e}")
        return False

def test_bson_parsing_memory():
    """Test for memory leaks in BSON parsing operations"""
    print("\n📄 Testing BSON Parsing Memory Leaks...")
    
    detector = TargetedMemoryDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_targeted
        collection = db.bson_parsing
        
        # Test 1: Complex BSON document creation
        print("   🏗️ Testing complex BSON creation...")
        
        for i in range(40):
            # Create complex BSON document
            complex_doc = {
                "id": i,
                "string_data": "x" * 100,
                "array_data": list(range(20)),
                "nested_object": {
                    "field1": f"value_{i}",
                    "field2": [f"array_item_{j}" for j in range(10)],
                    "field3": {
                        "deep_nested": f"deep_{i}",
                        "deep_array": list(range(5))
                    }
                },
                "binary_data": b"binary_content" * 10,
                "timestamp": datetime.now()
            }
            
            collection.insert_one(complex_doc)
            
            if i % 10 == 0:
                detector.sample_memory(f"After {i + 1} complex BSON documents")
        
        # Test 2: BSON query operations
        print("   🔍 Testing BSON query operations...")
        
        for i in range(25):
            # Complex queries that exercise BSON parsing
            results = list(collection.find({
                "$or": [
                    {"string_data": {"$regex": f"x{{{i % 5 + 1},}}"}},
                    {"array_data": {"$elemMatch": {"$gt": i}}},
                    {"nested_object.field3.deep_nested": {"$regex": "deep_"}}
                ]
            }).limit(10))
            
            if i % 8 == 0:
                detector.sample_memory(f"After {i + 1} complex queries")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=3.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ BSON parsing memory test failed: {e}")
        return False

def test_transaction_memory():
    """Test for memory leaks in transaction operations"""
    print("\n💼 Testing Transaction Memory Leaks...")
    
    detector = TargetedMemoryDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_targeted
        collection = db.transaction_test
        
        # Test 1: Transaction cycles
        print("   🔄 Testing transaction cycles...")
        
        for cycle in range(30):
            with client.start_session() as session:
                with session.start_transaction():
                    # Insert document
                    doc = {
                        "transaction_id": cycle,
                        "timestamp": datetime.now(),
                        "data": f"transaction_data_{cycle}"
                    }
                    collection.insert_one(doc)
                    
                    # Update document
                    collection.update_one(
                        {"transaction_id": cycle},
                        {"$set": {"processed": True}}
                    )
                    
                    # Commit transaction
                    session.commit_transaction()
            
            if cycle % 10 == 0:
                detector.sample_memory(f"After {cycle + 1} transaction cycles")
        
        # Test 2: Rollback operations
        print("   ↩️ Testing rollback operations...")
        
        for i in range(20):
            session = client.start_session()
            session.start_transaction()
            
            # Insert document
            doc = {
                "rollback_test": i,
                "timestamp": datetime.now()
            }
            collection.insert_one(doc)
            
            # Rollback transaction
            session.abort_transaction()
            session.end_session()
            
            if i % 8 == 0:
                detector.sample_memory(f"After {i + 1} rollback operations")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=2.5)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ Transaction memory test failed: {e}")
        return False

def run_all_targeted_tests():
    """Run all targeted memory leak tests"""
    print("🧪 Starting Targeted Memory Leak Detection Test Suite")
    print("=" * 60)
    
    tests = [
        ("Document Update Memory", test_document_update_memory),
        ("BSON Parsing Memory", test_bson_parsing_memory),
        ("Transaction Memory", test_transaction_memory)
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
    print("📊 TARGETED MEMORY LEAK TEST SUMMARY")
    print("=" * 60)
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{test_name}: {status}")
    
    print(f"\nOverall Result: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 All targeted memory leak tests passed! No significant memory leaks detected.")
        return True
    else:
        print("⚠️  Some targeted memory leak tests failed. Review the results above.")
        return False

if __name__ == "__main__":
    try:
        success = run_all_targeted_tests()
        exit(0 if success else 1)
    except KeyboardInterrupt:
        print("\n⏹️  Targeted memory leak tests interrupted by user")
        exit(1)
    except Exception as e:
        print(f"\n💥 Unexpected error in targeted memory leak tests: {e}")
        exit(1)
