#!/usr/bin/env python3
"""
Memory Leak Detection Tests for Database System
===============================================

This test suite specifically targets memory leakage in the database system,
including:
- Connection memory leaks
- Transaction memory leaks
- BSON document memory leaks
- Large document memory leaks
- Concurrent operation memory leaks
- Stress test memory leaks
"""

import time
import threading
import gc
import psutil
import os
import signal
from datetime import datetime
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError
from concurrent.futures import ThreadPoolExecutor, as_completed
import statistics

class MemoryLeakDetector:
    """Utility class for detecting memory leaks during tests"""
    
    def __init__(self):
        self.process = psutil.Process(os.getpid())
        self.baseline_memory = None
        self.memory_samples = []
        
    def start_monitoring(self):
        """Start memory monitoring and establish baseline"""
        gc.collect()  # Force garbage collection
        time.sleep(0.1)  # Allow memory to stabilize
        self.baseline_memory = self.process.memory_info().rss
        self.memory_samples = [self.baseline_memory]
        print(f"   📊 Memory baseline established: {self.baseline_memory / 1024 / 1024:.2f} MB")
        
    def sample_memory(self, label=""):
        """Take a memory sample"""
        gc.collect()  # Force garbage collection
        time.sleep(0.1)  # Allow memory to stabilize
        current_memory = self.process.memory_info().rss
        self.memory_samples.append(current_memory)
        
        if label:
            change = current_memory - self.baseline_memory
            change_mb = change / 1024 / 1024
            print(f"   📊 {label}: {current_memory / 1024 / 1024:.2f} MB (change: {change_mb:+.2f} MB)")
        
        return current_memory
        
    def check_for_leaks(self, threshold_mb=5.0):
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
        
    def get_memory_stats(self):
        """Get detailed memory statistics"""
        memory_info = self.process.memory_info()
        return {
            'rss': memory_info.rss,
            'vms': memory_info.vms,
            'percent': self.process.memory_percent()
        }

def test_connection_memory_leaks():
    """Test for memory leaks in connection handling"""
    print("\n🔌 Testing Connection Memory Leaks...")
    
    detector = MemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        # Test 1: Multiple connection creation/destruction cycles
        print("   🔄 Testing connection creation/destruction cycles...")
        
        for cycle in range(10):
            client = MongoClient('mongodb://localhost:27017/', 
                               serverSelectionTimeoutMS=3000,
                               directConnection=True)
            
            # Perform a simple operation
            db = client.test_memory
            collection = db.connections
            collection.find_one()
            
            client.close()
            
            if cycle % 3 == 0:
                detector.sample_memory(f"After {cycle + 1} connection cycles")
        
        # Test 2: Connection pool stress
        print("   🌊 Testing connection pool stress...")
        
        connections = []
        for i in range(20):
            client = MongoClient('mongodb://localhost:27017/',
                               serverSelectionTimeoutMS=3000,
                               directConnection=True)
            connections.append(client)
            
            if i % 5 == 0:
                detector.sample_memory(f"After {i + 1} concurrent connections")
        
        # Close all connections
        for client in connections:
            client.close()
        
        detector.sample_memory("After closing all connections")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=2.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ Connection memory leak test failed: {e}")
        return False

def test_transaction_memory_leaks():
    """Test for memory leaks in transaction handling"""
    print("\n💼 Testing Transaction Memory Leaks...")
    
    detector = MemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_memory
        collection = db.transactions
        
        # Test 1: Multiple transaction cycles
        print("   🔄 Testing transaction cycles...")
        
        for cycle in range(15):
            # Start session
            with client.start_session() as session:
                with session.start_transaction():
                    # Perform operations
                    collection.insert_one({
                        "cycle": cycle,
                        "timestamp": datetime.now(),
                        "data": f"transaction_data_{cycle}"
                    })
                    
                    # Read data
                    collection.find_one({"cycle": cycle})
                    
                    # Commit transaction
                    session.commit_transaction()
            
            if cycle % 5 == 0:
                detector.sample_memory(f"After {cycle + 1} transaction cycles")
        
        # Test 2: Long-running transactions
        print("   ⏱️ Testing long-running transactions...")
        
        for i in range(5):
            session = client.start_session()
            session.start_transaction()
            
            # Perform multiple operations
            for j in range(10):
                collection.insert_one({
                    "long_tx": i,
                    "operation": j,
                    "timestamp": datetime.now()
                })
            
            # Rollback some transactions
            if i % 2 == 0:
                session.abort_transaction()
            else:
                session.commit_transaction()
            
            session.end_session()
            
            detector.sample_memory(f"After long transaction {i + 1}")
        
        client.close()
        detector.sample_memory("After closing client")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=3.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ Transaction memory leak test failed: {e}")
        return False

def test_bson_document_memory_leaks():
    """Test for memory leaks in BSON document handling"""
    print("\n📄 Testing BSON Document Memory Leaks...")
    
    detector = MemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_memory
        collection = db.bson_documents
        
        # Test 1: Large BSON documents
        print("   📏 Testing large BSON documents...")
        
        for i in range(20):
            # Create large document with various BSON types
            large_doc = {
                "id": i,
                "string_field": "x" * 1000,
                "array_field": list(range(100)),
                "nested_doc": {
                    "level1": {
                        "level2": {
                            "level3": "deep_nested_value",
                            "array": [f"item_{j}" for j in range(50)]
                        }
                    }
                },
                "binary_data": b"binary_data" * 100,
                "timestamp": datetime.now(),
                "boolean_field": True,
                "null_field": None,
                "double_field": 3.14159,
                "int_field": 42
            }
            
            collection.insert_one(large_doc)
            
            if i % 5 == 0:
                detector.sample_memory(f"After {i + 1} large documents")
        
        # Test 2: BSON field manipulation
        print("   🔧 Testing BSON field manipulation...")
        
        for i in range(30):
            doc = collection.find_one({"id": i % 20})
            if doc:
                # Update with new BSON fields
                collection.update_one(
                    {"id": i % 20},
                    {"$set": {
                        f"new_field_{i}": f"value_{i}",
                        "updated_timestamp": datetime.now(),
                        "dynamic_array": [f"dynamic_{j}" for j in range(i % 10 + 1)]
                    }}
                )
            
            if i % 10 == 0:
                detector.sample_memory(f"After {i + 1} BSON manipulations")
        
        # Test 3: BSON query operations
        print("   🔍 Testing BSON query operations...")
        
        for i in range(25):
            # Complex queries that exercise BSON parsing
            results = list(collection.find({
                "$or": [
                    {"string_field": {"$regex": f"x{{{i % 10 + 1},}}"}},
                    {"array_field": {"$elemMatch": {"$gt": i}}},
                    {"nested_doc.level1.level2.level3": "deep_nested_value"}
                ]
            }).limit(10))
            
            if i % 8 == 0:
                detector.sample_memory(f"After {i + 1} complex queries")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=4.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ BSON document memory leak test failed: {e}")
        return False

def test_concurrent_memory_leaks():
    """Test for memory leaks under concurrent operations"""
    print("\n⚡ Testing Concurrent Operation Memory Leaks...")
    
    detector = MemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_memory
        collection = db.concurrent_ops
        
        # Test 1: Concurrent insert operations
        print("   📝 Testing concurrent insert operations...")
        
        def concurrent_insert_worker(worker_id):
            """Worker function for concurrent inserts"""
            try:
                for i in range(50):
                    doc = {
                        "worker_id": worker_id,
                        "operation": i,
                        "timestamp": datetime.now(),
                        "data": f"concurrent_data_{worker_id}_{i}" * 10
                    }
                    collection.insert_one(doc)
                    
                    if i % 20 == 0:
                        time.sleep(0.01)  # Small delay to allow other operations
                        
            except Exception as e:
                print(f"      Worker {worker_id} error: {e}")
                return False
            return True
        
        # Run concurrent workers
        with ThreadPoolExecutor(max_workers=8) as executor:
            futures = [executor.submit(concurrent_insert_worker, i) for i in range(8)]
            
            # Monitor memory during execution
            for i, future in enumerate(as_completed(futures)):
                if i % 2 == 0:
                    detector.sample_memory(f"During concurrent execution {i + 1}")
                future.result()
        
        detector.sample_memory("After concurrent inserts")
        
        # Test 2: Concurrent read operations
        print("   📖 Testing concurrent read operations...")
        
        def concurrent_read_worker(worker_id):
            """Worker function for concurrent reads"""
            try:
                for i in range(100):
                    # Complex queries to stress BSON parsing
                    results = list(collection.find({
                        "worker_id": {"$in": [worker_id, (worker_id + 1) % 8]},
                        "operation": {"$gte": i, "$lt": i + 10}
                    }).limit(20))
                    
                    if i % 25 == 0:
                        time.sleep(0.01)
                        
            except Exception as e:
                print(f"      Read worker {worker_id} error: {e}")
                return False
            return True
        
        # Run concurrent read workers
        with ThreadPoolExecutor(max_workers=6) as executor:
            futures = [executor.submit(concurrent_read_worker, i) for i in range(6)]
            
            for i, future in enumerate(as_completed(futures)):
                if i % 2 == 0:
                    detector.sample_memory(f"During concurrent reads {i + 1}")
                future.result()
        
        detector.sample_memory("After concurrent reads")
        
        # Test 3: Mixed concurrent operations
        print("   🔀 Testing mixed concurrent operations...")
        
        def mixed_worker(worker_id):
            """Worker function for mixed operations"""
            try:
                for i in range(30):
                    if i % 3 == 0:
                        # Insert
                        collection.insert_one({
                            "mixed_worker": worker_id,
                            "operation": i,
                            "type": "insert",
                            "timestamp": datetime.now()
                        })
                    elif i % 3 == 1:
                        # Update
                        collection.update_one(
                            {"mixed_worker": worker_id, "operation": i - 1},
                            {"$set": {"updated": True, "update_time": datetime.now()}}
                        )
                    else:
                        # Read
                        collection.find_one({"mixed_worker": worker_id})
                        
                    if i % 10 == 0:
                        time.sleep(0.01)
                        
            except Exception as e:
                print(f"      Mixed worker {worker_id} error: {e}")
                return False
            return True
        
        # Run mixed operation workers
        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = [executor.submit(mixed_worker, i) for i in range(4)]
            
            for future in as_completed(futures):
                future.result()
        
        detector.sample_memory("After mixed concurrent operations")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=5.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ Concurrent memory leak test failed: {e}")
        return False

def test_stress_memory_leaks():
    """Test for memory leaks under extreme stress conditions"""
    print("\n💥 Testing Stress Memory Leaks...")
    
    detector = MemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_memory
        collection = db.stress_test
        
        # Test 1: Rapid document creation/deletion cycles
        print("   🔄 Testing rapid create/delete cycles...")
        
        for cycle in range(100):
            # Create document
            doc_id = collection.insert_one({
                "cycle": cycle,
                "stress_test": True,
                "timestamp": datetime.now(),
                "data": "x" * 500  # 500 bytes of data
            }).inserted_id
            
            # Immediately delete it
            collection.delete_one({"_id": doc_id})
            
            if cycle % 20 == 0:
                detector.sample_memory(f"After {cycle + 1} create/delete cycles")
        
        # Test 2: Memory pressure with large documents
        print("   📏 Testing memory pressure with large documents...")
        
        large_docs = []
        for i in range(50):
            # Create very large documents
            large_doc = {
                "id": i,
                "large_string": "x" * 10000,  # 10KB string
                "large_array": [f"item_{j}" for j in range(1000)],
                "nested_data": {
                    "level1": "x" * 5000,
                    "level2": [f"nested_{k}" for k in range(500)]
                },
                "timestamp": datetime.now()
            }
            large_docs.append(large_doc)
        
        # Insert all large documents
        collection.insert_many(large_docs)
        detector.sample_memory("After inserting large documents")
        
        # Read all documents to stress memory
        for i in range(0, 50, 5):
            batch = list(collection.find({"id": {"$gte": i, "$lt": i + 5}}))
            if i % 20 == 0:
                detector.sample_memory(f"After reading batch {i // 5 + 1}")
        
        # Test 3: Aggregation pipeline stress
        print("   🚀 Testing aggregation pipeline stress...")
        
        for i in range(20):
            pipeline = [
                {"$match": {"stress_test": True}},
                {"$addFields": {
                    "computed_field": {"$concat": ["$large_string", "_computed"]},
                    "array_length": {"$size": "$large_array"}
                }},
                {"$group": {
                    "_id": "$id",
                    "total_length": {"$sum": "$array_length"},
                    "avg_length": {"$avg": "$array_length"}
                }},
                {"$sort": {"total_length": -1}},
                {"$limit": 10}
            ]
            
            results = list(collection.aggregate(pipeline))
            
            if i % 5 == 0:
                detector.sample_memory(f"After aggregation {i + 1}")
        
        # Test 4: Index creation stress
        print("   📊 Testing index creation stress...")
        
        # Create multiple indexes
        collection.create_index("stress_test")
        collection.create_index("timestamp")
        collection.create_index("large_string")
        collection.create_index([("id", 1), ("stress_test", 1)])
        
        detector.sample_memory("After creating indexes")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=6.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ Stress memory leak test failed: {e}")
        return False

def test_long_running_memory_leaks():
    """Test for memory leaks in long-running operations"""
    print("\n⏰ Testing Long-Running Memory Leaks...")
    
    detector = MemoryLeakDetector()
    detector.start_monitoring()
    
    try:
        client = MongoClient('mongodb://localhost:27017/',
                           serverSelectionTimeoutMS=3000,
                           directConnection=True)
        db = client.test_memory
        collection = db.long_running
        
        # Test 1: Long-running session with multiple operations
        print("   🕐 Testing long-running session...")
        
        session = client.start_session()
        session.start_transaction()
        
        for i in range(200):
            # Insert document
            collection.insert_one({
                "long_session": True,
                "operation": i,
                "timestamp": datetime.now(),
                "data": f"session_data_{i}"
            })
            
            # Read document
            collection.find_one({"operation": i})
            
            # Update document
            collection.update_one(
                {"operation": i},
                {"$set": {"updated": True, "update_count": 1}}
            )
            
            if i % 50 == 0:
                detector.sample_memory(f"During long session at operation {i}")
        
        session.commit_transaction()
        session.end_session()
        
        detector.sample_memory("After long session")
        
        # Test 2: Extended cursor operations
        print("   📖 Testing extended cursor operations...")
        
        for batch in range(10):
            cursor = collection.find({"long_session": True}).batch_size(20)
            
            batch_count = 0
            for doc in cursor:
                batch_count += 1
                if batch_count % 10 == 0:
                    # Simulate processing delay
                    time.sleep(0.001)
            
            cursor.close()
            
            if batch % 3 == 0:
                detector.sample_memory(f"After cursor batch {batch + 1}")
        
        # Test 3: Sustained write operations
        print("   ✍️ Testing sustained write operations...")
        
        for i in range(300):
            # Bulk insert
            docs = []
            for j in range(10):
                docs.append({
                    "sustained_write": True,
                    "batch": i,
                    "item": j,
                    "timestamp": datetime.now(),
                    "data": f"sustained_data_{i}_{j}" * 5
                })
            
            collection.insert_many(docs)
            
            if i % 60 == 0:
                detector.sample_memory(f"During sustained writes at batch {i}")
        
        # Cleanup
        collection.drop()
        client.close()
        detector.sample_memory("After cleanup and client close")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=7.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ Long-running memory leak test failed: {e}")
        return False

def run_all_memory_leak_tests():
    """Run all memory leak tests"""
    print("🧪 Starting Memory Leak Detection Test Suite")
    print("=" * 60)
    
    tests = [
        ("Connection Memory Leaks", test_connection_memory_leaks),
        ("Transaction Memory Leaks", test_transaction_memory_leaks),
        ("BSON Document Memory Leaks", test_bson_document_memory_leaks),
        ("Concurrent Operation Memory Leaks", test_concurrent_memory_leaks),
        ("Stress Memory Leaks", test_stress_memory_leaks),
        ("Long-Running Memory Leaks", test_long_running_memory_leaks)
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
    print("📊 MEMORY LEAK TEST SUMMARY")
    print("=" * 60)
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{test_name}: {status}")
    
    print(f"\nOverall Result: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 All memory leak tests passed! No significant memory leaks detected.")
        return True
    else:
        print("⚠️  Some memory leak tests failed. Review the results above.")
        return False

if __name__ == "__main__":
    try:
        success = run_all_memory_leak_tests()
        exit(0 if success else 1)
    except KeyboardInterrupt:
        print("\n⏹️  Memory leak tests interrupted by user")
        exit(1)
    except Exception as e:
        print(f"\n💥 Unexpected error in memory leak tests: {e}")
        exit(1)
