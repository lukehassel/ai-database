#!/usr/bin/env python3
"""
Advanced Race Condition Analysis for AI MongoDB Server

This test suite provides deeper analysis of specific race conditions with detailed
instrumentation to understand exactly where and why race conditions occur.
"""

import pymongo
import threading
import time
import random
import sys
import traceback
import json
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import queue
import collections

class AdvancedRaceConditionAnalyzer:
    def __init__(self, connection_string="mongodb://localhost:27017/"):
        self.connection_string = connection_string
        self.test_db = "advanced_race_test_db"
        self.results = {
            "detailed_analysis": {},
            "timing_data": {},
            "race_conditions": [],
            "data_integrity_violations": []
        }
        
    def connect(self):
        """Create a new MongoDB connection"""
        try:
            client = pymongo.MongoClient(
                self.connection_string, 
                serverSelectionTimeoutMS=3000,
                maxPoolSize=100,
                waitQueueTimeoutMS=15000
            )
            client.admin.command('ping')
            return client
        except Exception as e:
            raise Exception(f"Failed to connect to MongoDB: {e}")
    
    def cleanup_database(self):
        """Clean up test database"""
        try:
            client = self.connect()
            client.drop_database(self.test_db)
            client.close()
        except:
            pass
    
    def test_detailed_insert_race_analysis(self):
        """Detailed analysis of insert race conditions"""
        print("🔬 Test 1: Detailed Insert Race Analysis")
        
        insert_timing = collections.defaultdict(list)
        insert_results = queue.Queue()
        error_details = queue.Queue()
        
        def instrumented_insert_worker(worker_id, batch_size):
            """Insert worker with detailed timing and error tracking"""
            worker_results = {
                "worker_id": worker_id,
                "successful_inserts": 0,
                "failed_inserts": 0,
                "inserted_ids": [],
                "timing_data": [],
                "errors": []
            }
            
            try:
                client = self.connect()
                db = client[self.test_db]
                collection = db.detailed_insert_race
                
                for i in range(batch_size):
                    start_time = time.time()
                    
                    try:
                        doc = {
                            "worker_id": worker_id,
                            "sequence": i,
                            "timestamp": time.time(),
                            "random_data": random.randint(1, 1000000),
                            "payload": f"worker_{worker_id}_doc_{i}_" + "x" * 100
                        }
                        
                        result = collection.insert_one(doc)
                        end_time = time.time()
                        
                        worker_results["successful_inserts"] += 1
                        worker_results["inserted_ids"].append(str(result.inserted_id))
                        worker_results["timing_data"].append({
                            "sequence": i,
                            "duration": end_time - start_time,
                            "timestamp": start_time
                        })
                        
                    except Exception as e:
                        end_time = time.time()
                        worker_results["failed_inserts"] += 1
                        worker_results["errors"].append({
                            "sequence": i,
                            "error": str(e),
                            "duration": end_time - start_time
                        })
                    
                    # Small random delay to increase race conditions
                    time.sleep(random.uniform(0.001, 0.003))
                
                client.close()
                insert_results.put(worker_results)
                
            except Exception as e:
                error_details.put(f"Worker {worker_id} failed: {e}")
                insert_results.put(worker_results)
        
        # Run test with many concurrent workers
        num_workers = 20
        batch_size = 25
        
        start_test_time = time.time()
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            futures = [
                executor.submit(instrumented_insert_worker, worker_id, batch_size)
                for worker_id in range(num_workers)
            ]
            
            for future in as_completed(futures):
                future.result()
        
        end_test_time = time.time()
        
        # Collect and analyze results
        all_results = []
        while not insert_results.empty():
            all_results.append(insert_results.get())
        
        # Analysis
        total_expected = num_workers * batch_size
        total_successful = sum(r["successful_inserts"] for r in all_results)
        total_failed = sum(r["failed_inserts"] for r in all_results)
        all_ids = []
        for r in all_results:
            all_ids.extend(r["inserted_ids"])
        
        unique_ids = set(all_ids)
        duplicates = len(all_ids) - len(unique_ids)
        
        print(f"   📊 Insert Analysis Results:")
        print(f"   Expected insertions: {total_expected}")
        print(f"   Successful insertions: {total_successful}")
        print(f"   Failed insertions: {total_failed}")
        print(f"   Total IDs: {len(all_ids)}")
        print(f"   Unique IDs: {len(unique_ids)}")
        print(f"   Duplicate IDs: {duplicates}")
        print(f"   Test duration: {end_test_time - start_test_time:.2f}s")
        
        # Check database state
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.detailed_insert_race
            actual_count = collection.count_documents({})
            print(f"   Actual documents in DB: {actual_count}")
            
            # Check for duplicate content
            pipeline = [
                {"$group": {"_id": {"worker_id": "$worker_id", "sequence": "$sequence"}, "count": {"$sum": 1}}},
                {"$match": {"count": {"$gt": 1}}}
            ]
            content_duplicates = list(collection.aggregate(pipeline))
            print(f"   Content duplicates: {len(content_duplicates)}")
            
            client.close()
        except Exception as e:
            print(f"   ❌ Error checking database state: {e}")
        
        # Store detailed results
        self.results["detailed_analysis"]["insert_race"] = {
            "expected": total_expected,
            "successful": total_successful,
            "failed": total_failed,
            "duplicates": duplicates,
            "content_duplicates": len(content_duplicates) if 'content_duplicates' in locals() else 0,
            "actual_db_count": actual_count if 'actual_count' in locals() else 0
        }
        
        if duplicates > 0 or (actual_count != total_successful):
            print(f"   ❌ RACE CONDITION DETECTED in insert operations")
            return False
        else:
            print(f"   ✅ Insert race condition test passed")
            return True
    
    def test_update_operation_atomicity(self):
        """Test update operation atomicity under high concurrency"""
        print("🔬 Test 2: Update Operation Atomicity Analysis")
        
        # Create test documents with known initial state
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.update_atomicity_test
            collection.drop()
            
            # Insert 10 accounts with $1000 each
            accounts = []
            for i in range(10):
                doc = {
                    "account_id": f"account_{i:03d}",
                    "balance": 1000,
                    "transaction_count": 0,
                    "last_updated": datetime.now()
                }
                result = collection.insert_one(doc)
                accounts.append(str(result.inserted_id))
            
            client.close()
        except Exception as e:
            print(f"   ❌ Setup failed: {e}")
            return False
        
        # Concurrent operations: transfer money between accounts
        operation_results = queue.Queue()
        error_count = 0
        
        def transfer_worker(worker_id, num_transfers):
            """Perform money transfers between random accounts"""
            nonlocal error_count
            worker_stats = {
                "worker_id": worker_id,
                "transfers_attempted": 0,
                "transfers_completed": 0,
                "errors": []
            }
            
            try:
                client = self.connect()
                db = client[self.test_db]
                collection = db.update_atomicity_test
                
                for i in range(num_transfers):
                    try:
                        # Pick two random accounts
                        from_account = f"account_{random.randint(0, 9):03d}"
                        to_account = f"account_{random.randint(0, 9):03d}"
                        
                        if from_account == to_account:
                            continue
                        
                        transfer_amount = random.randint(1, 50)
                        
                        worker_stats["transfers_attempted"] += 1
                        
                        # Debit from source account (only if sufficient balance)
                        debit_result = collection.update_one(
                            {"account_id": from_account, "balance": {"$gte": transfer_amount}},
                            {
                                "$inc": {"balance": -transfer_amount, "transaction_count": 1},
                                "$set": {"last_updated": datetime.now()}
                            }
                        )
                        
                        if debit_result.modified_count > 0:
                            # Credit to destination account
                            credit_result = collection.update_one(
                                {"account_id": to_account},
                                {
                                    "$inc": {"balance": transfer_amount, "transaction_count": 1},
                                    "$set": {"last_updated": datetime.now()}
                                }
                            )
                            
                            if credit_result.modified_count > 0:
                                worker_stats["transfers_completed"] += 1
                            else:
                                # Rollback debit if credit failed
                                collection.update_one(
                                    {"account_id": from_account},
                                    {
                                        "$inc": {"balance": transfer_amount, "transaction_count": -1}
                                    }
                                )
                                worker_stats["errors"].append("Credit failed, rolled back")
                        
                        time.sleep(0.001)  # Small delay
                        
                    except Exception as e:
                        worker_stats["errors"].append(str(e))
                        error_count += 1
                
                client.close()
                operation_results.put(worker_stats)
                
            except Exception as e:
                worker_stats["errors"].append(f"Worker failed: {e}")
                operation_results.put(worker_stats)
        
        # Run concurrent transfers
        num_workers = 15
        transfers_per_worker = 30
        
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            futures = [
                executor.submit(transfer_worker, worker_id, transfers_per_worker)
                for worker_id in range(num_workers)
            ]
            
            for future in as_completed(futures):
                future.result()
        
        # Analyze results
        all_worker_stats = []
        while not operation_results.empty():
            all_worker_stats.append(operation_results.get())
        
        total_attempted = sum(w["transfers_attempted"] for w in all_worker_stats)
        total_completed = sum(w["transfers_completed"] for w in all_worker_stats)
        
        # Check final state consistency
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.update_atomicity_test
            
            final_accounts = list(collection.find().sort("account_id", 1))
            total_final_balance = sum(acc["balance"] for acc in final_accounts)
            total_transactions = sum(acc["transaction_count"] for acc in final_accounts)
            
            print(f"   📊 Transfer Analysis Results:")
            print(f"   Transfers attempted: {total_attempted}")
            print(f"   Transfers completed: {total_completed}")
            print(f"   Initial total balance: {10 * 1000}")
            print(f"   Final total balance: {total_final_balance}")
            print(f"   Total transactions: {total_transactions}")
            print(f"   Balance preserved: {total_final_balance == 10000}")
            
            # Detailed account analysis
            for acc in final_accounts:
                print(f"   {acc['account_id']}: balance=${acc['balance']}, txns={acc['transaction_count']}")
            
            client.close()
            
            # Store results
            self.results["detailed_analysis"]["update_atomicity"] = {
                "attempted": total_attempted,
                "completed": total_completed,
                "initial_balance": 10000,
                "final_balance": total_final_balance,
                "balance_preserved": total_final_balance == 10000,
                "total_transactions": total_transactions
            }
            
            if total_final_balance != 10000:
                print(f"   ❌ ATOMICITY VIOLATION: Money was created or destroyed!")
                self.results["race_conditions"].append("Money creation/destruction in transfers")
                return False
            else:
                print(f"   ✅ Update atomicity test passed")
                return True
                
        except Exception as e:
            print(f"   ❌ Error analyzing final state: {e}")
            return False
    
    def test_concurrent_schema_evolution(self):
        """Test how the server handles concurrent schema changes"""
        print("🔬 Test 3: Concurrent Schema Evolution Analysis")
        
        schema_results = queue.Queue()
        
        def schema_modifier_worker(worker_id, modifications):
            """Worker that adds fields with different schemas"""
            worker_results = {
                "worker_id": worker_id,
                "modifications": 0,
                "errors": []
            }
            
            try:
                client = self.connect()
                db = client[self.test_db]
                collection = db.schema_evolution_test
                
                for i in range(modifications):
                    try:
                        # Each worker adds documents with different field types
                        doc = {
                            "worker_id": worker_id,
                            "doc_id": i,
                            "base_field": f"base_value_{worker_id}_{i}"
                        }
                        
                        # Add worker-specific fields with different types
                        if worker_id % 4 == 0:
                            doc["dynamic_field"] = f"string_value_{i}"
                        elif worker_id % 4 == 1:
                            doc["dynamic_field"] = i
                        elif worker_id % 4 == 2:
                            doc["dynamic_field"] = float(i) + 0.5
                        else:
                            doc["dynamic_field"] = {"nested": f"object_{i}"}
                        
                        # Add array field that grows over time
                        doc["growing_array"] = list(range(i + 1))
                        
                        # Add timestamp variations
                        doc["timestamp"] = datetime.now() if i % 2 == 0 else time.time()
                        
                        collection.insert_one(doc)
                        worker_results["modifications"] += 1
                        
                        # Also perform updates with schema changes
                        if i > 0:
                            collection.update_one(
                                {"worker_id": worker_id, "doc_id": i - 1},
                                {"$set": {f"added_by_update_{worker_id}": True}}
                            )
                        
                        time.sleep(0.002)
                        
                    except Exception as e:
                        worker_results["errors"].append(str(e))
                
                client.close()
                schema_results.put(worker_results)
                
            except Exception as e:
                worker_results["errors"].append(f"Worker failed: {e}")
                schema_results.put(worker_results)
        
        # Run concurrent schema modifications
        num_workers = 12
        modifications_per_worker = 20
        
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            futures = [
                executor.submit(schema_modifier_worker, worker_id, modifications_per_worker)
                for worker_id in range(num_workers)
            ]
            
            for future in as_completed(futures):
                future.result()
        
        # Analyze schema consistency
        all_results = []
        while not schema_results.empty():
            all_results.append(schema_results.get())
        
        total_modifications = sum(r["modifications"] for r in all_results)
        total_errors = sum(len(r["errors"]) for r in all_results)
        
        try:
            client = self.connect()
            db = client[self.test_db]
            collection = db.schema_evolution_test
            
            # Analyze field type consistency
            sample_docs = list(collection.find().limit(100))
            field_types = collections.defaultdict(set)
            
            for doc in sample_docs:
                for field, value in doc.items():
                    field_types[field].add(type(value).__name__)
            
            print(f"   📊 Schema Evolution Analysis:")
            print(f"   Total modifications: {total_modifications}")
            print(f"   Total errors: {total_errors}")
            print(f"   Documents created: {collection.count_documents({})}")
            
            print(f"   Field type variations:")
            for field, types in field_types.items():
                if len(types) > 1:
                    print(f"     {field}: {types}")
            
            client.close()
            
            # Store results
            self.results["detailed_analysis"]["schema_evolution"] = {
                "modifications": total_modifications,
                "errors": total_errors,
                "field_type_variations": {k: list(v) for k, v in field_types.items()}
            }
            
            print(f"   ✅ Schema evolution test completed")
            return True
            
        except Exception as e:
            print(f"   ❌ Error analyzing schema: {e}")
            return False
    
    def test_connection_pool_stress(self):
        """Test connection pool behavior under stress"""
        print("🔬 Test 4: Connection Pool Stress Analysis")
        
        connection_results = queue.Queue()
        
        def connection_stress_worker(worker_id, operations):
            """Worker that rapidly creates/destroys connections"""
            worker_stats = {
                "worker_id": worker_id,
                "successful_operations": 0,
                "connection_errors": 0,
                "operation_errors": 0,
                "timing_data": []
            }
            
            for i in range(operations):
                start_time = time.time()
                
                try:
                    # Create new connection for each operation
                    client = self.connect()
                    db = client[self.test_db]
                    collection = db.connection_stress_test
                    
                    # Perform a quick operation
                    doc = {"worker_id": worker_id, "operation": i, "timestamp": time.time()}
                    collection.insert_one(doc)
                    
                    # Perform a read
                    found = collection.find_one({"worker_id": worker_id})
                    
                    client.close()
                    
                    end_time = time.time()
                    worker_stats["successful_operations"] += 1
                    worker_stats["timing_data"].append(end_time - start_time)
                    
                except pymongo.errors.ServerSelectionTimeoutError:
                    worker_stats["connection_errors"] += 1
                except Exception as e:
                    worker_stats["operation_errors"] += 1
                
                # Random delay
                time.sleep(random.uniform(0.001, 0.005))
            
            connection_results.put(worker_stats)
        
        # Run connection stress test
        num_workers = 25
        operations_per_worker = 15
        
        start_time = time.time()
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            futures = [
                executor.submit(connection_stress_worker, worker_id, operations_per_worker)
                for worker_id in range(num_workers)
            ]
            
            for future in as_completed(futures):
                future.result()
        
        end_time = time.time()
        
        # Analyze connection behavior
        all_stats = []
        while not connection_results.empty():
            all_stats.append(connection_results.get())
        
        total_operations = sum(s["successful_operations"] for s in all_stats)
        total_connection_errors = sum(s["connection_errors"] for s in all_stats)
        total_operation_errors = sum(s["operation_errors"] for s in all_stats)
        
        all_timings = []
        for s in all_stats:
            all_timings.extend(s["timing_data"])
        
        avg_timing = sum(all_timings) / len(all_timings) if all_timings else 0
        max_timing = max(all_timings) if all_timings else 0
        
        print(f"   📊 Connection Pool Analysis:")
        print(f"   Test duration: {end_time - start_time:.2f}s")
        print(f"   Successful operations: {total_operations}")
        print(f"   Connection errors: {total_connection_errors}")
        print(f"   Operation errors: {total_operation_errors}")
        print(f"   Average operation time: {avg_timing:.4f}s")
        print(f"   Max operation time: {max_timing:.4f}s")
        
        # Store results
        self.results["detailed_analysis"]["connection_stress"] = {
            "successful_operations": total_operations,
            "connection_errors": total_connection_errors,
            "operation_errors": total_operation_errors,
            "avg_timing": avg_timing,
            "max_timing": max_timing
        }
        
        if total_connection_errors > total_operations * 0.1:  # More than 10% errors
            print(f"   ⚠️  High connection error rate detected")
            return False
        else:
            print(f"   ✅ Connection pool stress test passed")
            return True
    
    def run_advanced_analysis(self):
        """Run all advanced race condition tests"""
        print("🔬 Advanced Race Condition Analysis Suite")
        print("=" * 80)
        
        start_time = time.time()
        
        # Clean up before starting
        self.cleanup_database()
        
        test_results = []
        
        try:
            # Run all advanced tests
            test_results.append(("Insert Race Analysis", self.test_detailed_insert_race_analysis()))
            test_results.append(("Update Atomicity", self.test_update_operation_atomicity()))
            test_results.append(("Schema Evolution", self.test_concurrent_schema_evolution()))
            test_results.append(("Connection Stress", self.test_connection_pool_stress()))
            
        except Exception as e:
            print(f"❌ Test suite failed with error: {e}")
            traceback.print_exc()
        
        finally:
            # Clean up after tests
            self.cleanup_database()
        
        end_time = time.time()
        duration = end_time - start_time
        
        # Print detailed results
        self.print_advanced_results(test_results, duration)
        
        return all(result for _, result in test_results)
    
    def print_advanced_results(self, test_results, duration):
        """Print detailed analysis results"""
        print("\n" + "=" * 80)
        print("🔬 ADVANCED RACE CONDITION ANALYSIS RESULTS")
        print("=" * 80)
        
        passed = sum(1 for _, result in test_results if result)
        failed = len(test_results) - passed
        
        print(f"📊 Test Summary:")
        print(f"   ✅ Passed: {passed}")
        print(f"   ❌ Failed: {failed}")
        print(f"   ⏱️ Duration: {duration:.2f}s")
        
        print(f"\n📋 Individual Test Results:")
        for test_name, result in test_results:
            status = "✅ PASS" if result else "❌ FAIL"
            print(f"   {status} {test_name}")
        
        print(f"\n📊 Detailed Analysis:")
        for test_key, analysis in self.results["detailed_analysis"].items():
            print(f"   🔍 {test_key.replace('_', ' ').title()}:")
            for key, value in analysis.items():
                print(f"     • {key}: {value}")
        
        if self.results["race_conditions"]:
            print(f"\n⚠️  Race Conditions Identified:")
            for rc in self.results["race_conditions"]:
                print(f"   • {rc}")
        
        if failed == 0:
            print("\n🎉 ALL ADVANCED TESTS PASSED!")
            print("✅ Server demonstrates good concurrency behavior")
        else:
            print(f"\n⚠️  {failed} ADVANCED TESTS FAILED")
            print("🔧 Specific race conditions identified for targeted fixes")

def main():
    """Main test runner"""
    analyzer = AdvancedRaceConditionAnalyzer()
    
    try:
        success = analyzer.run_advanced_analysis()
        return 0 if success else 1
        
    except Exception as e:
        print(f"❌ Advanced test suite crashed: {e}")
        traceback.print_exc()
        return 1

if __name__ == "__main__":
    sys.exit(main())
