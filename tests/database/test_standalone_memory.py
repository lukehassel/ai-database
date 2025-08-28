#!/usr/bin/env python3
"""
Standalone Memory Leak Test
===========================

This test demonstrates memory leak detection capabilities without requiring
a database connection. It tests various memory allocation patterns.
"""

import time
import gc
import psutil
import os
from datetime import datetime

class StandaloneMemoryDetector:
    """Utility class for detecting memory leaks in standalone operations"""
    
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

def test_list_memory_leaks():
    """Test for memory leaks in list operations"""
    print("\n📝 Testing List Memory Leaks...")
    
    detector = StandaloneMemoryDetector()
    detector.start_monitoring()
    
    try:
        # Test 1: List creation and destruction cycles
        print("   🔄 Testing list creation/destruction cycles...")
        
        for cycle in range(100):
            # Create large list
            large_list = [f"item_{i}" * 100 for i in range(1000)]
            
            # Process the list
            processed = [item.upper() for item in large_list]
            
            # Delete the lists
            del large_list
            del processed
            
            if cycle % 20 == 0:
                detector.sample_memory(f"After {cycle + 1} list cycles")
        
        # Test 2: List comprehension stress
        print("   🔧 Testing list comprehension stress...")
        
        for i in range(50):
            # Create nested list comprehensions
            nested = [[[f"nested_{x}_{y}_{z}" for z in range(10)] for y in range(10)] for x in range(10)]
            
            # Flatten the nested structure
            flattened = [item for sublist1 in nested for sublist2 in sublist1 for item in sublist2]
            
            # Delete
            del nested
            del flattened
            
            if i % 10 == 0:
                detector.sample_memory(f"After {i + 1} nested list cycles")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=1.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ List memory leak test failed: {e}")
        return False

def test_string_memory_leaks():
    """Test for memory leaks in string operations"""
    print("\n🔤 Testing String Memory Leaks...")
    
    detector = StandaloneMemoryDetector()
    detector.start_monitoring()
    
    try:
        # Test 1: String concatenation cycles
        print("   🔗 Testing string concatenation cycles...")
        
        for cycle in range(200):
            # Build large string
            large_string = ""
            for i in range(100):
                large_string += f"string_part_{i}_" + "x" * 50
            
            # Process the string
            processed = large_string.upper().replace("X", "Y")
            
            # Delete
            del large_string
            del processed
            
            if cycle % 40 == 0:
                detector.sample_memory(f"After {cycle + 1} string cycles")
        
        # Test 2: String formatting stress
        print("   📝 Testing string formatting stress...")
        
        for i in range(100):
            # Create formatted strings
            formatted = f"Formatted string {i} with data: {i * 2.5} and more: {i % 10}"
            
            # Multiple operations
            upper = formatted.upper()
            lower = formatted.lower()
            split = formatted.split()
            
            # Delete
            del formatted, upper, lower, split
            
            if i % 20 == 0:
                detector.sample_memory(f"After {i + 1} formatting cycles")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=1.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ String memory leak test failed: {e}")
        return False

def test_dict_memory_leaks():
    """Test for memory leaks in dictionary operations"""
    print("\n📚 Testing Dictionary Memory Leaks...")
    
    detector = StandaloneMemoryDetector()
    detector.start_monitoring()
    
    try:
        # Test 1: Dictionary creation and manipulation
        print("   🏗️ Testing dictionary creation cycles...")
        
        for cycle in range(150):
            # Create large dictionary
            large_dict = {}
            for i in range(100):
                large_dict[f"key_{i}"] = {
                    "value": f"value_{i}",
                    "nested": {
                        "level1": f"nested_{i}",
                        "level2": [f"item_{j}" for j in range(10)]
                    },
                    "array": list(range(20))
                }
            
            # Process the dictionary
            keys = list(large_dict.keys())
            values = list(large_dict.values())
            
            # Delete
            del large_dict, keys, values
            
            if cycle % 30 == 0:
                detector.sample_memory(f"After {cycle + 1} dict cycles")
        
        # Test 2: Dictionary comprehension stress
        print("   🔧 Testing dictionary comprehension stress...")
        
        for i in range(80):
            # Create complex dictionary comprehensions
            complex_dict = {
                f"key_{x}": {
                    f"subkey_{y}": f"value_{x}_{y}" for y in range(10)
                } for x in range(10)
            }
            
            # Transform the dictionary
            transformed = {k: str(v) for k, v in complex_dict.items()}
            
            # Delete
            del complex_dict, transformed
            
            if i % 20 == 0:
                detector.sample_memory(f"After {i + 1} comprehension cycles")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=1.5)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ Dictionary memory leak test failed: {e}")
        return False

def test_generator_memory_leaks():
    """Test for memory leaks in generator operations"""
    print("\n⚡ Testing Generator Memory Leaks...")
    
    detector = StandaloneMemoryDetector()
    detector.start_monitoring()
    
    try:
        # Test 1: Generator creation and consumption
        print("   🔄 Testing generator cycles...")
        
        for cycle in range(300):
            # Create generator
            def number_generator():
                for i in range(1000):
                    yield f"number_{i}"
            
            # Consume generator
            numbers = list(number_generator())
            
            # Process the numbers
            processed = [num.upper() for num in numbers]
            
            # Delete
            del numbers, processed
            
            if cycle % 60 == 0:
                detector.sample_memory(f"After {cycle + 1} generator cycles")
        
        # Test 2: Generator expression stress
        print("   🔧 Testing generator expression stress...")
        
        for i in range(100):
            # Create generator expressions
            gen1 = (f"gen1_{x}" for x in range(100))
            gen2 = (f"gen2_{y}" for y in range(100))
            
            # Chain generators
            chained = (f"{x}_{y}" for x, y in zip(gen1, gen2))
            
            # Consume
            result = list(chained)
            
            # Delete
            del gen1, gen2, chained, result
            
            if i % 25 == 0:
                detector.sample_memory(f"After {i + 1} generator expression cycles")
        
        # Check for leaks
        has_leak, increase = detector.check_for_leaks(threshold_mb=1.0)
        
        if has_leak:
            print(f"   ❌ Potential memory leak detected: {increase:.2f} MB increase")
            return False
        else:
            print(f"   ✅ No significant memory leak detected: {increase:.2f} MB change")
            return True
            
    except Exception as e:
        print(f"   ❌ Generator memory leak test failed: {e}")
        return False

def run_all_standalone_tests():
    """Run all standalone memory leak tests"""
    print("🧪 Starting Standalone Memory Leak Detection Test Suite")
    print("=" * 60)
    
    tests = [
        ("List Memory Leaks", test_list_memory_leaks),
        ("String Memory Leaks", test_string_memory_leaks),
        ("Dictionary Memory Leaks", test_dict_memory_leaks),
        ("Generator Memory Leaks", test_generator_memory_leaks)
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
    print("📊 STANDALONE MEMORY LEAK TEST SUMMARY")
    print("=" * 60)
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{test_name}: {status}")
    
    print(f"\nOverall Result: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 All standalone memory leak tests passed! No significant memory leaks detected.")
        return True
    else:
        print("⚠️  Some standalone memory leak tests failed. Review the results above.")
        return False

if __name__ == "__main__":
    try:
        success = run_all_standalone_tests()
        exit(0 if success else 1)
    except KeyboardInterrupt:
        print("\n⏹️  Standalone memory leak tests interrupted by user")
        exit(1)
    except Exception as e:
        print(f"\n💥 Unexpected error in standalone memory leak tests: {e}")
        exit(1)
