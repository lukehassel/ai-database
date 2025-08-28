#!/usr/bin/env python3

import time
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError, PyMongoError

def test_distinct_command():
    print("\n🧪 Testing distinct command functionality...")
    client = None
    try:
        client = MongoClient('mongodb://localhost:27017/', 
                           serverSelectionTimeoutMS=10000, 
                           directConnection=True,
                           socketTimeoutMS=10000)
        
        db = client.test_commands
        collection = db.test_distinct_collection
        
        # 1. Clear collection to ensure clean state
        print("   -> Clearing collection...")
        clear_result = collection.delete_many({})
        print(f"   -> Collection cleared, removed {clear_result.deleted_count} documents")
        
        # 2. Insert test documents with various field values
        print("   -> Inserting test documents...")
        test_docs = [
            {"category": "A", "type": "electronics", "price": 100, "brand": "Apple"},
            {"category": "A", "type": "electronics", "price": 200, "brand": "Samsung"},
            {"category": "B", "type": "clothing", "price": 50, "brand": "Nike"},
            {"category": "A", "type": "books", "price": 25, "brand": "Penguin"},
            {"category": "C", "type": "electronics", "price": 300, "brand": "Apple"},
            {"category": "B", "type": "clothing", "price": 75, "brand": "Adidas"},
            {"category": "A", "type": "electronics", "price": 150, "brand": "Apple"}
        ]
        
        insert_result = collection.insert_many(test_docs)
        print(f"   -> Inserted {len(insert_result.inserted_ids)} documents")
        
        # 3. Test distinct on different fields
        print("   -> Testing distinct operations...")
        
        # Test 1: Distinct categories
        print("   -> Testing distinct('category')...")
        distinct_categories = collection.distinct("category")
        print(f"   -> Distinct categories: {sorted(distinct_categories)}")
        expected_categories = ["A", "B", "C"]
        
        # Test 2: Distinct types
        print("   -> Testing distinct('type')...")
        distinct_types = collection.distinct("type")
        print(f"   -> Distinct types: {sorted(distinct_types)}")
        expected_types = ["books", "clothing", "electronics"]
        
        # Test 3: Distinct brands
        print("   -> Testing distinct('brand')...")
        distinct_brands = collection.distinct("brand")
        print(f"   -> Distinct brands: {sorted(distinct_brands)}")
        expected_brands = ["Adidas", "Apple", "Nike", "Penguin", "Samsung"]
        
        # Test 4: Distinct with filter
        print("   -> Testing distinct('brand', {'category': 'A'})...")
        distinct_brands_a = collection.distinct("brand", {"category": "A"})
        print(f"   -> Distinct brands in category A: {sorted(distinct_brands_a)}")
        expected_brands_a = ["Apple", "Penguin", "Samsung"]
        
        # Test 5: Distinct with complex filter
        print("   -> Testing distinct('category', {'type': 'electronics'})...")
        distinct_categories_electronics = collection.distinct("category", {"type": "electronics"})
        print(f"   -> Distinct categories for electronics: {sorted(distinct_categories_electronics)}")
        expected_categories_electronics = ["A", "C"]
        
        # Test 6: Distinct on numeric field
        print("   -> Testing distinct('price')...")
        distinct_prices = collection.distinct("price")
        print(f"   -> Distinct prices: {sorted(distinct_prices)}")
        expected_prices = [25, 50, 75, 100, 150, 200, 300]
        
        # 7. Validate results
        print("\n   📊 Results Analysis:")
        success = True
        
        # Validate categories
        if sorted(distinct_categories) == sorted(expected_categories):
            print(f"   ✅ PASS: distinct('category') correct - {sorted(distinct_categories)}")
        else:
            print(f"   ❌ FAIL: distinct('category') incorrect. Expected {expected_categories}, got {distinct_categories}")
            success = False
            
        # Validate types
        if sorted(distinct_types) == sorted(expected_types):
            print(f"   ✅ PASS: distinct('type') correct - {sorted(distinct_types)}")
        else:
            print(f"   ❌ FAIL: distinct('type') incorrect. Expected {expected_types}, got {distinct_types}")
            success = False
            
        # Validate brands
        if sorted(distinct_brands) == sorted(expected_brands):
            print(f"   ✅ PASS: distinct('brand') correct - {sorted(distinct_brands)}")
        else:
            print(f"   ❌ FAIL: distinct('brand') incorrect. Expected {expected_brands}, got {distinct_brands}")
            success = False
            
        # Validate filtered brands
        if sorted(distinct_brands_a) == sorted(expected_brands_a):
            print(f"   ✅ PASS: distinct with filter correct - {sorted(distinct_brands_a)}")
        else:
            print(f"   ❌ FAIL: distinct with filter incorrect. Expected {expected_brands_a}, got {distinct_brands_a}")
            success = False
            
        # Validate filtered categories
        if sorted(distinct_categories_electronics) == sorted(expected_categories_electronics):
            print(f"   ✅ PASS: distinct with complex filter correct - {sorted(distinct_categories_electronics)}")
        else:
            print(f"   ❌ FAIL: distinct with complex filter incorrect. Expected {expected_categories_electronics}, got {distinct_categories_electronics}")
            success = False
            
        # Validate prices
        if sorted(distinct_prices) == sorted(expected_prices):
            print(f"   ✅ PASS: distinct('price') correct - {sorted(distinct_prices)}")
        else:
            print(f"   ❌ FAIL: distinct('price') incorrect. Expected {expected_prices}, got {distinct_prices}")
            success = False
        
        # Test edge cases
        print("\n   🔍 Testing edge cases...")
        
        # Test 7: Distinct on non-existent field
        print("   -> Testing distinct('nonexistent')...")
        try:
            distinct_nonexistent = collection.distinct("nonexistent")
            print(f"   -> Distinct nonexistent field: {distinct_nonexistent}")
            if distinct_nonexistent == []:
                print(f"   ✅ PASS: distinct on non-existent field returns empty list")
            else:
                print(f"   ❌ FAIL: distinct on non-existent field should return empty list, got {distinct_nonexistent}")
                success = False
        except Exception as e:
            print(f"   ⚠️ WARN: distinct on non-existent field raised exception: {e}")
        
        # Test 8: Distinct with filter that matches no documents
        print("   -> Testing distinct('category', {'nonexistent': 'value'})...")
        try:
            distinct_no_match = collection.distinct("category", {"nonexistent": "value"})
            print(f"   -> Distinct with no-match filter: {distinct_no_match}")
            if distinct_no_match == []:
                print(f"   ✅ PASS: distinct with no-match filter returns empty list")
            else:
                print(f"   ❌ FAIL: distinct with no-match filter should return empty list, got {distinct_no_match}")
                success = False
        except Exception as e:
            print(f"   ⚠️ WARN: distinct with no-match filter raised exception: {e}")
        
        if success:
            print("\n   🎉 All distinct tests PASSED!")
        else:
            print("\n   ⚠️ Some distinct tests FAILED!")
            
        return success
        
    except ConnectionFailure as e:
        print(f"   ❌ Connection to MongoDB failed: {e}")
        return False
    except ServerSelectionTimeoutError as e:
        print(f"   ❌ Server selection timed out: {e}")
        return False
    except PyMongoError as e:
        print(f"   ❌ PyMongo error: {e}")
        return False
    except Exception as e:
        print(f"   ❌ An unexpected error occurred: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        if client:
            client.close()

if __name__ == "__main__":
    print("🧪 Distinct Command Test")
    print("=" * 50)
    
    success = test_distinct_command()
    
    print("\n" + "=" * 50)
    if success:
        print("🎉 Distinct Command Test PASSED!")
    else:
        print("❌ Distinct Command Test FAILED!")
    
    exit(0 if success else 1)
