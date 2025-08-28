#!/usr/bin/env python3
"""
Simple test for listDatabases command only
"""

from pymongo import MongoClient
import time

def test_list_databases_simple():
    """Test just the listDatabases command"""
    print("🗄️ Testing listDatabases command...")
    
    try:
        client = MongoClient('mongodb://127.0.0.1:27017/', serverSelectionTimeoutMS=5000)
        
        print("✅ Connected to server")
        print("📤 Sending listDatabases command...")
        
        # Set a timeout for the command
        start_time = time.time()
        
        try:
            # This should either succeed or fail quickly
            result = client.admin.command('listDatabases', maxTimeMS=5000)
            elapsed = time.time() - start_time
            print(f"✅ listDatabases succeeded in {elapsed:.2f}s")
            print(f"📊 Result: {result}")
            return True
        except Exception as e:
            elapsed = time.time() - start_time
            print(f"❌ listDatabases failed after {elapsed:.2f}s: {e}")
            return False
            
    except Exception as e:
        print(f"❌ Connection failed: {e}")
        return False

if __name__ == "__main__":
    test_list_databases_simple()

