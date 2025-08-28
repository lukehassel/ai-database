#!/usr/bin/env python3
"""
Debug script to see exactly what BSON command PyMongo sends for listDatabases
"""

from pymongo import MongoClient
import bson
import json

def debug_command_format():
    """Debug the exact command format being sent"""
    print("🔍 Debugging listDatabases command format...")
    
    try:
        client = MongoClient('mongodb://127.0.0.1:27017/', serverSelectionTimeoutMS=5000)
        
        print("✅ Connected to server")
        
        # Test 1: Check what command is actually sent
        print("\n📤 Testing listDatabases command format...")
        
        # Create the command manually to see the format
        command = {"listDatabases": 1}
        print(f"   Command dict: {command}")
        
        # Convert to BSON to see the exact format
        bson_data = bson.BSON.encode(command)
        print(f"   BSON hex: {bson_data.hex()}")
        print(f"   BSON length: {len(bson_data)}")
        
        # Test 2: Try with different command formats
        print("\n🧪 Testing different command formats...")
        
        formats_to_test = [
            {"listDatabases": 1},
            {"listDatabases": True},
            {"listDatabases": {"$numberInt": "1"}},
            {"listDatabases": 1, "$db": "admin"},
            {"listDatabases": 1, "$db": "admin", "$readPreference": {"mode": "primary"}},
        ]
        
        for i, cmd_format in enumerate(formats_to_test):
            print(f"\n   Format {i+1}: {cmd_format}")
            try:
                # Set a very short timeout to prevent hanging
                result = client.admin.command(cmd_format, maxTimeMS=1000)
                print(f"   ✅ SUCCESS: {result}")
                break
            except Exception as e:
                print(f"   ❌ FAILED: {e}")
                
    except Exception as e:
        print(f"❌ Connection failed: {e}")

if __name__ == "__main__":
    debug_command_format()

