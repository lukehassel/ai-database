#!/usr/bin/env python3
"""
Simple debug script for listDatabases command
Tests the command step by step to identify issues
"""

import socket
import struct
import json
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError

def test_raw_socket():
    """Test raw socket connection and basic communication"""
    print("🔌 Testing raw socket connection...")
    
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        sock.connect(('127.0.0.1', 27017))
        print("✅ Socket connection successful")
        
        # Send a simple ping to test basic communication
        print("📤 Sending ping command...")
        
        # MongoDB OP_MSG format for ping
        payload = bson_encode_ping()
        header = struct.pack('<IIII', len(payload) + 16, 1, 0, 2013)  # OP_MSG
        message = header + payload
        
        sock.send(message)
        print("✅ Ping sent, waiting for response...")
        
        # Try to receive response
        try:
            response = sock.recv(1024)
            print(f"✅ Received response: {len(response)} bytes")
            print(f"   Response hex: {response[:50].hex()}")
        except socket.timeout:
            print("❌ Timeout waiting for response")
        except Exception as e:
            print(f"❌ Error receiving response: {e}")
        
        sock.close()
        return True
        
    except Exception as e:
        print(f"❌ Socket connection failed: {e}")
        return False

def test_pymongo_basic():
    """Test basic PyMongo connection"""
    print("\n🐍 Testing PyMongo basic connection...")
    
    try:
        client = MongoClient('mongodb://127.0.0.1:27017/', serverSelectionTimeoutMS=5000)
        client.admin.command('ping')
        print("✅ PyMongo connection and ping successful")
        return True
    except Exception as e:
        print(f"❌ PyMongo connection failed: {e}")
        return False

def test_list_databases_step_by_step():
    """Test listDatabases command step by step"""
    print("\n🗄️ Testing listDatabases command step by step...")
    
    try:
        client = MongoClient('mongodb://127.0.0.1:27017/', serverSelectionTimeoutMS=5000)
        
        print("   Step 1: Connection established")
        
        # Test isMaster first
        print("   Step 2: Testing isMaster command...")
        ismaster_result = client.admin.command('isMaster')
        print(f"   ✅ isMaster successful: {ismaster_result.get('ismaster', 'N/A')}")
        
        # Test hello command
        print("   Step 3: Testing hello command...")
        hello_result = client.admin.command('hello')
        print(f"   ✅ hello successful: {hello_result.get('ismaster', 'N/A')}")
        
        # Test getParameter
        print("   Step 4: Testing getParameter command...")
        try:
            param_result = client.admin.command('getParameter', 1, featureCompatibilityVersion=1)
            print(f"   ✅ getParameter successful: {param_result}")
        except Exception as e:
            print(f"   ⚠️ getParameter failed: {e}")
        
        # Now test listDatabases
        print("   Step 5: Testing listDatabases command...")
        print("   📤 Sending listDatabases...")
        
        try:
            # Use a timeout to prevent hanging
            import signal
            
            def timeout_handler(signum, frame):
                raise TimeoutError("listDatabases command timed out")
            
            # Set a 10 second timeout
            signal.signal(signal.SIGALRM, timeout_handler)
            signal.alarm(10)
            
            try:
                db_result = client.admin.command('listDatabases')
                signal.alarm(0)  # Cancel alarm
                print(f"   ✅ listDatabases successful!")
                print(f"   📊 Result: {db_result}")
                return True
            except TimeoutError:
                signal.alarm(0)  # Cancel alarm
                print("   ❌ listDatabases command timed out after 10 seconds")
                return False
                
        except Exception as e:
            print(f"   ❌ listDatabases failed: {e}")
            return False
            
    except Exception as e:
        print(f"   ❌ Test failed: {e}")
        return False

def test_simple_commands():
    """Test other simple commands to see what works"""
    print("\n🧪 Testing other simple commands...")
    
    try:
        client = MongoClient('mongodb://127.0.0.1:27017/', serverSelectionTimeoutMS=5000)
        
        commands_to_test = [
            ('ping', {}),
            ('isMaster', {}),
            ('hello', {}),
            ('getParameter', {'featureCompatibilityVersion': 1}),
            ('atlasVersion', {}),
        ]
        
        for cmd_name, cmd_args in commands_to_test:
            try:
                if cmd_args:
                    result = client.admin.command(cmd_name, **cmd_args)
                else:
                    result = client.admin.command(cmd_name)
                print(f"   ✅ {cmd_name}: {result.get('ok', 'N/A')}")
            except Exception as e:
                print(f"   ❌ {cmd_name}: {e}")
                
    except Exception as e:
        print(f"   ❌ Command testing failed: {e}")

def bson_encode_ping():
    """Create a simple BSON document for ping command"""
    # Simple ping command: {"ping": 1}
    # BSON format: \x16\x00\x00\x00\x10\x70\x69\x6e\x67\x00\x01\x00\x00\x00\x00
    return b'\x16\x00\x00\x00\x10\x70\x69\x6e\x67\x00\x01\x00\x00\x00\x00'

def main():
    """Run all tests"""
    print("🧪 Debug Test Suite for listDatabases Command")
    print("=" * 50)
    
    # Test 1: Raw socket
    socket_ok = test_raw_socket()
    
    # Test 2: PyMongo basic
    pymongo_ok = test_pymongo_basic()
    
    # Test 3: Simple commands
    test_simple_commands()
    
    # Test 4: listDatabases step by step
    if socket_ok and pymongo_ok:
        listdb_ok = test_list_databases_step_by_step()
        
        print("\n" + "=" * 50)
        print("📊 Test Results Summary:")
        print(f"   Raw Socket: {'✅' if socket_ok else '❌'}")
        print(f"   PyMongo Basic: {'✅' if pymongo_ok else '❌'}")
        print(f"   listDatabases: {'✅' if listdb_ok else '❌'}")
        
        if not listdb_ok:
            print("\n🔍 Next debugging steps:")
            print("   1. Check server logs for listDatabases command")
            print("   2. Verify BSON response format")
            print("   3. Check response size and structure")
    else:
        print("\n❌ Basic connectivity failed, cannot test listDatabases")

if __name__ == "__main__":
    main()

