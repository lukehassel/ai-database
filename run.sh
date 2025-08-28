#!/bin/bash

# MongoDB Database Management Script
# This script intelligently manages the MongoDB server:
# - If running: stops and restarts it
# - If not running: starts it fresh

set -e  # Exit on any error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
PORT=27017
SERVER_NAME="mongodb_server"
LOG_FILE="logs/server.log"
PID_FILE="mongodb.pid"
USE_MAKEFILE=true

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Function to build/recompile the server
build_server() {
    if [ "$USE_MAKEFILE" = true ] && [ -f "Makefile" ]; then
        print_status "Building server using Makefile..."
        if make release; then
            print_success "Server compiled successfully"
            return 0
        else
            print_error "Failed to compile server using Makefile"
            return 1
        fi
    else
        print_warning "Makefile not found or USE_MAKEFILE=false, using manual compilation..."
        # Fallback to manual compilation
        print_status "Compiling server manually..."
        
        # Create build directory
        mkdir -p build
        
        # Compile with explicit paths and flags
        if gcc -Wall -Wextra -std=c99 -O0 -g \
            -Isrc/core -I/opt/homebrew/opt/mongo-c-driver/include/bson-2.1.0 \
            -c src/core/database.c -o build/database.o \
            2>/dev/null; then
            print_status "✅ Compiled database.c"
        else
            print_error "Failed to compile database.c"
            return 1
        fi
        
        if gcc -Wall -Wextra -std=c99 -O0 -g \
            -Isrc/core -I/opt/homebrew/opt/mongo-c-driver/include/bson-2.1.0 \
            -c src/mongodb_server/mongodb_server.c -o build/mongodb_server.o \
            2>/dev/null; then
            print_status "✅ Compiled mongodb_server.c"
        else
            print_error "Failed to compile mongodb_server.c"
            return 1
        fi
        
        if [ -f "bin/simple_server.c" ]; then
            if gcc -Wall -Wextra -std=c99 -O0 -g \
                -Isrc/core -I/opt/homebrew/opt/mongo-c-driver/include/bson-2.1.0 \
                -c bin/simple_server.c -o build/simple_server.o \
                2>/dev/null; then
                print_status "✅ Compiled simple_server.c"
            else
                print_error "Failed to compile simple_server.c"
                return 1
            fi
            
            # Link the final binary
            if gcc -o bin/mongodb_server_example \
                build/simple_server.o build/mongodb_server.o build/database.o \
                -L/opt/homebrew/opt/mongo-c-driver/lib -lbson2 -lpthread \
                2>/dev/null; then
                print_success "✅ Server compiled successfully (manual)"
                return 0
            else
                print_error "Failed to link server binary"
                return 1
            fi
        else
            print_error "bin/simple_server.c not found. Run 'make' first to create it."
            return 1
        fi
    fi
}

# Function to check if server is running
is_server_running() {
    if lsof -i :$PORT >/dev/null 2>&1; then
        return 0  # Server is running
    else
        return 1  # Server is not running
    fi
}

# Function to get server PID
get_server_pid() {
    lsof -ti :$PORT 2>/dev/null | head -1
}

# Function to stop server gracefully
stop_server() {
    local pid=$1
    print_status "Stopping MongoDB server (PID: $pid)..."
    
    # Try graceful shutdown first
    if kill -TERM "$pid" 2>/dev/null; then
        print_status "Sent SIGTERM to server, waiting for graceful shutdown..."
        
        # Wait up to 10 seconds for graceful shutdown
        local count=0
        while kill -0 "$pid" 2>/dev/null && [ $count -lt 10 ]; do
            sleep 1
            ((count++))
        done
        
        # If still running, force kill
        if kill -0 "$pid" 2>/dev/null; then
            print_warning "Server didn't shutdown gracefully, force killing..."
            kill -KILL "$pid" 2>/dev/null
            sleep 2
        fi
    fi
    
    # Verify server is stopped
    if ! kill -0 "$pid" 2>/dev/null; then
        print_success "Server stopped successfully"
        return 0
    else
        print_error "Failed to stop server"
        return 1
    fi
}

# Function to start server
start_server() {
    print_status "Starting MongoDB server..."
    
    # Clean up any existing log files
    if [ -f "$LOG_FILE" ]; then
        mv "$LOG_FILE" "${LOG_FILE}.$(date +%Y%m%d_%H%M%S).bak" 2>/dev/null || true
    fi
    
    # Create logs directory if it doesn't exist
    mkdir -p "$(dirname "$LOG_FILE")"
    
    # Determine which binary to use
    local server_binary
    if [ -f "release/bin/mongodb_server" ]; then
        server_binary="release/bin/mongodb_server"
    elif [ -f "bin/mongodb_server_example" ]; then
        server_binary="bin/mongodb_server_example"
    else
        print_error "No server binary found. Please build first with 'make release' or './manage_db.sh build'"
        return 1
    fi
    
    # Start server in background with logging
    print_status "Using binary: $server_binary"
    "$server_binary" > "$LOG_FILE" 2>&1 &
    local server_pid=$!
    echo "$server_pid" > "$PID_FILE"
    
    print_status "Server starting (PID: $server_pid)..."
    print_status "Logs will be written to: $LOG_FILE"
    
    # Wait for server to be ready
    local count=0
    while [ $count -lt 15 ]; do
        if is_server_running; then
            print_success "MongoDB server started successfully on port $PORT"
            print_status "Server PID: $server_pid"
            print_status "Log file: $LOG_FILE"
            return 0
        fi
        sleep 1
        ((count++))
    done
    
    print_error "Server failed to start within 15 seconds"
    print_status "Check logs: $LOG_FILE"
    return 1
}

# Function to restart server
restart_server() {
    local pid=$1
    print_status "Restarting MongoDB server..."
    
    # Build the server first
    if ! build_server; then
        print_error "Failed to build server, aborting restart"
        return 1
    fi
    
    if stop_server "$pid"; then
        sleep 2  # Give system time to clean up
        if start_server; then
            print_success "Server restarted successfully"
            return 0
        else
            print_error "Failed to restart server"
            return 1
        fi
    else
        print_error "Failed to stop server for restart"
        return 1
    fi
}

# Function to show server status
show_status() {
    if is_server_running; then
        local pid=$(get_server_pid)
        print_success "MongoDB server is RUNNING"
        print_status "PID: $pid"
        print_status "Port: $PORT"
        print_status "Log file: $LOG_FILE"
        
        # Show recent log entries
        if [ -f "$LOG_FILE" ]; then
            echo
            print_status "Recent log entries:"
            tail -5 "$LOG_FILE" 2>/dev/null || print_warning "Could not read log file"
        fi
    else
        print_warning "MongoDB server is NOT RUNNING"
    fi
}

# Function to show help
show_help() {
    echo "MongoDB Database Management Script"
    echo "Usage: $0 [COMMAND]"
    echo
    echo "Commands:"
    echo "  build     - Build/recompile the MongoDB server"
    echo "  start     - Start the MongoDB server"
    echo "  stop      - Stop the MongoDB server"
    echo "  restart   - Restart the MongoDB server (includes build)"
    echo "  status    - Show server status"
    echo "  logs      - Show recent server logs"
    echo "  help      - Show this help message"
    echo
    echo "If no command is specified, the script will:"
    echo "  - Start the server if it's not running"
    echo "  - Restart the server if it's already running"
    echo
    echo "Examples:"
    echo "  $0          # Smart start/restart"
    echo "  $0 start    # Force start"
    echo "  $0 stop     # Force stop"
    echo "  $0 restart  # Force restart"
    echo "  $0 status   # Show status"
}

# Function to show logs
show_logs() {
    if [ -f "$LOG_FILE" ]; then
        print_status "Recent server logs:"
        echo "----------------------------------------"
        tail -20 "$LOG_FILE" 2>/dev/null || print_warning "Could not read log file"
    else
        print_warning "No log file found: $LOG_FILE"
    fi
}

# Main script logic
main() {
    local command=${1:-"smart"}
    
    case "$command" in
        "build")
            build_server
            exit $?
            ;;
        "start")
            if is_server_running; then
                print_warning "Server is already running"
                show_status
                exit 0
            else
                start_server
                exit $?
            fi
            ;;
        "stop")
            if is_server_running; then
                local pid=$(get_server_pid)
                stop_server "$pid"
                exit $?
            else
                print_warning "Server is not running"
                exit 0
            fi
            ;;
        "restart")
            if is_server_running; then
                local pid=$(get_server_pid)
                restart_server "$pid"
                exit $?
            else
                print_warning "Server is not running, starting fresh..."
                start_server
                exit $?
            fi
            ;;
        "status")
            show_status
            exit 0
            ;;
        "logs")
            show_logs
            exit 0
            ;;
        "help"|"-h"|"--help")
            show_help
            exit 0
            ;;
        "smart")
            # Smart mode: start if not running, restart if running
            if is_server_running; then
                local pid=$(get_server_pid)
                print_status "Server is running, restarting..."
                restart_server "$pid"
                exit $?
            else
                print_status "Server is not running, starting..."
                start_server
                exit $?
            fi
            ;;
        *)
            print_error "Unknown command: $command"
            echo
            show_help
            exit 1
            ;;
    esac
}

# Check if we're in the right directory
if [ ! -f "Makefile" ] || [ ! -d "src" ]; then
    print_error "This script must be run from the project root directory"
    print_error "Please run it from the directory containing the Makefile"
    exit 1
fi

# Check if make is available
if ! command -v make >/dev/null 2>&1; then
    print_error "Make is not available. Please install make and try again."
    exit 1
fi

# Check if lsof is available
if ! command -v lsof >/dev/null 2>&1; then
    print_error "lsof is not available. Please install lsof and try again."
    exit 1
fi

# Run main function with all arguments
main "$@"
