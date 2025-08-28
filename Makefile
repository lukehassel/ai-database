# AI MongoDB Server Makefile
# ===========================

# Project configuration
PROJECT_NAME = ai-mongodb-server
VERSION = 1.0.0
BUILD_DATE = $(shell date +"%Y-%m-%d %H:%M:%S")
GIT_COMMIT = $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")

# Directories
SRC_DIR = src
CORE_DIR = $(SRC_DIR)/core
SERVER_DIR = $(SRC_DIR)/mongodb_server
TESTS_DIR = tests
BUILD_DIR = build
RELEASE_DIR = release
LOGS_DIR = logs

# Release structure
RELEASE_BIN_DIR = $(RELEASE_DIR)/bin
RELEASE_LOGS_DIR = $(RELEASE_DIR)/logs
RELEASE_DATA_DIR = $(RELEASE_DIR)/data
RELEASE_CONFIG_DIR = $(RELEASE_DIR)/config
RELEASE_DOCS_DIR = $(RELEASE_DIR)/docs

# Compiler and flags
CC = gcc
CFLAGS = -Wall -Wextra -std=c99 -O2 -DNDEBUG
DEBUG_CFLAGS = -Wall -Wextra -std=c99 -O0 -g -DDEBUG
INCLUDES = -I$(CORE_DIR) -I/opt/homebrew/opt/mongo-c-driver/include/bson-2.1.0
LIBS = -L/opt/homebrew/opt/mongo-c-driver/lib -lbson2 -lpthread

# Source files
CORE_SOURCES = $(CORE_DIR)/database.c
SERVER_SOURCES = $(SERVER_DIR)/mongodb_server.c

# Object files
CORE_OBJECTS = $(BUILD_DIR)/database.o
SERVER_OBJECTS = $(BUILD_DIR)/mongodb_server.o
MAIN_OBJECT = $(BUILD_DIR)/simple_server.o

# Target binaries
DEBUG_TARGET = $(BUILD_DIR)/mongodb_server_debug
RELEASE_TARGET = $(RELEASE_BIN_DIR)/mongodb_server
TEST_CLIENT = $(BUILD_DIR)/test_client

# Default target
.PHONY: all
all: release

# Create directories
$(BUILD_DIR):
	@echo "📁 Creating build directory..."
	@mkdir -p $(BUILD_DIR)

$(LOGS_DIR):
	@echo "📁 Creating logs directory..."
	@mkdir -p $(LOGS_DIR)

$(RELEASE_DIR):
	@echo "📁 Creating release directory structure..."
	@mkdir -p $(RELEASE_BIN_DIR)
	@mkdir -p $(RELEASE_LOGS_DIR)
	@mkdir -p $(RELEASE_DATA_DIR)
	@mkdir -p $(RELEASE_CONFIG_DIR)
	@mkdir -p $(RELEASE_DOCS_DIR)

# Build object files (Release mode)
$(BUILD_DIR)/database.o: $(CORE_SOURCES) | $(BUILD_DIR)
	@echo "🔨 Compiling database.c (Release)..."
	@$(CC) $(CFLAGS) $(INCLUDES) -c $(CORE_SOURCES) -o $@

$(BUILD_DIR)/mongodb_server.o: $(SERVER_SOURCES) | $(BUILD_DIR)
	@echo "🔨 Compiling mongodb_server.c (Release)..."
	@$(CC) $(CFLAGS) $(INCLUDES) -c $(SERVER_SOURCES) -o $@

$(BUILD_DIR)/simple_server.o: bin/simple_server.c | $(BUILD_DIR)
	@echo "🔨 Compiling simple_server.c (Release)..."
	@$(CC) $(CFLAGS) $(INCLUDES) -c bin/simple_server.c -o $@

# Build object files (Debug mode)
$(BUILD_DIR)/database_debug.o: $(CORE_SOURCES) | $(BUILD_DIR)
	@echo "🔨 Compiling database.c (Debug)..."
	@$(CC) $(DEBUG_CFLAGS) $(INCLUDES) -c $(CORE_SOURCES) -o $@

$(BUILD_DIR)/mongodb_server_debug.o: $(SERVER_SOURCES) | $(BUILD_DIR)
	@echo "🔨 Compiling mongodb_server.c (Debug)..."
	@$(CC) $(DEBUG_CFLAGS) $(INCLUDES) -c $(SERVER_SOURCES) -o $@

$(BUILD_DIR)/simple_server_debug.o: bin/simple_server.c | $(BUILD_DIR)
	@echo "🔨 Compiling simple_server.c (Debug)..."
	@$(CC) $(DEBUG_CFLAGS) $(INCLUDES) -c bin/simple_server.c -o $@

# Create simple_server.c if it doesn't exist
bin/simple_server.c:
	@echo "📝 Creating main server entry point..."
	@mkdir -p bin
	@./scripts/create_main_server.sh

# Link binaries
$(DEBUG_TARGET): $(BUILD_DIR)/database_debug.o $(BUILD_DIR)/mongodb_server_debug.o $(BUILD_DIR)/simple_server_debug.o | $(BUILD_DIR)
	@echo "🔗 Linking debug binary..."
	@$(CC) $(DEBUG_CFLAGS) -o $@ $^ $(LIBS)

$(RELEASE_BIN_DIR):
	@mkdir -p $(RELEASE_BIN_DIR)

$(RELEASE_TARGET): $(CORE_OBJECTS) $(SERVER_OBJECTS) $(MAIN_OBJECT) | $(RELEASE_BIN_DIR)
	@echo "🔗 Linking release binary..."
	@$(CC) $(CFLAGS) -o $@ $(CORE_OBJECTS) $(SERVER_OBJECTS) $(MAIN_OBJECT) $(LIBS)
	@echo "✅ Release binary created: $@"

# Test client
$(TEST_CLIENT): $(TESTS_DIR)/test_client.c | $(BUILD_DIR)
	@echo "🔨 Building test client..."
	@$(CC) $(DEBUG_CFLAGS) $(INCLUDES) -o $@ $< $(LIBS)

# Build targets
.PHONY: debug
debug: bin/simple_server.c $(DEBUG_TARGET) | $(LOGS_DIR)
	@echo "🐛 Debug build complete: $(DEBUG_TARGET)"

.PHONY: release
release: bin/simple_server.c $(RELEASE_TARGET) create-release-structure
	@echo "🎉 Release build complete!"
	@echo "📦 Release directory: $(RELEASE_DIR)"
	@echo "🚀 Binary: $(RELEASE_TARGET)"

.PHONY: create-release-structure
create-release-structure: | $(RELEASE_DIR)
	@echo "📁 Creating release structure..."
	@./scripts/create_release_structure.sh $(RELEASE_DIR) $(PROJECT_NAME) $(VERSION) "$(BUILD_DATE)" $(GIT_COMMIT)

# Test targets
.PHONY: test-client
test-client: $(TEST_CLIENT)
	@echo "🧪 Test client ready: $(TEST_CLIENT)"

.PHONY: test
test: debug test-client | $(LOGS_DIR)
	@echo "🧪 Running tests..."
	@python3 tests/test_basic_commands_improved.py

# Utility targets
.PHONY: clean
clean:
	@echo "🧹 Cleaning build files..."
	@rm -rf $(BUILD_DIR)

.PHONY: clean-all
clean-all: clean
	@echo "🧹 Cleaning all generated files..."
	@rm -rf $(RELEASE_DIR)
	@rm -rf $(LOGS_DIR)
	@rm -f bin/simple_server.c

.PHONY: install
install: release
	@echo "📦 Installing to /usr/local..."
	@sudo cp $(RELEASE_TARGET) /usr/local/bin/
	@sudo mkdir -p /usr/local/etc/ai-mongodb
	@sudo cp $(RELEASE_CONFIG_DIR)/server.conf /usr/local/etc/ai-mongodb/
	@echo "✅ Installed to /usr/local/bin/mongodb_server"

.PHONY: dist
dist: release
	@echo "📦 Creating distribution archive..."
	@tar -czf $(PROJECT_NAME)-$(VERSION).tar.gz -C $(RELEASE_DIR) .
	@echo "✅ Distribution created: $(PROJECT_NAME)-$(VERSION).tar.gz"

.PHONY: help
help:
	@echo "AI MongoDB Server Build System"
	@echo "=============================="
	@echo ""
	@echo "Targets:"
	@echo "  all        - Build release version (default)"
	@echo "  release    - Build optimized release version"
	@echo "  debug      - Build debug version with symbols"
	@echo "  test       - Run test suite"
	@echo "  test-client- Build test client"
	@echo "  clean      - Remove build files"
	@echo "  clean-all  - Remove all generated files"
	@echo "  install    - Install to system"
	@echo "  dist       - Create distribution archive"
	@echo "  help       - Show this help"
	@echo ""
	@echo "Output directories:"
	@echo "  $(BUILD_DIR)/    - Intermediate build files"
	@echo "  $(RELEASE_DIR)/  - Release distribution"
	@echo "  $(LOGS_DIR)/     - Runtime logs"

.PHONY: info
info:
	@echo "Project: $(PROJECT_NAME) v$(VERSION)"
	@echo "Build Date: $(BUILD_DATE)"
	@echo "Git Commit: $(GIT_COMMIT)"
	@echo "Compiler: $(CC)"
	@echo "Release Flags: $(CFLAGS)"
	@echo "Debug Flags: $(DEBUG_CFLAGS)"
	@echo "Libraries: $(LIBS)"