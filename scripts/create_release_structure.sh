#!/bin/bash
# Create release structure

RELEASE_DIR=$1
PROJECT_NAME=$2
VERSION=$3
BUILD_DATE=$4
GIT_COMMIT=$5

# Validate arguments
if [ -z "$RELEASE_DIR" ] || [ -z "$PROJECT_NAME" ] || [ -z "$VERSION" ]; then
    echo "❌ Usage: $0 <release_dir> <project_name> <version> <build_date> <git_commit>"
    exit 1
fi

echo "📁 Creating release structure in $RELEASE_DIR..."

# Copy and configure management script
if [ -f manage_db.sh ]; then
    sed "s|server\.log|$RELEASE_DIR/logs/server.log|g" manage_db.sh > $RELEASE_DIR/bin/manage_db.sh
    sed -i '' "s|mongodb_server_example|mongodb_server|g" $RELEASE_DIR/bin/manage_db.sh
    sed -i '' "s|\./bin/mongodb_server_example|$RELEASE_DIR/bin/mongodb_server|g" $RELEASE_DIR/bin/manage_db.sh
    chmod +x $RELEASE_DIR/bin/manage_db.sh
    echo "✅ Created management script"
fi

# Create configuration files
cat > $RELEASE_DIR/config/server.conf << EOF
# AI MongoDB Server Configuration
port=27017
data_dir=$RELEASE_DIR/data
log_dir=$RELEASE_DIR/logs
debug=false
EOF
echo "✅ Created configuration file"

# Create startup script
cat > $RELEASE_DIR/bin/start_server.sh << 'EOF'
#!/bin/bash
cd "$(dirname "$0")/.."
export AI_MONGODB_LOG_DIR="logs"
export AI_MONGODB_DATA_DIR="data"
mkdir -p logs data
./bin/mongodb_server > logs/server.log 2>&1 &
echo $! > logs/server.pid
echo "🚀 Server started, PID: $!"
echo "📄 Logs: logs/server.log"
EOF
chmod +x $RELEASE_DIR/bin/start_server.sh
echo "✅ Created startup script"

# Create stop script
cat > $RELEASE_DIR/bin/stop_server.sh << 'EOF'
#!/bin/bash
cd "$(dirname "$0")/.."
if [ -f logs/server.pid ]; then
    PID=$(cat logs/server.pid)
    kill $PID 2>/dev/null && echo "🛑 Server stopped (PID: $PID)"
    rm -f logs/server.pid
else
    echo "❌ No server PID file found"
fi
EOF
chmod +x $RELEASE_DIR/bin/stop_server.sh
echo "✅ Created stop script"

# Copy documentation
if [ -f README.md ]; then
    cp README.md $RELEASE_DIR/docs/
else
    cat > $RELEASE_DIR/docs/README.md << EOF
# AI MongoDB Server

## Quick Start

1. Start server: \`./bin/start_server.sh\`
2. Stop server: \`./bin/stop_server.sh\`
3. Logs: \`tail -f logs/server.log\`

## Configuration

Edit \`config/server.conf\` to customize settings.

## Management

Use \`./bin/manage_db.sh\` for advanced server management:
- \`./bin/manage_db.sh start\`
- \`./bin/manage_db.sh stop\`
- \`./bin/manage_db.sh restart\`
- \`./bin/manage_db.sh status\`
- \`./bin/manage_db.sh logs\`
EOF
fi
echo "✅ Created documentation"

# Create version info
cat > $RELEASE_DIR/VERSION << EOF
$PROJECT_NAME v$VERSION
Built: $BUILD_DATE
Git: $GIT_COMMIT
EOF
echo "✅ Created version file"

# Create README for the release
cat > $RELEASE_DIR/README.md << EOF
# $PROJECT_NAME v$VERSION

A custom MongoDB-compatible server implementation with multi-section OP_MSG support.

## Quick Start

\`\`\`bash
# Start the server
./bin/start_server.sh

# In another terminal, test it
python3 -c "import pymongo; print(pymongo.MongoClient('mongodb://localhost:27017/').admin.command('isMaster'))"

# Stop the server
./bin/stop_server.sh
\`\`\`

## Directory Structure

- \`bin/\` - Executables and scripts
- \`config/\` - Configuration files
- \`data/\` - Database data files
- \`logs/\` - Server logs
- \`docs/\` - Documentation

## Build Information

- Version: $VERSION
- Built: $BUILD_DATE
- Git Commit: $GIT_COMMIT

EOF

echo "✅ Release structure complete!"
echo "📦 Release ready in: $RELEASE_DIR"
