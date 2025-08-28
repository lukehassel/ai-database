#include "database.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <errno.h>
#include <unistd.h>
#include <sys/wait.h>

// Global transaction ID counter
static uint64_t global_transaction_id = 1;

// Global pointer for signal handling
static database_t *g_database = NULL;

// Create a new database instance
database_t* db_create(const char *name) {
    database_t *db = (database_t*)malloc(sizeof(database_t));
    if (!db) {
        return NULL;
    }
    
    // Initialize database
    strncpy(db->name, name, sizeof(db->name) - 1);
    db->name[sizeof(db->name) - 1] = '\0';
    db->table_count = 0;
    db->connection_count = 0;
    db->total_queries = 0;
    db->total_transactions = 0;
    db->total_rows = 0;
    
    // Initialize locks
    pthread_rwlock_init(&db->db_lock, NULL);
    
    // Initialize WAL
    db->wal_buffer = (char*)malloc(WAL_BUFFER_SIZE);
    if (!db->wal_buffer) {
        free(db);
        return NULL;
    }
    db->wal_buffer_pos = 0;
    pthread_mutex_init(&db->wal_lock, NULL);
    
    // Initialize checkpoint
    db->last_checkpoint = time(NULL);
    db->checkpoint_lsn = 0;
    
    // Initialize auto-restart functionality
    db->auto_restart_enabled = false;
    db->monitor_process_id = 0;
    db->last_heartbeat = time(NULL);
    db->crash_count = 0;
    db->restart_count = 0;
    db->shutdown_requested = false;
    
    // Set global pointer for signal handling
    g_database = db;
    
    printf("Database '%s' created successfully\n", db->name);
    return db;
}

// Destroy database instance
void db_destroy(database_t *db) {
    if (!db) return;
    
    // Disable auto-restart before destruction
    if (db->auto_restart_enabled) {
        db_disable_auto_restart(db);
    }
    
    // Clean up tables
    for (uint32_t i = 0; i < db->table_count; i++) {
        pthread_rwlock_destroy(&db->tables[i].table_lock);
    }
    
    // Clean up connections
    for (uint32_t i = 0; i < db->connection_count; i++) {
        pthread_mutex_destroy(&db->connections[i].connection_lock);
    }
    
    // Clean up WAL
    pthread_mutex_destroy(&db->wal_lock);
    free(db->wal_buffer);
    
    // Clean up database lock
    pthread_rwlock_destroy(&db->db_lock);
    
    // Clear global pointer
    if (g_database == db) {
        g_database = NULL;
    }
    
    free(db);
    printf("Database destroyed\n");
}

// Create a new table
int db_create_table(database_t *db, const char *table_name, column_def_t *columns, uint32_t column_count) {
    if (!db || !table_name || !columns || column_count == 0 || column_count > MAX_COLUMNS) {
        return -EINVAL;
    }
    
    pthread_rwlock_wrlock(&db->db_lock);
    
    // Check if table already exists
    for (uint32_t i = 0; i < db->table_count; i++) {
        if (strcmp(db->tables[i].name, table_name) == 0) {
            pthread_rwlock_unlock(&db->db_lock);
            return -EEXIST;
        }
    }
    
    // Check if we have space for new table
    if (db->table_count >= MAX_COLUMNS) {
        pthread_rwlock_unlock(&db->db_lock);
        return -ENOMEM;
    }
    
    // Create new table
    table_def_t *table = &db->tables[db->table_count];
    strncpy(table->name, table_name, MAX_TABLE_NAME_LEN - 1);
    table->name[MAX_TABLE_NAME_LEN - 1] = '\0';
    table->column_count = column_count;
    table->row_count = 0;
    table->next_row_id = 1;
    
    // Copy column definitions
    memcpy(table->columns, columns, column_count * sizeof(column_def_t));
    
    // Initialize table lock
    pthread_rwlock_init(&table->table_lock, NULL);
    
    db->table_count++;
    
    // Write to WAL
    db_write_wal(db, "CREATE_TABLE", (void*)table_name, strlen(table_name));
    
    pthread_rwlock_unlock(&db->db_lock);
    
    printf("Table '%s' created with %u columns\n", table_name, column_count);
    return 0;
}

// Drop a table
int db_drop_table(database_t *db, const char *table_name) {
    if (!db || !table_name) {
        return -EINVAL;
    }
    
    pthread_rwlock_wrlock(&db->db_lock);
    
    // Find table
    uint32_t table_index = UINT32_MAX;
    for (uint32_t i = 0; i < db->table_count; i++) {
        if (strcmp(db->tables[i].name, table_name) == 0) {
            table_index = i;
            break;
        }
    }
    
    if (table_index == UINT32_MAX) {
        pthread_rwlock_unlock(&db->db_lock);
        return -ENOENT;
    }
    
    // Destroy table lock
    pthread_rwlock_destroy(&db->tables[table_index].table_lock);
    
    // Remove table by shifting remaining tables
    for (uint32_t i = table_index; i < db->table_count - 1; i++) {
        db->tables[i] = db->tables[i + 1];
    }
    
    db->table_count--;
    
    // Write to WAL
    db_write_wal(db, "DROP_TABLE", (void*)table_name, strlen(table_name));
    
    pthread_rwlock_unlock(&db->db_lock);
    
    printf("Table '%s' dropped\n", table_name);
    return 0;
}

// Get table by name
table_def_t* db_get_table(database_t *db, const char *table_name) {
    if (!db || !table_name) {
        return NULL;
    }
    
    pthread_rwlock_rdlock(&db->db_lock);
    
    for (uint32_t i = 0; i < db->table_count; i++) {
        if (strcmp(db->tables[i].name, table_name) == 0) {
            pthread_rwlock_unlock(&db->db_lock);
            return &db->tables[i];
        }
    }
    
    pthread_rwlock_unlock(&db->db_lock);
    return NULL;
}

// Insert a new row
int db_insert_row(database_t *db, const char *table_name, void *data, uint32_t data_size) {
    if (!db || !table_name || !data || data_size == 0) {
        return -EINVAL;
    }
    
    table_def_t *table = db_get_table(db, table_name);
    if (!table) {
        return -ENOENT;
    }
    
    pthread_rwlock_wrlock(&table->table_lock);
    
    // Create new row
    row_t *row = (row_t*)malloc(sizeof(row_t));
    if (!row) {
        pthread_rwlock_unlock(&table->table_lock);
        return -ENOMEM;
    }
    
    row->row_id = table->next_row_id++;
    row->data = malloc(data_size);
    if (!row->data) {
        free(row);
        pthread_rwlock_unlock(&table->table_lock);
        return -ENOMEM;
    }
    
    memcpy(row->data, data, data_size);
    row->data_size = data_size;
    row->created_at = time(NULL);
    row->updated_at = row->created_at;
    row->deleted = false;
    
    // For simplicity, we'll store rows in a simple array
    // In a real implementation, you'd use proper storage structures
    table->row_count++;
    db->total_rows++;
    
    // Write to WAL
    db_write_wal(db, "INSERT_ROW", data, data_size);
    
    pthread_rwlock_unlock(&table->table_lock);
    
    printf("Row inserted into table '%s' with ID %llu\n", table_name, row->row_id);
    return row->row_id;
}

// Update an existing row
int db_update_row(database_t *db, const char *table_name, uint64_t row_id, void *data, uint32_t data_size) {
    if (!db || !table_name || !data || data_size == 0) {
        return -EINVAL;
    }
    
    table_def_t *table = db_get_table(db, table_name);
    if (!table) {
        return -ENOENT;
    }
    
    pthread_rwlock_wrlock(&table->table_lock);
    
    // For simplicity, we'll just log the update
    // In a real implementation, you'd find and update the actual row
    printf("Row %llu updated in table '%s'\n", row_id, table_name);
    
    // Write to WAL
    db_write_wal(db, "UPDATE_ROW", data, data_size);
    
    pthread_rwlock_unlock(&table->table_lock);
    return 0;
}

// Delete a row
int db_delete_row(database_t *db, const char *table_name, uint64_t row_id) {
    if (!db || !table_name) {
        return -EINVAL;
    }
    
    table_def_t *table = db_get_table(db, table_name);
    if (!table) {
        return -ENOENT;
    }
    
    pthread_rwlock_wrlock(&table->table_lock);
    
    // For simplicity, we'll just log the delete
    // In a real implementation, you'd find and mark the row as deleted
    printf("Row %llu deleted from table '%s'\n", row_id, table_name);
    
    // Write to WAL
    db_write_wal(db, "DELETE_ROW", &row_id, sizeof(row_id));
    
    pthread_rwlock_unlock(&table->table_lock);
    return 0;
}

// Get a row by ID
row_t* db_get_row(database_t *db, const char *table_name, uint64_t row_id) {
    if (!db || !table_name) {
        return NULL;
    }
    
    table_def_t *table = db_get_table(db, table_name);
    if (!table) {
        return NULL;
    }
    
    pthread_rwlock_rdlock(&table->table_lock);
    
    // For simplicity, we'll return NULL
    // In a real implementation, you'd find and return the actual row
    printf("Row %llu retrieved from table '%s'\n", row_id, table_name);
    
    pthread_rwlock_unlock(&table->table_lock);
    return NULL;
}

// Create a new connection
connection_t* db_connect(database_t *db) {
    if (!db) {
        return NULL;
    }
    
    pthread_rwlock_wrlock(&db->db_lock);
    
    if (db->connection_count >= MAX_CONNECTIONS) {
        pthread_rwlock_unlock(&db->db_lock);
        return NULL;
    }
    
    connection_t *conn = &db->connections[db->connection_count];
    conn->connection_id = db->connection_count;
    conn->active = true;
    conn->current_transaction = NULL;
    pthread_mutex_init(&conn->connection_lock, NULL);
    
    db->connection_count++;
    
    pthread_rwlock_unlock(&db->db_lock);
    
    printf("Connection %u established\n", conn->connection_id);
    return conn;
}

// Disconnect a connection
void db_disconnect(database_t *db, connection_t *conn) {
    if (!db || !conn) return;
    
    // Rollback any active transaction
    if (conn->current_transaction && conn->current_transaction->active) {
        db_rollback_transaction(db, conn);
    }
    
    pthread_mutex_destroy(&conn->connection_lock);
    conn->active = false;
    
    printf("Connection %u disconnected\n", conn->connection_id);
}

// Begin a new transaction
int db_begin_transaction(database_t *db, connection_t *conn) {
    if (!db || !conn) {
        return -EINVAL;
    }
    
    pthread_mutex_lock(&conn->connection_lock);
    
    if (conn->current_transaction && conn->current_transaction->active) {
        pthread_mutex_unlock(&conn->connection_lock);
        return -EINPROGRESS;
    }
    
    // Create new transaction
    conn->current_transaction = (transaction_t*)malloc(sizeof(transaction_t));
    if (!conn->current_transaction) {
        pthread_mutex_unlock(&conn->connection_lock);
        return -ENOMEM;
    }
    
    conn->current_transaction->transaction_id = global_transaction_id++;
    conn->current_transaction->start_time = time(NULL);
    conn->current_transaction->active = true;
    conn->current_transaction->committed = false;
    conn->current_transaction->rolled_back = false;
    conn->current_transaction->change_count = 0;
    
    db->total_transactions++;
    
    printf("Transaction %llu begun on connection %u\n", 
           conn->current_transaction->transaction_id, conn->connection_id);
    
    pthread_mutex_unlock(&conn->connection_lock);
    return 0;
}

// Commit a transaction
int db_commit_transaction(database_t *db, connection_t *conn) {
    if (!db || !conn) {
        return -EINVAL;
    }
    
    pthread_mutex_lock(&conn->connection_lock);
    
    if (!conn->current_transaction || !conn->current_transaction->active) {
        pthread_mutex_unlock(&conn->connection_lock);
        return -EINVAL;
    }
    
    // Mark transaction as committed
    conn->current_transaction->committed = true;
    conn->current_transaction->active = false;
    
    // Write commit to WAL
    db_write_wal(db, "COMMIT", &conn->current_transaction->transaction_id, 
                 sizeof(conn->current_transaction->transaction_id));
    
    printf("Transaction %llu committed on connection %u\n", 
           conn->current_transaction->transaction_id, conn->connection_id);
    
    // Clean up transaction
    free(conn->current_transaction);
    conn->current_transaction = NULL;
    
    pthread_mutex_unlock(&conn->connection_lock);
    return 0;
}

// Rollback a transaction
int db_rollback_transaction(database_t *db, connection_t *conn) {
    if (!db || !conn) {
        return -EINVAL;
    }
    
    pthread_mutex_lock(&conn->connection_lock);
    
    if (!conn->current_transaction || !conn->current_transaction->active) {
        pthread_mutex_unlock(&conn->connection_lock);
        return -EINVAL;
    }
    
    // Mark transaction as rolled back
    conn->current_transaction->rolled_back = true;
    conn->current_transaction->active = false;
    
    // Write rollback to WAL
    db_write_wal(db, "ROLLBACK", &conn->current_transaction->transaction_id, 
                 sizeof(conn->current_transaction->transaction_id));
    
    printf("Transaction %llu rolled back on connection %u\n", 
           conn->current_transaction->transaction_id, conn->connection_id);
    
    // Clean up transaction
    free(conn->current_transaction);
    conn->current_transaction = NULL;
    
    pthread_mutex_unlock(&conn->connection_lock);
    return 0;
}

// Write to WAL (Write-Ahead Log)
int db_write_wal(database_t *db, const char *operation, void *data, uint32_t data_size) {
    if (!db || !operation) {
        return -EINVAL;
    }
    
    pthread_mutex_lock(&db->wal_lock);
    
    // Check if we have space in WAL buffer
    uint32_t entry_size = strlen(operation) + data_size + sizeof(uint32_t) + sizeof(time_t);
    if (db->wal_buffer_pos + entry_size > WAL_BUFFER_SIZE * 0.8) {
        // Only trigger checkpoint if WAL is 80% full to avoid frequent checkpoints
        if (time(NULL) - db->last_checkpoint > 5) { // Minimum 5 seconds between checkpoints
            db_checkpoint(db);
        }
    }
    
    // Write operation name length
    uint32_t op_len = strlen(operation);
    memcpy(db->wal_buffer + db->wal_buffer_pos, &op_len, sizeof(uint32_t));
    db->wal_buffer_pos += sizeof(uint32_t);
    
    // Write operation name
    memcpy(db->wal_buffer + db->wal_buffer_pos, operation, op_len);
    db->wal_buffer_pos += op_len;
    
    // Write data size
    memcpy(db->wal_buffer + db->wal_buffer_pos, &data_size, sizeof(uint32_t));
    db->wal_buffer_pos += sizeof(uint32_t);
    
    // Write data
    if (data && data_size > 0) {
        memcpy(db->wal_buffer + db->wal_buffer_pos, data, data_size);
        db->wal_buffer_pos += data_size;
    }
    
    // Write timestamp
    time_t timestamp = time(NULL);
    memcpy(db->wal_buffer + db->wal_buffer_pos, &timestamp, sizeof(time_t));
    db->wal_buffer_pos += sizeof(time_t);
    
    db->checkpoint_lsn++;
    
    pthread_mutex_unlock(&db->wal_lock);
    return 0;
}

// Perform checkpoint
int db_checkpoint(database_t *db) {
    if (!db) {
        return -EINVAL;
    }
    
    // Try to acquire WAL lock to prevent deadlocks
    if (pthread_mutex_trylock(&db->wal_lock) != 0) {
        printf("Warning: Could not acquire WAL lock for checkpoint, skipping\n");
        return -EBUSY;
    }
    
    // In a real implementation, you'd flush WAL to disk
    // and update the checkpoint information
    db->last_checkpoint = time(NULL);
    db->wal_buffer_pos = 0;
    
    printf("Checkpoint performed at LSN %llu\n", db->checkpoint_lsn);
    
    pthread_mutex_unlock(&db->wal_lock);
    return 0;
}

// Print table information
void db_print_table_info(database_t *db, const char *table_name) {
    if (!db || !table_name) return;
    
    table_def_t *table = db_get_table(db, table_name);
    if (!table) {
        printf("Table '%s' not found\n", table_name);
        return;
    }
    
    printf("\nTable: %s\n", table->name);
    printf("Columns: %u\n", table->column_count);
    printf("Rows: %u\n", table->row_count);
    printf("Next Row ID: %llu\n", table->next_row_id);
    printf("Columns:\n");
    
    for (uint32_t i = 0; i < table->column_count; i++) {
        column_def_t *col = &table->columns[i];
        printf("  %s: ", col->name);
        
        switch (col->type) {
            case DT_INT8: printf("INT8"); break;
            case DT_INT16: printf("INT16"); break;
            case DT_INT32: printf("INT32"); break;
            case DT_INT64: printf("INT64"); break;
            case DT_UINT8: printf("UINT8"); break;
            case DT_UINT16: printf("UINT16"); break;
            case DT_UINT32: printf("UINT32"); break;
            case DT_UINT64: printf("UINT64"); break;
            case DT_FLOAT: printf("FLOAT"); break;
            case DT_DOUBLE: printf("DOUBLE"); break;
            case DT_STRING: printf("STRING(%u)", col->size); break;
            case DT_BOOL: printf("BOOL"); break;
            case DT_TIMESTAMP: printf("TIMESTAMP"); break;
            case DT_BLOB: printf("BLOB(%u)", col->size); break;
        }
        
        if (col->primary_key) printf(" PRIMARY KEY");
        if (col->unique) printf(" UNIQUE");
        if (col->indexed) printf(" INDEXED");
        if (col->nullable) printf(" NULLABLE");
        printf("\n");
    }
}

// Print database statistics
void db_print_statistics(database_t *db) {
    if (!db) return;
    
    printf("\nDatabase Statistics:\n");
    printf("Name: %s\n", db->name);
    printf("Tables: %u\n", db->table_count);
    printf("Connections: %u\n", db->connection_count);
    printf("Total Queries: %llu\n", db->total_queries);
    printf("Total Transactions: %llu\n", db->total_transactions);
    printf("Total Rows: %llu\n", db->total_rows);
    printf("Last Checkpoint: %s", ctime(&db->last_checkpoint));
    printf("Checkpoint LSN: %llu\n", db->checkpoint_lsn);
    printf("Auto-restart: %s\n", db->auto_restart_enabled ? "Enabled" : "Disabled");
    printf("Crash Count: %u\n", db->crash_count);
    printf("Restart Count: %u\n", db->restart_count);
}

// =============================================================================
// AUTO-RESTART FUNCTIONALITY
// =============================================================================

// Signal handler for crash detection
void db_crash_signal_handler(int sig) {
    printf("\n🚨 Database crash detected (signal %d)!\n", sig);
    
    if (g_database && g_database->auto_restart_enabled) {
        g_database->crash_count++;
        printf("💾 Auto-restart enabled - crash count: %u\n", g_database->crash_count);
        
        // Set flag for restart
        g_database->shutdown_requested = true;
        
        // In a real implementation, this would trigger a recovery process
        printf("🔄 Initiating auto-restart sequence...\n");
    }
    
    // Re-register signal handler for next occurrence
    signal(sig, db_crash_signal_handler);
}

// Monitor thread that checks database health
void* db_monitor_thread(void *arg) {
    database_t *db = (database_t*)arg;
    if (!db) return NULL;
    
    printf("🔍 Database monitor thread started (PID: %d)\n", getpid());
    
    while (db->auto_restart_enabled && !db->shutdown_requested) {
        // Check heartbeat
        time_t current_time = time(NULL);
        time_t time_since_heartbeat = current_time - db->last_heartbeat;
        
        // If no heartbeat for more than 30 seconds, consider it a potential hang
        if (time_since_heartbeat > 30) {
            printf("⚠ Database heartbeat timeout detected (%ld seconds)\n", time_since_heartbeat);
            
            // In a real implementation, this could trigger recovery actions
            db->last_heartbeat = current_time; // Reset to avoid spam
        }
        
        // Check for memory issues, connection limits, etc.
        if (db->connection_count > MAX_CONNECTIONS * 0.9) {
            printf("⚠ High connection usage: %u/%u connections\n", 
                   db->connection_count, MAX_CONNECTIONS);
        }
        
        // Monitor WAL buffer usage
        if (db->wal_buffer_pos > WAL_BUFFER_SIZE * 0.9) {
            printf("⚠ High WAL buffer usage: %u/%u bytes\n", 
                   db->wal_buffer_pos, WAL_BUFFER_SIZE);
        }
        
        // Sleep for monitoring interval
        sleep(5); // Check every 5 seconds
    }
    
    printf("🔍 Database monitor thread exiting\n");
    return NULL;
}

// Enable auto-restart functionality
int db_enable_auto_restart(database_t *db) {
    if (!db) return -EINVAL;
    
    if (db->auto_restart_enabled) {
        printf("⚠ Auto-restart already enabled\n");
        return 0;
    }
    
    // Set up signal handlers for crash detection
    signal(SIGTERM, db_crash_signal_handler);
    signal(SIGINT, db_crash_signal_handler);
    signal(SIGQUIT, db_crash_signal_handler);
    signal(SIGABRT, db_crash_signal_handler);
    signal(SIGSEGV, db_crash_signal_handler);
    signal(SIGFPE, db_crash_signal_handler);
    signal(SIGILL, db_crash_signal_handler);
    
    // Initialize auto-restart state
    db->auto_restart_enabled = true;
    db->monitor_process_id = getpid();
    db->last_heartbeat = time(NULL);
    db->shutdown_requested = false;
    
    // Start monitor thread
    int result = pthread_create(&db->monitor_thread, NULL, db_monitor_thread, db);
    if (result != 0) {
        printf("❌ Failed to create monitor thread: %d\n", result);
        db->auto_restart_enabled = false;
        return -result;
    }
    
    printf("✅ Auto-restart functionality enabled\n");
    printf("🔍 Monitor thread started with PID: %d\n", db->monitor_process_id);
    return 0;
}

// Disable auto-restart functionality
int db_disable_auto_restart(database_t *db) {
    if (!db) return -EINVAL;
    
    if (!db->auto_restart_enabled) {
        printf("⚠ Auto-restart already disabled\n");
        return 0;
    }
    
    // Signal shutdown to monitor thread
    db->shutdown_requested = true;
    db->auto_restart_enabled = false;
    
    // Wait for monitor thread to finish
    if (db->monitor_thread != 0) {
        pthread_join(db->monitor_thread, NULL);
        db->monitor_thread = 0;
    }
    
    // Reset signal handlers to default
    signal(SIGTERM, SIG_DFL);
    signal(SIGINT, SIG_DFL);
    signal(SIGQUIT, SIG_DFL);
    signal(SIGABRT, SIG_DFL);
    signal(SIGSEGV, SIG_DFL);
    signal(SIGFPE, SIG_DFL);
    signal(SIGILL, SIG_DFL);
    
    printf("🛑 Auto-restart functionality disabled\n");
    return 0;
}

// Update database heartbeat
void db_update_heartbeat(database_t *db) {
    if (!db) return;
    
    db->last_heartbeat = time(NULL);
    
    // Periodically print heartbeat status (every 100 updates to avoid spam)
    static uint32_t heartbeat_counter = 0;
    heartbeat_counter++;
    
    if (heartbeat_counter % 100 == 0) {
        printf("💓 Database heartbeat: %u updates\n", heartbeat_counter);
    }
}

// Restart database after a crash
int db_restart_database(database_t **db, const char *name) {
    if (!db || !name) return -EINVAL;
    
    printf("🔄 Restarting database '%s'...\n", name);
    
    // If database exists, clean it up first
    if (*db) {
        // Save restart count before destroying
        uint32_t restart_count = (*db)->restart_count + 1;
        uint32_t crash_count = (*db)->crash_count;
        
        // Disable auto-restart temporarily
        (*db)->auto_restart_enabled = false;
        db_destroy(*db);
        
        // Recreate database
        *db = db_create(name);
        if (!*db) {
            printf("❌ Failed to recreate database\n");
            return -ENOMEM;
        }
        
        // Restore counts
        (*db)->restart_count = restart_count;
        (*db)->crash_count = crash_count;
    } else {
        // Create new database
        *db = db_create(name);
        if (!*db) {
            printf("❌ Failed to create database\n");
            return -ENOMEM;
        }
        (*db)->restart_count = 1;
    }
    
    // Re-enable auto-restart
    db_enable_auto_restart(*db);
    
    printf("✅ Database restarted successfully (restart #%u)\n", (*db)->restart_count);
    return 0;
}

// ============================================================================
// MONGODB DRIVER IMPLEMENTATION (Native Integration)
// ============================================================================

// Create a new BSON document
bson_document_t* db_bson_create_document(void) {
    bson_document_t *doc = (bson_document_t*)malloc(sizeof(bson_document_t));
    if (!doc) {
        return NULL;
    }
    
    doc->fields = NULL;
    doc->field_count = 0;
    doc->document_id = 0;
    doc->created_at = time(NULL);
    doc->updated_at = time(NULL);
    doc->deleted = false;
    
    return doc;
}

// Destroy a BSON document
void db_bson_destroy_document(bson_document_t *doc) {
    if (!doc) return;
    
    bson_field_t *field = doc->fields;
    while (field) {
        bson_field_t *next = field->next;
        free(field->key);
        free(field->value);
        free(field);
        field = next;
    }
    
    free(doc);
}

// Add a field to a BSON document
int db_bson_add_field(bson_document_t *doc, const char *key, void *value, data_type_t type, uint32_t size) {
    if (!doc || !key || !value) {
        return -1;
    }
    
    bson_field_t *field = (bson_field_t*)malloc(sizeof(bson_field_t));
    if (!field) {
        return -1;
    }
    
    field->key = strdup(key);
    field->type = type;
    field->value_size = size;
    field->next = doc->fields;
    
    // Allocate and copy value
    field->value = malloc(size);
    if (!field->value) {
        free(field->key);
        free(field);
        return -1;
    }
    memcpy(field->value, value, size);
    
    doc->fields = field;
    doc->field_count++;
    
    return 0;
}

// Add a string field to a BSON document
int db_bson_add_string_field(bson_document_t *doc, const char *key, const char *value) {
    return db_bson_add_field(doc, key, (void*)value, DT_STRING, strlen(value) + 1);
}

// Add an integer field to a BSON document
int db_bson_add_int_field(bson_document_t *doc, const char *key, int64_t value) {
    return db_bson_add_field(doc, key, &value, DT_INT64, sizeof(int64_t));
}

// Add a double field to a BSON document
int db_bson_add_double_field(bson_document_t *doc, const char *key, double value) {
    return db_bson_add_field(doc, key, &value, DT_DOUBLE, sizeof(double));
}

// Add a boolean field to a BSON document
int db_bson_add_bool_field(bson_document_t *doc, const char *key, bool value) {
    return db_bson_add_field(doc, key, &value, DT_BOOL, sizeof(bool));
}

// Add a timestamp field to a BSON document
int db_bson_add_timestamp_field(bson_document_t *doc, const char *key, time_t value) {
    return db_bson_add_field(doc, key, &value, DT_TIMESTAMP, sizeof(time_t));
}

// Create a MongoDB collection (as a special table)
int db_create_mongodb_collection(database_t *db, const char *collection_name) {
    if (!db || !collection_name) {
        return -1;
    }
    
    // Create a special table for MongoDB collections
    column_def_t columns[] = {
        {"_id", DT_UINT64, sizeof(uint64_t), false, true, true, true},
        {"bson_data", DT_BSON_DOCUMENT, 0, true, false, false, false},
        {"created_at", DT_TIMESTAMP, sizeof(time_t), false, false, false, false},
        {"updated_at", DT_TIMESTAMP, sizeof(time_t), false, false, false, false}
    };
    
    return db_create_table(db, collection_name, columns, 4);
}

// Drop a MongoDB collection
int db_drop_mongodb_collection(database_t *db, const char *collection_name) {
    if (!db || !collection_name) {
        return -1;
    }
    
    return db_drop_table(db, collection_name);
}

// Insert a MongoDB document
int db_insert_mongodb_document(database_t *db, const char *collection_name, bson_document_t *doc) {
    if (!db || !collection_name || !doc) {
        return -1;
    }
    
    // Get the collection table
    table_def_t *table = db_get_table(db, collection_name);
    if (!table) {
        return -1;
    }
    
    // Create a row with BSON data
    row_t *row = (row_t*)malloc(sizeof(row_t));
    if (!row) {
        return -1;
    }
    
    row->row_id = table->next_row_id++;
    row->data = NULL;
    row->data_size = 0;
    row->created_at = doc->created_at;
    row->updated_at = doc->updated_at;
    row->deleted = false;
    row->bson_doc = doc;
    row->is_bson = true;
    
    // Add to table (simplified - in real implementation, this would use the table's data structure)
    table->row_count++;
    doc->document_id = row->row_id;
    
    return 0;
}

// Find MongoDB documents
int db_find_mongodb_document(database_t *db, const char *collection_name, bson_document_t *filter, bson_document_t **result) {
    if (!db || !collection_name || !result) {
        return -1;
    }
    
    // For now, return NULL (no documents found)
    // In a real implementation, this would search through the collection
    *result = NULL;
    return 0;
}

// Update MongoDB documents
int db_update_mongodb_document(database_t *db, const char *collection_name, bson_document_t *filter, bson_document_t *update) {
    if (!db || !collection_name || !filter || !update) {
        return -1;
    }
    
    // Simplified implementation
    return 0;
}

// Delete MongoDB documents
int db_delete_mongodb_document(database_t *db, const char *collection_name, bson_document_t *filter) {
    if (!db || !collection_name || !filter) {
        return -1;
    }
    
    // Simplified implementation
    return 0;
}

// Create a MongoDB query
mongodb_query_t* db_mongodb_create_query(void) {
    mongodb_query_t *query = (mongodb_query_t*)malloc(sizeof(mongodb_query_t));
    if (!query) {
        return NULL;
    }
    
    query->filter = NULL;
    query->projection = NULL;
    query->sort = NULL;
    query->limit = -1;
    query->skip = 0;
    
    return query;
}

// Destroy a MongoDB query
void db_mongodb_destroy_query(mongodb_query_t *query) {
    if (!query) return;
    
    if (query->filter) db_bson_destroy_document(query->filter);
    if (query->projection) db_bson_destroy_document(query->projection);
    if (query->sort) db_bson_destroy_document(query->sort);
    
    free(query);
}

// Add a filter to a MongoDB query
int db_mongodb_query_add_filter(mongodb_query_t *query, const char *field, const char *operator, void *value, data_type_t type) {
    if (!query || !field || !operator || !value) {
        return -1;
    }
    
    // Create filter document if it doesn't exist
    if (!query->filter) {
        query->filter = db_bson_create_document();
        if (!query->filter) {
            return -1;
        }
    }
    
    // Add the filter field
    return db_bson_add_field(query->filter, field, value, type, 0);
}

// Set limit for MongoDB query
int db_mongodb_query_set_limit(mongodb_query_t *query, int32_t limit) {
    if (!query) {
        return -1;
    }
    
    query->limit = limit;
    return 0;
}

// Set skip for MongoDB query
int db_mongodb_query_set_skip(mongodb_query_t *query, int32_t skip) {
    if (!query) {
        return -1;
    }
    
    query->skip = skip;
    return 0;
}

// Print a BSON document
void db_print_bson_document(bson_document_t *doc) {
    if (!doc) {
        printf("NULL BSON document\n");
        return;
    }
    
    printf("BSON Document ID: %lu\n", doc->document_id);
    printf("Created: %s", ctime(&doc->created_at));
    printf("Updated: %s", ctime(&doc->updated_at));
    printf("Fields (%u):\n", doc->field_count);
    
    bson_field_t *field = doc->fields;
    while (field) {
        printf("  %s: ", field->key);
        switch (field->type) {
            case DT_STRING:
                printf("\"%s\"", (char*)field->value);
                break;
            case DT_INT64:
                printf("%ld", *(int64_t*)field->value);
                break;
            case DT_DOUBLE:
                printf("%f", *(double*)field->value);
                break;
            case DT_BOOL:
                printf("%s", *(bool*)field->value ? "true" : "false");
                break;
            case DT_TIMESTAMP:
                printf("%s", ctime((time_t*)field->value));
                break;
            default:
                printf("<type %d>", field->type);
                break;
        }
        printf("\n");
        field = field->next;
    }
}

// Convert BSON document to row
int db_bson_document_to_row(bson_document_t *doc, row_t **row) {
    if (!doc || !row) {
        return -1;
    }
    
    *row = (row_t*)malloc(sizeof(row_t));
    if (!*row) {
        return -1;
    }
    
    (*row)->row_id = doc->document_id;
    (*row)->data = NULL;
    (*row)->data_size = 0;
    (*row)->created_at = doc->created_at;
    (*row)->updated_at = doc->updated_at;
    (*row)->deleted = doc->deleted;
    (*row)->bson_doc = doc;
    (*row)->is_bson = true;
    
    return 0;
}

// Convert row to BSON document
int db_row_to_bson_document(row_t *row, bson_document_t **doc) {
    if (!row || !doc) {
        return -1;
    }
    
    if (!row->is_bson || !row->bson_doc) {
        return -1;
    }
    
    *doc = row->bson_doc;
    return 0;
}
