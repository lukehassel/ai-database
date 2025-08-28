#ifndef DATABASE_H
#define DATABASE_H

#include <stdint.h>
#include <stdbool.h>
#include <pthread.h>
#include <time.h>
#include <signal.h>
#include <sys/types.h>

// Database configuration
#define MAX_TABLE_NAME_LEN 64
#define MAX_COLUMN_NAME_LEN 64
#define MAX_COLUMNS 32
#define MAX_INDEXES 16
#define MAX_CONNECTIONS 100
#define BUFFER_SIZE 8192
#define WAL_BUFFER_SIZE 65536
#define MAX_TRANSACTIONS 1000

// Data types
typedef enum {
    DT_INT8,
    DT_INT16,
    DT_INT32,
    DT_INT64,
    DT_UINT8,
    DT_UINT16,
    DT_UINT32,
    DT_UINT64,
    DT_FLOAT,
    DT_DOUBLE,
    DT_STRING,
    DT_BOOL,
    DT_TIMESTAMP,
    DT_BLOB,
    // MongoDB BSON types
    DT_BSON_DOCUMENT,
    DT_BSON_ARRAY,
    DT_BSON_OBJECTID,
    DT_BSON_DATETIME,
    DT_BSON_REGEX,
    DT_BSON_JAVASCRIPT,
    DT_BSON_SYMBOL,
    DT_BSON_DBPOINTER,
    DT_BSON_CODE_W_SCOPE,
    DT_BSON_MINKEY,
    DT_BSON_MAXKEY
} data_type_t;

// Column definition
typedef struct {
    char name[MAX_COLUMN_NAME_LEN];
    data_type_t type;
    uint32_t size;
    bool nullable;
    bool primary_key;
    bool unique;
    bool indexed;
} column_def_t;

// Table definition
typedef struct {
    char name[MAX_TABLE_NAME_LEN];
    column_def_t columns[MAX_COLUMNS];
    uint32_t column_count;
    uint32_t row_count;
    uint64_t next_row_id;
    pthread_rwlock_t table_lock;
} table_def_t;

// Index definition
typedef struct {
    char name[MAX_COLUMN_NAME_LEN];
    uint32_t column_index;
    bool unique;
    void *index_data;
} index_def_t;

// BSON field structure
typedef struct bson_field {
    char *key;
    void *value;
    data_type_t type;
    uint32_t value_size;
    struct bson_field *next;
} bson_field_t;

// BSON document structure
typedef struct {
    bson_field_t *fields;
    uint32_t field_count;
    uint64_t document_id;
    time_t created_at;
    time_t updated_at;
    bool deleted;
} bson_document_t;

// Row data
typedef struct {
    uint64_t row_id;
    void *data;
    uint32_t data_size;
    time_t created_at;
    time_t updated_at;
    bool deleted;
    // MongoDB support
    bson_document_t *bson_doc;
    bool is_bson;
} row_t;

// Transaction
typedef struct {
    uint64_t transaction_id;
    time_t start_time;
    bool active;
    bool committed;
    bool rolled_back;
    struct {
        uint64_t row_id;
        void *old_data;
        void *new_data;
        uint32_t data_size;
        bool is_insert;
        bool is_update;
        bool is_delete;
    } changes[MAX_TRANSACTIONS];
    uint32_t change_count;
} transaction_t;

// Connection
typedef struct {
    uint32_t connection_id;
    bool active;
    transaction_t *current_transaction;
    pthread_mutex_t connection_lock;
} connection_t;

// Database instance
typedef struct {
    char name[256];
    table_def_t tables[MAX_COLUMNS];
    uint32_t table_count;
    connection_t connections[MAX_CONNECTIONS];
    uint32_t connection_count;
    pthread_rwlock_t db_lock;
    
    // WAL (Write-Ahead Log)
    char *wal_buffer;
    uint32_t wal_buffer_pos;
    pthread_mutex_t wal_lock;
    
    // Checkpoint
    time_t last_checkpoint;
    uint64_t checkpoint_lsn;
    
    // Statistics
    uint64_t total_queries;
    uint64_t total_transactions;
    uint64_t total_rows;
    
    // Auto-restart functionality
    bool auto_restart_enabled;
    pid_t monitor_process_id;
    time_t last_heartbeat;
    uint32_t crash_count;
    uint32_t restart_count;
    bool shutdown_requested;
    pthread_t monitor_thread;
} database_t;

// Function prototypes
database_t* db_create(const char *name);
void db_destroy(database_t *db);

// Table operations
int db_create_table(database_t *db, const char *table_name, column_def_t *columns, uint32_t column_count);
int db_drop_table(database_t *db, const char *table_name);
table_def_t* db_get_table(database_t *db, const char *table_name);

// Row operations
int db_insert_row(database_t *db, const char *table_name, void *data, uint32_t data_size);
int db_update_row(database_t *db, const char *table_name, uint64_t row_id, void *data, uint32_t data_size);
int db_delete_row(database_t *db, const char *table_name, uint64_t row_id);
row_t* db_get_row(database_t *db, const char *table_name, uint64_t row_id);

// Transaction operations
connection_t* db_connect(database_t *db);
void db_disconnect(database_t *db, connection_t *conn);
int db_begin_transaction(database_t *db, connection_t *conn);
int db_commit_transaction(database_t *db, connection_t *conn);
int db_rollback_transaction(database_t *db, connection_t *conn);

// WAL operations
int db_write_wal(database_t *db, const char *operation, void *data, uint32_t data_size);
int db_checkpoint(database_t *db);

// Utility functions
void db_print_table_info(database_t *db, const char *table_name);
void db_print_statistics(database_t *db);

// MongoDB Driver Functions (Native Integration)
// BSON document operations
bson_document_t* db_bson_create_document(void);
void db_bson_destroy_document(bson_document_t *doc);
int db_bson_add_field(bson_document_t *doc, const char *key, void *value, data_type_t type, uint32_t size);
int db_bson_add_string_field(bson_document_t *doc, const char *key, const char *value);
int db_bson_add_int_field(bson_document_t *doc, const char *key, int64_t value);
int db_bson_add_double_field(bson_document_t *doc, const char *key, double value);
int db_bson_add_bool_field(bson_document_t *doc, const char *key, bool value);
int db_bson_add_timestamp_field(bson_document_t *doc, const char *key, time_t value);

// MongoDB collection operations
int db_create_mongodb_collection(database_t *db, const char *collection_name);
int db_drop_mongodb_collection(database_t *db, const char *collection_name);
int db_insert_mongodb_document(database_t *db, const char *collection_name, bson_document_t *doc);
int db_find_mongodb_document(database_t *db, const char *collection_name, bson_document_t *filter, bson_document_t **result);
int db_update_mongodb_document(database_t *db, const char *collection_name, bson_document_t *filter, bson_document_t *update);
int db_delete_mongodb_document(database_t *db, const char *collection_name, bson_document_t *filter);

// MongoDB query operations
typedef struct {
    bson_document_t *filter;
    bson_document_t *projection;
    bson_document_t *sort;
    int32_t limit;
    int32_t skip;
    // Additional fields for MongoDB wire protocol
    int32_t flags;
    char collectionName[256];
    int32_t numberToSkip;
    int32_t numberToReturn;
    bson_document_t *returnFieldsSelector;
} mongodb_query_t;

mongodb_query_t* db_mongodb_create_query(void);
void db_mongodb_destroy_query(mongodb_query_t *query);
int db_mongodb_query_add_filter(mongodb_query_t *query, const char *field, const char *operator, void *value, data_type_t type);
int db_mongodb_query_set_limit(mongodb_query_t *query, int32_t limit);
int db_mongodb_query_set_skip(mongodb_query_t *query, int32_t skip);

// MongoDB utility functions
void db_print_bson_document(bson_document_t *doc);
int db_bson_document_to_row(bson_document_t *doc, row_t **row);
int db_row_to_bson_document(row_t *row, bson_document_t **doc);

// Auto-restart functionality
int db_enable_auto_restart(database_t *db);
int db_disable_auto_restart(database_t *db);
void db_update_heartbeat(database_t *db);
void* db_monitor_thread(void *arg);
void db_crash_signal_handler(int sig);
int db_restart_database(database_t **db, const char *name);

#endif // DATABASE_H
