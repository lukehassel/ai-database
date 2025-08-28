#ifndef MONGODB_SERVER_H
#define MONGODB_SERVER_H

#include <stdint.h>
#include <stdbool.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <pthread.h>
#include "../core/database.h"

// MongoDB Wire Protocol constants
#define MONGODB_HEADER_SIZE 16
#define MONGODB_MAX_MSG_SIZE (16 * 1024 * 1024) // 16MB
#define MONGODB_DEFAULT_PORT 27017

// MongoDB OpCodes
typedef enum {
    OP_REPLY = 1,
    OP_MSG = 1000,
    OP_UPDATE = 2001,
    OP_INSERT = 2002,
    OP_QUERY = 2004,
    OP_GET_MORE = 2005,
    OP_DELETE = 2006,
    OP_KILL_CURSORS = 2007
} mongodb_opcode_t;

// MongoDB Message Header
typedef struct {
    int32_t messageLength;
    int32_t requestID;
    int32_t responseTo;
    int32_t opCode;
} mongodb_header_t;

// MongoDB Query Message - using core database definition
// mongodb_query_t is already defined in database.h

// MongoDB Insert Message
typedef struct {
    int32_t flags;
    char collectionName[256];
    bson_document_t **documents;
    int32_t documentCount;
} mongodb_insert_t;

// MongoDB Update Message
typedef struct {
    int32_t flags;
    char collectionName[256];
    int32_t selector;
    bson_document_t *update;
} mongodb_update_t;

// MongoDB Delete Message
typedef struct {
    int32_t flags;
    char collectionName[256];
    int32_t selector;
} mongodb_delete_t;

// MongoDB Server Context
typedef struct {
    int server_socket;
    struct sockaddr_in server_addr;
    database_t *database;
    bool running;
    pthread_t server_thread;
    pthread_mutex_t db_mutex;
} mongodb_server_t;

// MongoDB Collection
typedef struct {
    char name[256];
    table_def_t *table;
    bson_document_t **documents;
    int32_t document_count;
    int32_t max_documents;
} mongodb_collection_t;

// MongoDB Database
typedef struct {
    char name[256];
    mongodb_collection_t **collections;
    int32_t collection_count;
    int32_t max_collections;
    database_t *core_db;
} mongodb_database_t;

// Function prototypes

// Server management
mongodb_server_t* mongodb_server_create(database_t *db);
int mongodb_server_start(mongodb_server_t *server, int port);
void mongodb_server_stop(mongodb_server_t *server);
void mongodb_server_destroy(mongodb_server_t *server);

// Server main loop (internal)
void* mongodb_server_main_loop(void *arg);

// Database operations
mongodb_database_t* mongodb_get_database(mongodb_server_t *server, const char *db_name);
int mongodb_create_database(mongodb_server_t *server, const char *db_name);
int mongodb_drop_database(mongodb_server_t *server, const char *db_name);

// Collection operations
mongodb_collection_t* mongodb_get_collection(mongodb_database_t *db, const char *collection_name);
int mongodb_create_collection(mongodb_database_t *db, const char *collection_name);
int mongodb_drop_collection(mongodb_database_t *db, const char *collection_name);

// Document operations
int mongodb_insert_document(mongodb_collection_t *collection, bson_document_t *document);
int mongodb_find_documents(mongodb_collection_t *collection, bson_document_t *query, bson_document_t ***results, int32_t *count);
int mongodb_update_document(mongodb_collection_t *collection, bson_document_t *query, bson_document_t *update);
int mongodb_delete_document(mongodb_collection_t *collection, bson_document_t *query);

// Query operations
int mongodb_query_parse(const uint8_t *data, int32_t length, mongodb_query_t *query);
int mongodb_query_execute(mongodb_collection_t *collection, mongodb_query_t *query, bson_document_t ***results, int32_t *count);

// BSON operations for MongoDB compatibility
bson_document_t* mongodb_bson_from_json(const char *json_string);
char* mongodb_bson_to_json(bson_document_t *document);
int mongodb_bson_validate(bson_document_t *document);

// Wire protocol
int mongodb_message_parse(const uint8_t *data, int32_t length, mongodb_header_t *header, void **payload);
int mongodb_message_create(uint8_t **data, int32_t *length, mongodb_header_t *header, void *payload);
int mongodb_message_send(int client_socket, const uint8_t *data, int32_t length);
int mongodb_message_receive(int client_socket, uint8_t **data, int32_t *length);

// Client connection handling
void* mongodb_client_handler(void *arg);
int mongodb_handle_query(int client_socket, const char *collection_name, int32_t request_id);
int mongodb_handle_command(int client_socket, int32_t request_id);
int mongodb_handle_insert(int client_socket, mongodb_insert_t *insert);
int mongodb_handle_update(int client_socket, mongodb_update_t *update);
int mongodb_handle_delete(int client_socket, mongodb_delete_t *delete);

// Storage initialization
void init_persistent_storage(void);

// Statistics and monitoring
int mongodb_get_database_stats(mongodb_database_t *db, bson_document_t **stats);
int mongodb_get_collection_stats(mongodb_collection_t *collection, bson_document_t **stats);

#endif // MONGODB_SERVER_H
