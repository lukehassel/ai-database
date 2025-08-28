#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <signal.h>
#include <errno.h>
#include <sys/stat.h>
#include <dirent.h>
#include <time.h>
#include <sys/types.h>
#include <fcntl.h>
#include <stdbool.h> // Added for bool type

// Add libbson for proper BSON handling
#include <bson/bson.h>

#include "mongodb_server.h"
#include "../core/database.h"

// MongoDB Wire Protocol constants
#define MONGODB_HEADER_SIZE 16

// Crash recovery system
#define CRASH_LOG_FILE "./mongodb_data/crash.log"
#define RECOVERY_LOG_FILE "./mongodb_data/recovery.log"
#define CHECKPOINT_FILE "./mongodb_data/checkpoint.json"
#define MAX_LOG_LINE_LENGTH 1024

// Global crash recovery state
static volatile sig_atomic_t shutdown_requested = 0;
static time_t last_checkpoint_time = 0;
static const int CHECKPOINT_INTERVAL = 30; // seconds

// Forward declarations
static void setup_signal_handlers(void);
static void signal_handler(int sig);
static void log_recovery_event(const char* event);
static void create_checkpoint(void);
static bool restore_from_checkpoint(void);
static void cleanup_on_exit(void);
static void* periodic_checkpoint(void* arg);
static void load_collection_from_storage(const char* collection_name);
static void send_op_msg_reply(int client_socket, int32_t request_id, bson_t *reply_doc);
static bool parse_op_msg_with_sections(int client_socket, int32_t request_id, const uint8_t* content_buffer, int32_t content_length);
static bool process_mongodb_command(int client_socket, int32_t request_id, bson_t *command_doc, char **pending_update_collection_name);


// FIX: The stored document now includes the length of the BSON data.
// This is critical for handling binary data correctly.
typedef struct {
    char* id;
    char* data;         // The raw BSON data
    size_t data_len;    // The length of the raw BSON data
    time_t created;
    time_t updated;
} stored_document_t;

typedef struct {
    char* collection_name;
    stored_document_t* documents;
    int document_count;
    int capacity;
} collection_t;

// Forward declaration for duplicate content detection
static bool has_duplicate_content(collection_t* collection, const uint8_t* bson_data, size_t bson_size);

typedef struct {
    collection_t* collections;
    int collection_count;
    int capacity;
    pthread_mutex_t mutex;
} persistent_storage_t;

static persistent_storage_t* storage = NULL;
static const char* STORAGE_DIR = "./mongodb_data";

// Global atomic counters for ID generation
static pthread_mutex_t id_generation_mutex = PTHREAD_MUTEX_INITIALIZER;
static uint64_t global_document_counter = 0;
static uint64_t global_timestamp_base = 0;

// Future: Document-level locking for transaction isolation
typedef struct document_lock {
    char* document_id;
    pthread_mutex_t mutex;
    int ref_count;
    struct document_lock* next;
} document_lock_t;

static document_lock_t* document_locks = NULL;
static pthread_mutex_t document_locks_mutex = PTHREAD_MUTEX_INITIALIZER;

// Forward declaration after typedef
static void load_collection_from_storage_direct(collection_t* collection);

/**
 * @brief Generate a truly atomic, unique document ID
 * This function ensures no duplicate IDs can be generated even under high concurrency
 */
static char* generate_atomic_document_id() {
    pthread_mutex_lock(&id_generation_mutex);
    
    // Get current timestamp
    time_t current_time = time(NULL);
    
    // Initialize timestamp base on first call
    if (global_timestamp_base == 0) {
        global_timestamp_base = current_time;
    }
    
    // Generate unique ID: timestamp_offset + global_counter + process_id
    uint64_t timestamp_offset = current_time - global_timestamp_base;
    uint64_t unique_id = (timestamp_offset << 32) | (++global_document_counter);
    
    char* id_str = malloc(32);
    if (id_str) {
        snprintf(id_str, 32, "doc_%016llx_%d", unique_id, getpid());
    }
    
    pthread_mutex_unlock(&id_generation_mutex);
    
    return id_str;
}

// Document locking functions - implemented to fix race conditions
static document_lock_t* acquire_document_lock(const char* document_id) {
    if (!document_id) return NULL;
    
    pthread_mutex_lock(&document_locks_mutex);
    
    // Look for existing lock
    document_lock_t* lock = document_locks;
    while (lock) {
        if (strcmp(lock->document_id, document_id) == 0) {
            lock->ref_count++;
            pthread_mutex_unlock(&document_locks_mutex);
            pthread_mutex_lock(&lock->mutex);
            return lock;
        }
        lock = lock->next;
    }
    
    // Create new lock
    lock = malloc(sizeof(document_lock_t));
    if (lock) {
        lock->document_id = strdup(document_id);
        pthread_mutex_init(&lock->mutex, NULL);
        lock->ref_count = 1;
        lock->next = document_locks;
        document_locks = lock;
        
        pthread_mutex_unlock(&document_locks_mutex);
        pthread_mutex_lock(&lock->mutex);
        return lock;
    }
    
    pthread_mutex_unlock(&document_locks_mutex);
    return NULL;
}

static void release_document_lock(document_lock_t* lock) {
    if (!lock) return;
    
    pthread_mutex_unlock(&lock->mutex);
    
    pthread_mutex_lock(&document_locks_mutex);
    lock->ref_count--;
    
    if (lock->ref_count <= 0) {
        // Remove lock from list
        if (document_locks == lock) {
            document_locks = lock->next;
        } else {
            document_lock_t* prev = document_locks;
            while (prev && prev->next != lock) {
                prev = prev->next;
            }
            if (prev) {
                prev->next = lock->next;
            }
        }
        
        // Cleanup
        pthread_mutex_destroy(&lock->mutex);
        free(lock->document_id);
        free(lock);
    }
    
    pthread_mutex_unlock(&document_locks_mutex);
}

// Initialize persistent storage
void init_persistent_storage() {
    if (!storage) {
        storage = malloc(sizeof(persistent_storage_t));
        storage->collections = NULL;
        storage->collection_count = 0;
        storage->capacity = 0;
        pthread_mutex_init(&storage->mutex, NULL);
        
        // Create storage directory if it doesn't exist
        mkdir(STORAGE_DIR, 0755);
    }
}

// --- SECURE PATH AND NAME VALIDATION ---

/**
 * @brief Validates a collection name to prevent path traversal.
 * @param name The collection name to validate.
 * @return True if the name is safe, false otherwise.
 */
static bool is_valid_collection_name(const char* name) {
    if (!name || name[0] == '\0') {
        return false; // Cannot be null or empty
    }
    // Disallow '.' and '/' to prevent path traversal (e.g., "../" or "/etc")
    for (int i = 0; name[i] != '\0'; i++) {
        if (name[i] == '.' || name[i] == '/') {
            return false;
        }
    }
    return true;
}

/**
 * @brief Safely gets the directory path for a collection.
 * @param collection_name The name of the collection.
 * @return A dynamically allocated string with the path, or NULL if the name is invalid.
 */
static char* get_collection_path(const char* collection_name) {
    if (!is_valid_collection_name(collection_name)) {
        fprintf(stderr, "ERROR: Invalid collection name attempted: %s\n", collection_name);
        return NULL;
    }
    // Path format: ./mongodb_data/collection_name/
    char* path = malloc(strlen(STORAGE_DIR) + 1 + strlen(collection_name) + 1 + 1);
    if (!path) return NULL;
    sprintf(path, "%s/%s/", STORAGE_DIR, collection_name);
    return path;
}


// --- ROBUST BINARY-SAFE PERSISTENCE ---

/**
 * @brief Saves a single BSON document to its own .bson file.
 * @return True on success, false on failure.
 */
static bool save_document_to_file(const char* collection_name, stored_document_t* doc) {
    char* collection_path = get_collection_path(collection_name);
    if (!collection_path) return false;

    // Create the collection directory if it doesn't exist
    mkdir(collection_path, 0755);

    // File path: e.g., ./mongodb_data/users/1_12345.bson
    char* file_path = malloc(strlen(collection_path) + strlen(doc->id) + 6);
    if (!file_path) {
        free(collection_path);
        return false;
    }
    sprintf(file_path, "%s%s.bson", collection_path, doc->id);

    FILE* file = fopen(file_path, "wb"); // "wb" for writing binary data
    if (!file) {
        perror("fopen for writing failed");
        free(collection_path);
        free(file_path);
        return false;
    }

    // Write the raw binary data directly. This is safe for data with null bytes.
    fwrite(doc->data, 1, doc->data_len, file);

    fclose(file);
    free(collection_path);
    free(file_path);
    return true;
}


// Find or create a collection in memory
static collection_t* get_collection(const char* name) {
    if (!storage) return NULL;
    
    pthread_mutex_lock(&storage->mutex);
    
    for (int i = 0; i < storage->collection_count; i++) {
        if (strcmp(storage->collections[i].collection_name, name) == 0) {
            pthread_mutex_unlock(&storage->mutex);
            return &storage->collections[i];
        }
    }
    
    if (storage->collection_count >= storage->capacity) {
        int new_capacity = storage->capacity == 0 ? 10 : storage->capacity * 2;
        storage->collections = realloc(storage->collections, new_capacity * sizeof(collection_t));
        storage->capacity = new_capacity;
    }
    
    int idx = storage->collection_count++;
    storage->collections[idx].collection_name = strdup(name);
    storage->collections[idx].documents = NULL;
    storage->collections[idx].document_count = 0;
    storage->collections[idx].capacity = 0;
    printf("-> DEBUG: Created new collection '%s'. Initial document_count: %d, capacity: %d\n", name, storage->collections[idx].document_count, storage->collections[idx].capacity);
    
    pthread_mutex_unlock(&storage->mutex);
    
    return &storage->collections[idx];
}


/**
 * @brief Stores a BSON document in memory and persists it to a file.
 */
static char* store_bson_document(const char* collection_name, const uint8_t* bson_data, size_t bson_size) {
    printf("-> DEBUG: store_bson_document called for collection: %s, size: %zu\n", collection_name, bson_size);
    
    if (!is_valid_collection_name(collection_name)) {
        printf("-> DEBUG: Invalid collection name: %s\n", collection_name);
        return NULL;
    }

    // We need to handle the mutex locking manually to avoid deadlock
    if (!storage) {
        printf("-> DEBUG: Storage not initialized\n");
        return NULL;
    }
    
    // Use a shorter critical section for better concurrency
    pthread_mutex_lock(&storage->mutex);
    
    // Find or create collection (inline to avoid double locking)
    collection_t* collection = NULL;
    for (int i = 0; i < storage->collection_count; i++) {
        if (strcmp(storage->collections[i].collection_name, collection_name) == 0) {
            collection = &storage->collections[i];
            break;
        }
    }
    
    // Create collection if not found
    if (!collection) {
        if (storage->collection_count >= storage->capacity) {
            int new_capacity = storage->capacity == 0 ? 10 : storage->capacity * 2;
            storage->collections = realloc(storage->collections, new_capacity * sizeof(collection_t));
            storage->capacity = new_capacity;
        }
        
        int idx = storage->collection_count++;
        storage->collections[idx].collection_name = strdup(collection_name);
        storage->collections[idx].documents = NULL;
        storage->collections[idx].document_count = 0;
        storage->collections[idx].capacity = 0;

        collection = &storage->collections[idx];
        printf("-> DEBUG: Created new collection '%s'. Initial document_count: %d, capacity: %d\n", collection_name, collection->document_count, collection->capacity);
    }
    
    if (collection->document_count >= collection->capacity) {
        int new_capacity = collection->capacity == 0 ? 10 : collection->capacity * 2;
        collection->documents = realloc(collection->documents, new_capacity * sizeof(stored_document_t));
        collection->capacity = new_capacity;
    }
    
    printf("-> DEBUG: Before insert: collection '%s' document_count: %d, capacity: %d\n", collection_name, collection->document_count, collection->capacity);
    
    // PHASE 1: Check for duplicate content while holding the lock
    if (has_duplicate_content(collection, bson_data, bson_size)) {
        printf("-> DEBUG: Duplicate content detected in Phase 1, rejecting insert\n");
        pthread_mutex_unlock(&storage->mutex);
        return NULL;
    }
    
    // PHASE 2: Insert the document
    int idx = collection->document_count++;
    
    // Extract _id from BSON document or generate one if not present
    bson_t* doc = bson_new_from_data(bson_data, bson_size);
    if (doc) {
        bson_iter_t id_iter;
        if (bson_iter_init_find(&id_iter, doc, "_id")) {
            // Use the _id from the document
            bson_type_t id_type = bson_iter_type(&id_iter);
            
            if (id_type == BSON_TYPE_OID) {
                // Handle ObjectId - convert to hex string
                const bson_oid_t* oid = bson_iter_oid(&id_iter);
                collection->documents[idx].id = malloc(25);
                bson_oid_to_string(oid, collection->documents[idx].id);
            } else if (id_type == BSON_TYPE_UTF8) {
                // Handle string _id
                const char* id_str = bson_iter_utf8(&id_iter, NULL);
                collection->documents[idx].id = strdup(id_str);
            } else {
                // For other types, generate atomic ID
                collection->documents[idx].id = generate_atomic_document_id();
            }
        } else {
            // No _id field found, generate atomic ID
            collection->documents[idx].id = generate_atomic_document_id();
        }
        bson_destroy(doc);
    } else {
        // Failed to parse BSON, generate atomic ID
        collection->documents[idx].id = generate_atomic_document_id();
    }
    
    collection->documents[idx].data = malloc(bson_size);
    memcpy(collection->documents[idx].data, bson_data, bson_size);
    collection->documents[idx].data_len = bson_size;
    collection->documents[idx].created = time(NULL);
    collection->documents[idx].updated = time(NULL);
    
    // PHASE 3: Final verification - ensure no duplicates were inserted by other threads
    // This is a safety check for the extremely rare case where multiple threads
    // passed Phase 1 simultaneously
    bool final_duplicate_found = false;
    for (int i = 0; i < idx; i++) {
        if (collection->documents[i].data_len == bson_size) {
            // Quick size check first
            if (memcmp(collection->documents[i].data, bson_data, bson_size) == 0) {
                printf("-> DEBUG: FINAL VERIFICATION: Duplicate content found after insertion! Removing inserted document\n");
                final_duplicate_found = true;
                
                // Clean up the inserted document
                free(collection->documents[idx].id);
                free(collection->documents[idx].data);
                collection->document_count--; // Rollback the count
                break;
            }
        }
    }
    
    if (final_duplicate_found) {
        printf("-> DEBUG: Insert rejected due to final duplicate verification\n");
        pthread_mutex_unlock(&storage->mutex);
        return NULL;
    }
    
    printf("-> DEBUG: Document inserted successfully with ID: %s\n", collection->documents[idx].id);
    
    // Save document to file
    printf("-> DEBUG: About to call save_document_to_file\n");
    fflush(stdout);
    bool save_result = save_document_to_file(collection->collection_name, &collection->documents[idx]);
    printf("-> DEBUG: Document save result: %s\n", save_result ? "SUCCESS" : "FAILED");
    fflush(stdout);
    
    pthread_mutex_unlock(&storage->mutex);
    return strdup(collection->documents[idx].id);
}


/**
 * @brief Finds all documents in a collection and returns them as a BSON document.
 * @return A new bson_t* which the caller must destroy.
 */
static bson_t* find_all_documents(const char* collection_name) {
    collection_t* collection = get_collection(collection_name);
    if (!collection) return NULL;

    bson_t *reply = bson_new();
    bson_t cursor, firstBatch_array;

    BSON_APPEND_DOUBLE(reply, "ok", 1.0);
    BSON_APPEND_DOCUMENT_BEGIN(reply, "cursor", &cursor);
    BSON_APPEND_ARRAY_BEGIN(&cursor, "firstBatch", &firstBatch_array);

    pthread_mutex_lock(&storage->mutex);

    char index_str[16];
    uint32_t i_str = 0;
    for (int i = 0; i < collection->document_count; i++) {
        bson_t *doc_bson = bson_new_from_data(
            (const uint8_t*)collection->documents[i].data,
            collection->documents[i].data_len
        );

        if (doc_bson) {
            sprintf(index_str, "%d", i_str++);
            BSON_APPEND_DOCUMENT(&firstBatch_array, index_str, doc_bson);
            bson_destroy(doc_bson);
        }
    }

    pthread_mutex_unlock(&storage->mutex);

    bson_append_array_end(&cursor, &firstBatch_array);
    bson_append_document_end(reply, &cursor);

    return reply;
}

// --- NEW ---
/**
 * @brief Deletes all documents from a collection (in-memory and from disk).
 * @param collection_name The name of the collection to clear.
 * @return The number of documents deleted.
 */
/**
 * @brief Simple BSON field matching for deleteOne queries
 * @param doc_bson The BSON document to check
 * @param query_bson The query BSON to match against
 * @return true if the document matches the query, false otherwise
 */
static bool matches_query(bson_t* doc_bson, bson_t* query_bson) {
    if (!doc_bson || !query_bson) return false;
    
    bson_iter_t query_iter;
    if (!bson_iter_init(&query_iter, query_bson)) {
        return false;
    }
    
    // If query is empty {}, match all documents
    if (!bson_iter_next(&query_iter)) {
        return true;
    }
    
    // Reset iterator
    bson_iter_init(&query_iter, query_bson);
    
    while (bson_iter_next(&query_iter)) {
        const char* query_key = bson_iter_key(&query_iter);
        bson_type_t query_type = bson_iter_type(&query_iter);
        
        printf("-> DEBUG: Matching field '%s' with query_type: %d\n", query_key, query_type);
        
        bson_iter_t doc_iter;
        if (!bson_iter_init_find(&doc_iter, doc_bson, query_key)) {
            // Key not found in document
            printf("-> DEBUG: Field '%s' not found in document\n", query_key);
            return false;
        }
        
        bson_type_t doc_type = bson_iter_type(&doc_iter);
        printf("-> DEBUG: Found field '%s' in document with doc_type: %d\n", query_key, doc_type);
        
        // Check if query value is a document (contains operators like $gte, $gt, etc.)
        if (query_type == BSON_TYPE_DOCUMENT) {
            // Handle query operators like $gte, $gt, $lt, $lte, etc.
            bson_iter_t op_iter;
            const uint8_t* op_data;
            uint32_t op_len;
            bson_iter_document(&query_iter, &op_len, &op_data);
            bson_t* op_doc = bson_new_from_data(op_data, op_len);
            
            if (op_doc && bson_iter_init(&op_iter, op_doc)) {
                bool field_matches = true;
                bson_type_t doc_type = bson_iter_type(&doc_iter);
                
                while (bson_iter_next(&op_iter) && field_matches) {
                    const char* op_name = bson_iter_key(&op_iter);
                    bson_type_t op_type = bson_iter_type(&op_iter);
                    
                    if (strcmp(op_name, "$gte") == 0) {
                        // Greater than or equal
                        if (doc_type == BSON_TYPE_INT32 && op_type == BSON_TYPE_INT32) {
                            int32_t doc_val = bson_iter_int32(&doc_iter);
                            int32_t op_val = bson_iter_int32(&op_iter);
                            if (doc_val < op_val) field_matches = false;
                        } else if (doc_type == BSON_TYPE_DOUBLE && op_type == BSON_TYPE_DOUBLE) {
                            double doc_val = bson_iter_double(&doc_iter);
                            double op_val = bson_iter_double(&op_iter);
                            if (doc_val < op_val) field_matches = false;
                        } else {
                            field_matches = false;
                        }
                    } else if (strcmp(op_name, "$gt") == 0) {
                        // Greater than
                        if (doc_type == BSON_TYPE_INT32 && op_type == BSON_TYPE_INT32) {
                            int32_t doc_val = bson_iter_int32(&doc_iter);
                            int32_t op_val = bson_iter_int32(&op_iter);
                            if (doc_val <= op_val) field_matches = false;
                        } else if (doc_type == BSON_TYPE_DOUBLE && op_type == BSON_TYPE_DOUBLE) {
                            double doc_val = bson_iter_double(&doc_iter);
                            double op_val = bson_iter_double(&op_iter);
                            if (doc_val <= op_val) field_matches = false;
                        } else {
                            field_matches = false;
                        }
                    } else if (strcmp(op_name, "$lte") == 0) {
                        // Less than or equal
                        if (doc_type == BSON_TYPE_INT32 && op_type == BSON_TYPE_INT32) {
                            int32_t doc_val = bson_iter_int32(&doc_iter);
                            int32_t op_val = bson_iter_int32(&op_iter);
                            if (doc_val > op_val) field_matches = false;
                        } else if (doc_type == BSON_TYPE_DOUBLE && op_type == BSON_TYPE_DOUBLE) {
                            double doc_val = bson_iter_double(&doc_iter);
                            double op_val = bson_iter_double(&op_iter);
                            if (doc_val > op_val) field_matches = false;
                        } else {
                            field_matches = false;
                        }
                    } else if (strcmp(op_name, "$lt") == 0) {
                        // Less than
                        if (doc_type == BSON_TYPE_INT32 && op_type == BSON_TYPE_INT32) {
                            int32_t doc_val = bson_iter_int32(&doc_iter);
                            int32_t op_val = bson_iter_int32(&op_iter);
                            if (doc_val >= op_val) field_matches = false;
                        } else if (doc_type == BSON_TYPE_DOUBLE && op_type == BSON_TYPE_DOUBLE) {
                            double doc_val = bson_iter_double(&doc_iter);
                            double op_val = bson_iter_double(&op_iter);
                            if (doc_val >= op_val) field_matches = false;
                        } else {
                            field_matches = false;
                        }
                    } else if (strcmp(op_name, "$oid") == 0) {
                        // Handle ObjectId operator - MongoDB sends ObjectIds as {"$oid": "hex_string"}
                        bson_type_t doc_type = bson_iter_type(&doc_iter);
                        bson_type_t op_type = bson_iter_type(&op_iter);
                        
                        printf("-> DEBUG: $oid matching - doc_type: %d, op_type: %d\n", doc_type, op_type);
                        
                        if (doc_type == BSON_TYPE_OID && op_type == BSON_TYPE_UTF8) {
                            // Document has ObjectId, query has string - convert ObjectId to string
                            const bson_oid_t* doc_oid = bson_iter_oid(&doc_iter);
                            char doc_oid_str[25];
                            bson_oid_to_string(doc_oid, doc_oid_str);
                            const char* oid_str = bson_iter_utf8(&op_iter, NULL);
                            printf("-> DEBUG: Comparing ObjectId '%s' with '%s'\n", doc_oid_str, oid_str);
                            if (strcmp(doc_oid_str, oid_str) != 0) {
                                field_matches = false;
                            }
                        } else if (doc_type == BSON_TYPE_UTF8 && op_type == BSON_TYPE_UTF8) {
                            // Both are strings
                            const char* doc_str = bson_iter_utf8(&doc_iter, NULL);
                            const char* oid_str = bson_iter_utf8(&op_iter, NULL);
                            printf("-> DEBUG: Comparing string '%s' with '%s'\n", doc_str, oid_str);
                            if (strcmp(doc_str, oid_str) != 0) {
                                field_matches = false;
                            }
                        } else {
                            printf("-> DEBUG: $oid type mismatch - doc_type: %d, op_type: %d\n", doc_type, op_type);
                            field_matches = false;
                        }
                    } else {
                        // Unknown operator
                        field_matches = false;
                    }
                }
                
                bson_destroy(op_doc);
                if (!field_matches) {
                    return false;
                }
            } else {
                if (op_doc) bson_destroy(op_doc);
                return false;
            }
        } else {
            // Direct value comparison (existing logic)
            bson_type_t doc_type = bson_iter_type(&doc_iter);
            if (query_type != doc_type) {
                return false;
            }
            
            // Compare values based on type
            switch (query_type) {
                case BSON_TYPE_UTF8: {
                    const char* query_str = bson_iter_utf8(&query_iter, NULL);
                    const char* doc_str = bson_iter_utf8(&doc_iter, NULL);
                    if (strcmp(query_str, doc_str) != 0) {
                        return false;
                    }
                    break;
                }
                case BSON_TYPE_INT32: {
                    int32_t query_int = bson_iter_int32(&query_iter);
                    int32_t doc_int = bson_iter_int32(&doc_iter);
                    if (query_int != doc_int) {
                        return false;
                    }
                    break;
                }
                case BSON_TYPE_INT64: {
                    int64_t query_int = bson_iter_int64(&query_iter);
                    int64_t doc_int = bson_iter_int64(&doc_iter);
                    if (query_int != doc_int) {
                        return false;
                    }
                    break;
                }
                case BSON_TYPE_DOUBLE: {
                    double query_double = bson_iter_double(&query_iter);
                    double doc_double = bson_iter_double(&doc_iter);
                    if (query_double != doc_double) {
                        return false;
                    }
                    break;
                }
                case BSON_TYPE_BOOL: {
                    bool query_bool = bson_iter_bool(&query_iter);
                    bool doc_bool = bson_iter_bool(&doc_iter);
                    if (query_bool != doc_bool) {
                        return false;
                    }
                    break;
                }
                case BSON_TYPE_OID: {
                    // Handle ObjectId comparison
                    const bson_oid_t* query_oid = bson_iter_oid(&query_iter);
                    const bson_oid_t* doc_oid = bson_iter_oid(&doc_iter);
                    printf("-> DEBUG: Comparing ObjectIds directly\n");
                    if (!bson_oid_equal(query_oid, doc_oid)) {
                        printf("-> DEBUG: ObjectIds do not match\n");
                        return false;
                    } else {
                        printf("-> DEBUG: ObjectIds match!\n");
                    }
                    break;
                }
                default:
                    // For other types, assume no match for simplicity
                    printf("-> DEBUG: Unsupported type for comparison: %d\n", query_type);
                    return false;
            }
        }
    }
    
    return true;
}

/**
 * @brief Deletes the first document that matches the query from a collection
 * @param collection_name The name of the collection
 * @param query_bson The BSON query document for matching
 * @return The number of documents deleted (0 or 1)
 */
static int handle_delete_one_command(const char* collection_name, bson_t* query_bson) {
    if (!is_valid_collection_name(collection_name)) {
        return 0;
    }

    collection_t* collection = get_collection(collection_name);
    if (!collection) return 0;

    printf("-> DEBUG: handle_delete_one_command for collection: %s, document_count: %d\n", collection_name, collection->document_count);

    pthread_mutex_lock(&storage->mutex);

    char* collection_path = get_collection_path(collection_name);
    if (!collection_path) {
        pthread_mutex_unlock(&storage->mutex);
        return 0;
    }

    int deleted_count = 0;
    
    // Search for the first matching document
    for (int i = 0; i < collection->document_count; i++) {
        bson_t* doc_bson = bson_new_from_data(
            (const uint8_t*)collection->documents[i].data,
            collection->documents[i].data_len
        );
        
        if (doc_bson && matches_query(doc_bson, query_bson)) {
            printf("-> Found matching document at index %d, deleting...\n", i);
            
            // Delete the file
            char file_path[1024];
            sprintf(file_path, "%s%s.bson", collection_path, collection->documents[i].id);
            remove(file_path);
            
            // Free the document data
            free(collection->documents[i].id);
            free(collection->documents[i].data);
            
            // Shift remaining documents down
            for (int j = i; j < collection->document_count - 1; j++) {
                collection->documents[j] = collection->documents[j + 1];
            }
            
            collection->document_count--;
            deleted_count = 1;
            
            bson_destroy(doc_bson);
            break; // Only delete the first match
        }
        
        if (doc_bson) {
            bson_destroy(doc_bson);
        }
    }
    
    free(collection_path);
    pthread_mutex_unlock(&storage->mutex);

    return deleted_count;
}

static int handle_delete_command(const char* collection_name) {
    if (!is_valid_collection_name(collection_name)) {
        return 0;
    }

    collection_t* collection = get_collection(collection_name);
    if (!collection) return 0;

    pthread_mutex_lock(&storage->mutex);

    char* collection_path = get_collection_path(collection_name);
    if (!collection_path) {
        pthread_mutex_unlock(&storage->mutex);
        return 0;
    }

    int deleted_count = 0;
    DIR *d = opendir(collection_path);
    if (d) {
        struct dirent *dir;
        while ((dir = readdir(d)) != NULL) {
            if (strstr(dir->d_name, ".bson")) {
                char file_path[1024];
                sprintf(file_path, "%s%s", collection_path, dir->d_name);
                remove(file_path);
                deleted_count++;
            }
        }
        closedir(d);
    }

    // Reset collection state
    for(int j=0; j<collection->document_count; j++) {
        free(collection->documents[j].id);
        free(collection->documents[j].data);
    }
    free(collection->documents);
    collection->documents = NULL;
    collection->document_count = 0;
    collection->capacity = 0;
    
    free(collection_path);
    pthread_mutex_unlock(&storage->mutex);

    return deleted_count;
}


// --- Server and Network Code ---

mongodb_server_t* mongodb_server_create(database_t *db) {
    if (!db) return NULL;
    mongodb_server_t *server = malloc(sizeof(mongodb_server_t));
    if (!server) return NULL;
    server->database = db;
    server->running = false;
    server->server_socket = -1;
    pthread_mutex_init(&server->db_mutex, NULL);
    return server;
}

int mongodb_server_start(mongodb_server_t *server, int port) {
    if (!server) return -1;
    
    setup_signal_handlers();
    init_persistent_storage();
    
    if (restore_from_checkpoint()) {
        printf("Restored from checkpoint.\n");
    }
    
    pthread_t checkpoint_thread;
    pthread_create(&checkpoint_thread, NULL, periodic_checkpoint, NULL);
    
    server->server_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (server->server_socket < 0) return -1;
    
    int opt = 1;
    setsockopt(server->server_socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    
    memset(&server->server_addr, 0, sizeof(server->server_addr));
    server->server_addr.sin_family = AF_INET;
    server->server_addr.sin_addr.s_addr = INADDR_ANY;
    server->server_addr.sin_port = htons(port);
    
    if (bind(server->server_socket, (struct sockaddr*)&server->server_addr, sizeof(server->server_addr)) < 0) {
        close(server->server_socket);
        return -1;
    }
    
    if (listen(server->server_socket, 10) < 0) {
        close(server->server_socket);
        return -1;
    }
    
    server->running = true;
    if (pthread_create(&server->server_thread, NULL, mongodb_server_main_loop, server) != 0) {
        server->running = false;
        close(server->server_socket);
        return -1;
    }
    
    return 0;
}

void mongodb_server_stop(mongodb_server_t *server) {
    if (!server) return;
    server->running = false;
    if (server->server_socket >= 0) {
        shutdown(server->server_socket, SHUT_RDWR);
        close(server->server_socket);
        server->server_socket = -1;
    }
    if (server->server_thread) {
        pthread_join(server->server_thread, NULL);
    }
}

void mongodb_server_destroy(mongodb_server_t *server) {
    if (!server) return;
    mongodb_server_stop(server);
    pthread_mutex_destroy(&server->db_mutex);
    free(server);
}

void* mongodb_server_main_loop(void *arg) {
    mongodb_server_t *server = (mongodb_server_t*)arg;
    while (server->running) {
        int client_socket = accept(server->server_socket, NULL, NULL);
        if (client_socket < 0) continue;
        
        int *client_ptr = malloc(sizeof(int));
        *client_ptr = client_socket;
        
        pthread_t client_thread;
        if (pthread_create(&client_thread, NULL, mongodb_client_handler, client_ptr) != 0) {
            free(client_ptr);
            close(client_socket);
        } else {
            pthread_detach(client_thread);
        }
    }
    return NULL;
}


// --- MODIFIED --- CLIENT HANDLER WITH DELETE LOGIC
static void send_op_reply(int client_socket, int32_t request_id, int32_t response_to, bson_t *doc) {
    uint32_t doc_len = doc->len;
    uint32_t total_len = MONGODB_HEADER_SIZE + 4 + 8 + 4 + 4 + doc_len;
    uint8_t *buffer = malloc(total_len);
    if (!buffer) return;

    // Header
    *(int32_t*)(buffer + 0) = total_len;
    *(int32_t*)(buffer + 4) = request_id;
    *(int32_t*)(buffer + 8) = response_to;
    *(int32_t*)(buffer + 12) = 1; // OP_REPLY

    // Body
    *(int32_t*)(buffer + 16) = 0; // responseFlags
    *(int64_t*)(buffer + 20) = 0; // cursorID
    *(int32_t*)(buffer + 28) = 0; // startingFrom
    *(int32_t*)(buffer + 32) = 1; // numberReturned
    memcpy(buffer + 36, bson_get_data(doc), doc_len);

    if (send(client_socket, buffer, total_len, 0) < 0) {
        perror("Send reply failed");
    }

    free(buffer);
}

static void handle_op_query(int client_socket, const uint8_t* content_buffer, int32_t content_length, int32_t request_id) {
    int offset = 4; // skip flags

    // Read collection name
    const char* collection_name = (const char*)(content_buffer + offset);
    offset += strlen(collection_name) + 1;

    // Skip numberToSkip and numberToReturn
    offset += 8;

    // Query document
    bson_t *query_doc = bson_new_from_data(content_buffer + offset, content_length - offset);
    if (!query_doc) {
        return;
    }

    bson_iter_t iter;
    if (bson_iter_init(&iter, query_doc)) {
        if (bson_iter_find(&iter, "ismaster") || bson_iter_find(&iter, "isMaster")) {
            printf("-> Received isMaster command (via OP_QUERY)\n");
            bson_t *reply = BCON_NEW(
                "ismaster", BCON_BOOL(true),
                "maxBsonObjectSize", BCON_INT32(16777216),
                "maxMessageSizeBytes", BCON_INT32(48000000),
                "maxWriteBatchSize", BCON_INT32(100000),
                "ok", BCON_DOUBLE(1.0),
                "minWireVersion", BCON_INT32(0),
                "maxWireVersion", BCON_INT32(13)
            );
            send_op_reply(client_socket, rand(), request_id, reply);
            bson_destroy(reply);
        } else if (bson_iter_find(&iter, "delete")) {
            const char* coll_name = bson_iter_utf8(&iter, NULL);
            printf("-> Received delete command (via OP_QUERY) for collection %s\n", coll_name);
            int deleted_count = handle_delete_command(coll_name);
            bson_t *reply = BCON_NEW("n", BCON_INT32(deleted_count), "ok", BCON_DOUBLE(1.0));
            send_op_reply(client_socket, rand(), request_id, reply);
            bson_destroy(reply);
        } else if (bson_iter_find(&iter, "listDatabases")) {
            printf("-> Received listDatabases command (via OP_QUERY)\n");
            
            // Create reply with database information
            bson_t *reply = bson_new();
            
            // Create databases array
            bson_t databases_array;
            bson_append_array_begin(reply, "databases", -1, &databases_array);
            
            // Scan the storage directory for databases
            DIR *dir = opendir(STORAGE_DIR);
            if (dir) {
                struct dirent *entry;
                int db_index = 0;
                int64_t total_size = 0;
                
                while ((entry = readdir(dir)) != NULL) {
                    // Skip . and .. directories
                    if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
                        continue;
                    }
                    
                    // Check if it's a directory (potential database)
                    char db_path[512];
                    snprintf(db_path, sizeof(db_path), "%s/%s", STORAGE_DIR, entry->d_name);
                    
                    struct stat st;
                    if (stat(db_path, &st) == 0 && S_ISDIR(st.st_mode)) {
                        // Calculate database size
                        int64_t db_size = 0;
                        DIR *db_dir = opendir(db_path);
                        if (db_dir) {
                            struct dirent *db_entry;
                            while ((db_entry = readdir(db_dir)) != NULL) {
                                if (strcmp(db_entry->d_name, ".") == 0 || strcmp(db_entry->d_name, "..") == 0) {
                                    continue;
                                }
                                
                                char file_path[512];
                                snprintf(file_path, sizeof(file_path), "%s/%s", db_path, db_entry->d_name);
                                
                                struct stat file_st;
                                if (stat(file_path, &file_st) == 0) {
                                    db_size += file_st.st_size;
                                }
                            }
                            closedir(db_dir);
                        }
                        
                        // Add database to array
                        bson_t db_doc;
                        char index_str[16];
                        sprintf(index_str, "%d", db_index);
                        
                        bson_append_document_begin(&databases_array, index_str, -1, &db_doc);
                        bson_append_utf8(&db_doc, "name", -1, entry->d_name, -1);
                        bson_append_int64(&db_doc, "sizeOnDisk", -1, db_size);
                        bson_append_bool(&db_doc, "empty", -1, (db_size == 0));
                        bson_append_document_end(&databases_array, &db_doc);
                        
                        total_size += db_size;
                        db_index++;
                    }
                }
                closedir(dir);
                
                bson_append_int64(reply, "totalSize", -1, total_size);
                bson_append_int32(reply, "totalSizeMb", -1, (int32_t)(total_size / (1024 * 1024)));
            }
            
            bson_append_array_end(reply, &databases_array);
            bson_append_double(reply, "ok", -1, 1.0);
            
            // Ensure the BSON document is properly finalized
            if (!bson_validate(reply, BSON_VALIDATE_NONE, NULL)) {
                printf("❌ ERROR: Invalid BSON document created for listDatabases (OP_QUERY)\n");
                bson_destroy(reply);
                return;
            }
            
            printf("-> DEBUG: Sending listDatabases response (OP_QUERY)\n");
            send_op_reply(client_socket, rand(), request_id, reply);
            bson_destroy(reply);
        } else if (bson_iter_find(&iter, "listCollections")) {
            printf("-> Received listCollections command (via OP_QUERY)\n");
            
            // Get database name from the query
            const char* db_name = NULL;
            bson_iter_t db_iter;
            if (bson_iter_init(&db_iter, query_doc) && bson_iter_find(&db_iter, "$db")) {
                db_name = bson_iter_utf8(&db_iter, NULL);
            }
            
            if (!db_name) {
                // Default to test database if none specified
                db_name = "test";
            }
            
            // Create reply with collection information
            bson_t *reply = bson_new();
            
            // Create cursor object
            bson_t cursor;
            bson_append_document_begin(reply, "cursor", -1, &cursor);
            
            // Create firstBatch array
            bson_t first_batch;
            bson_append_array_begin(&cursor, "firstBatch", -1, &first_batch);
            
            // Scan the database directory for collections
            char db_path[512];
            snprintf(db_path, sizeof(db_path), "%s/%s", STORAGE_DIR, db_name);
            
            DIR *dir = opendir(db_path);
            if (dir) {
                struct dirent *entry;
                int coll_index = 0;
                
                while ((entry = readdir(dir)) != NULL) {
                    // Skip . and .. directories
                    if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
                        continue;
                    }
                    
                    // Check if it's a directory (potential collection)
                    char coll_path[512];
                    snprintf(coll_path, sizeof(coll_path), "%s/%s", db_path, entry->d_name);
                    
                    struct stat st;
                    if (stat(coll_path, &st) == 0 && S_ISDIR(st.st_mode)) {
                        // Add collection to array
                        bson_t coll_doc;
                        char index_str[16];
                        sprintf(index_str, "%d", coll_index);
                        
                        bson_append_document_begin(&first_batch, index_str, -1, &coll_doc);
                        bson_append_utf8(&coll_doc, "name", -1, entry->d_name, -1);
                        bson_append_utf8(&coll_doc, "type", -1, "collection", -1);
                        
                        // Try to get collection stats
                        char bson_dir[512];
                        snprintf(bson_dir, sizeof(bson_dir), "%s/%s", db_path, entry->d_name);
                        
                        DIR *bson_dir_ptr = opendir(bson_dir);
                        if (bson_dir_ptr) {
                            int doc_count = 0;
                            int64_t total_size = 0;
                            
                            struct dirent *bson_entry;
                            while ((bson_entry = readdir(bson_dir_ptr)) != NULL) {
                                if (strstr(bson_entry->d_name, ".bson") != NULL) {
                                    doc_count++;
                                    
                                    char bson_file[512];
                                    snprintf(bson_file, sizeof(bson_file), "%s/%s", bson_dir, bson_entry->d_name);
                                    
                                    struct stat bson_st;
                                    if (stat(bson_file, &bson_st) == 0) {
                                        total_size += bson_st.st_size;
                                    }
                                }
                            }
                            closedir(bson_dir_ptr);
                            
                            bson_append_int32(&coll_doc, "count", -1, doc_count);
                            bson_append_int64(&coll_doc, "size", -1, total_size);
                        }
                        
                        bson_append_document_end(&first_batch, &coll_doc);
                        coll_index++;
                    }
                }
                closedir(dir);
            }
            
            bson_append_array_end(&cursor, &first_batch);
            bson_append_int64(&cursor, "id", -1, 0); // No cursor ID needed for listCollections
            bson_append_utf8(&cursor, "ns", -1, db_name, -1);
            bson_append_document_end(reply, &cursor);
            
            bson_append_double(reply, "ok", -1, 1.0);
            
            // Ensure the BSON document is properly finalized
            if (!bson_validate(reply, BSON_VALIDATE_NONE, NULL)) {
                printf("❌ ERROR: Invalid BSON document created for listCollections (OP_QUERY)\n");
                bson_destroy(reply);
                return;
            }
            
            printf("-> DEBUG: Sending listCollections response (OP_QUERY)\n");
            send_op_reply(client_socket, rand(), request_id, reply);
            bson_destroy(reply);
        }
    }

    bson_destroy(query_doc);
}

void* mongodb_client_handler(void *arg) {
    printf("🔌 DEBUG: Client handler started\n");
    fflush(stdout);
    int client_socket = *(int*)arg;
    free(arg);
    printf("🔌 DEBUG: Client socket: %d\n", client_socket);
    fflush(stdout);

    while (true) {
        uint8_t header_buffer[MONGODB_HEADER_SIZE];
        ssize_t received = recv(client_socket, header_buffer, MONGODB_HEADER_SIZE, 0);

        if (received <= 0) {
            printf("🔌 DEBUG: Client disconnected or error\n");
            fflush(stdout);
            break; // Exit loop on disconnect or error
        }

        if (received == MONGODB_HEADER_SIZE) {
            int32_t message_length = *(int32_t*)(header_buffer + 0);
            int32_t request_id = *(int32_t*)(header_buffer + 4);
            int32_t op_code = *(int32_t*)(header_buffer + 12);

            printf("🔍 DEBUG: Received header: len=%d, reqId=%d, op=%d\n", message_length, request_id, op_code);
            fflush(stdout);

            int32_t content_length = message_length - MONGODB_HEADER_SIZE;
            if (content_length > 0) {
                uint8_t *content_buffer = malloc(content_length);
                if (!content_buffer) {
                    // Out of memory, can't continue with this client
                    break;
                }

                ssize_t content_received = recv(client_socket, content_buffer, content_length, 0);
                if (content_received != content_length) {
                    free(content_buffer);
                    // Error receiving content, disconnect client
                    break;
                }

                if (op_code == 2013) { // OP_MSG
                    if (!parse_op_msg_with_sections(client_socket, request_id, content_buffer, content_length)) {
                        printf("❌ DEBUG: Failed to parse OP_MSG sections\n");
                        fflush(stdout);
                    }
                } else if (op_code == 2004) { // OP_QUERY
                    printf("🔍 DEBUG: OP_QUERY received, content_length=%d\n", content_length);
                    fflush(stdout);
                    handle_op_query(client_socket, content_buffer, content_length, request_id);
                }
                free(content_buffer);
            }
        }
    }

    close(client_socket);
    printf("🔌 DEBUG: Client connection closed\n");
    fflush(stdout);
    return NULL;
}

// --- NEW ---
/**
 * @brief Wraps a BSON document in a MongoDB OP_MSG and sends it as a reply.
 */
static void send_op_msg_reply(int client_socket, int32_t request_id, bson_t *reply_doc) {
    uint32_t doc_len = reply_doc->len;
    uint32_t total_len = MONGODB_HEADER_SIZE + 4 + 1 + doc_len;
    uint8_t *buffer = malloc(total_len);
    if (!buffer) return;

    // Standard MongoDB Wire Protocol Header
    *(int32_t*)(buffer + 0) = total_len;       // messageLength
    *(int32_t*)(buffer + 4) = rand();          // response requestID
    *(int32_t*)(buffer + 8) = request_id;      // responseTo
    *(int32_t*)(buffer + 12) = 2013;           // opCode for OP_MSG

    // OP_MSG Body
    *(int32_t*)(buffer + 16) = 0; // flags
    buffer[20] = 0;              // Section Kind (0 for body)
    memcpy(buffer + 21, bson_get_data(reply_doc), doc_len);

    if (send(client_socket, buffer, total_len, 0) < 0) {
        perror("Send reply failed");
    }

    free(buffer);
}


// --- Crash Recovery and Checkpointing ---

static void setup_signal_handlers(void) {
    struct sigaction sa;
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    atexit(cleanup_on_exit);
}

static void signal_handler(int sig) {
    shutdown_requested = 1;
}

static void log_recovery_event(const char* event) {
    FILE* file = fopen(RECOVERY_LOG_FILE, "a");
    if (file) {
        time_t now = time(NULL);
        char timestamp[20];
        strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", localtime(&now));
        fprintf(file, "[%s] RECOVERY: %s\n", timestamp, event);
        fclose(file);
    }
}

static void create_checkpoint(void) {
    if (time(NULL) - last_checkpoint_time <= CHECKPOINT_INTERVAL) {
        return;
    }
    
    pthread_mutex_lock(&storage->mutex);

    FILE* file = fopen(CHECKPOINT_FILE, "w");
    if (file) {
        fprintf(file, "{\"checkpoint_time\": %ld, \"collections_count\": %d, \"server_status\": \"checkpoint\"}",
                time(NULL),
                storage->collection_count);
        fclose(file);
        log_recovery_event("Checkpoint created successfully");
    }
    
    pthread_mutex_unlock(&storage->mutex);
    
    last_checkpoint_time = time(NULL);
}

static void load_collection_from_storage_direct(collection_t* collection) {
    if (!collection) return;
    
    char* collection_path = get_collection_path(collection->collection_name);
    if (!collection_path) return;

    DIR *d = opendir(collection_path);
    if (!d) {
        free(collection_path);
        return;
    }

    struct dirent *dir;

    while ((dir = readdir(d)) != NULL) {
        if (strstr(dir->d_name, ".bson")) {
            char file_path[1024];
            sprintf(file_path, "%s%s", collection_path, dir->d_name);

            FILE* file = fopen(file_path, "rb");
            if (!file) continue;

            fseek(file, 0, SEEK_END);
            long file_size = ftell(file);
            fseek(file, 0, SEEK_SET);

            if (file_size > 0) {
                printf("  [RECOVERY] Found document: %s (%ld bytes)\n", file_path, file_size);
                
                // Allocate memory for the document data
                char* data = malloc(file_size);
                if (data && fread(data, 1, file_size, file) == file_size) {
                    // Expand collection capacity if needed
                    if (collection->document_count >= collection->capacity) {
                        int new_capacity = collection->capacity == 0 ? 10 : collection->capacity * 2;
                        collection->documents = realloc(collection->documents, new_capacity * sizeof(stored_document_t));
                        collection->capacity = new_capacity;
                    }
                    
                    // Extract document ID from filename (remove .bson extension)
                    char* doc_id = strdup(dir->d_name);
                    char* dot = strrchr(doc_id, '.');
                    if (dot) *dot = '\0';
                    
                    // Add document to collection
                    int idx = collection->document_count++;
                    collection->documents[idx].id = doc_id;
                    collection->documents[idx].data = data;
                    collection->documents[idx].data_len = file_size;
                    collection->documents[idx].created = time(NULL);
                    collection->documents[idx].updated = time(NULL);
                    
                    printf("  [RECOVERY] Loaded document: %s\n", doc_id);
                } else {
                    free(data);
                }
            }
            fclose(file);
        }
    }
    closedir(d);
    free(collection_path);
    
    printf("  [RECOVERY] Loaded %d documents for collection: %s\n", collection->document_count, collection->collection_name);
}

static void load_collection_from_storage(const char* collection_name) {
    // Create collection if it doesn't exist and load documents
    collection_t* collection = get_collection(collection_name);
    if (collection && collection->document_count == 0) {
        load_collection_from_storage_direct(collection);
    }
}

static bool restore_from_checkpoint(void) {
    FILE* file = fopen(CHECKPOINT_FILE, "r");
    if (!file) return false;
    
    char buffer[1024] = {0};
    fread(buffer, 1, sizeof(buffer) - 1, file);
    fclose(file);
    
    if (strstr(buffer, "checkpoint")) {
        log_recovery_event("Checkpoint restoration initiated");
        
        DIR *d = opendir(STORAGE_DIR);
        if (d) {
            struct dirent *dir;
            while ((dir = readdir(d)) != NULL) {
                if (dir->d_type == DT_DIR && strcmp(dir->d_name, ".") != 0 && strcmp(dir->d_name, "..") != 0) {
                    printf("[RECOVERY] Loading collection from directory: %s\n", dir->d_name);
                    load_collection_from_storage(dir->d_name);
                }
            }
            closedir(d);
        }
        log_recovery_event("Collections restored successfully");
        return true;
    }
    return false;
}

static void cleanup_on_exit(void) {
    if (shutdown_requested) {
        log_recovery_event("Graceful shutdown initiated");
        create_checkpoint();
        log_recovery_event("Process terminated normally");
    }
    
    // Clean up document locks to prevent memory leaks
    pthread_mutex_lock(&document_locks_mutex);
    document_lock_t* lock = document_locks;
    while (lock) {
        document_lock_t* next = lock->next;
        pthread_mutex_destroy(&lock->mutex);
        free(lock->document_id);
        free(lock);
        lock = next;
    }
    document_locks = NULL;
    pthread_mutex_unlock(&document_locks_mutex);
}


mongodb_database_t* mongodb_get_database(mongodb_server_t *server, const char *db_name) {
    if (!server || !db_name) {
        return NULL;
    }

    // For simplicity, we'll just create one database instance.
    // In a real application, you would manage multiple databases.
    mongodb_database_t *db = malloc(sizeof(mongodb_database_t));
    if (!db) {
        return NULL;
    }

    strncpy(db->name, db_name, sizeof(db->name) - 1);
    db->name[sizeof(db->name) - 1] = '\0';

    db->collections = NULL;
    db->collection_count = 0;
    db->max_collections = 0;
    db->core_db = server->database;

    return db;
}

mongodb_collection_t* mongodb_get_collection(mongodb_database_t *db, const char *collection_name) {
    if (!db || !collection_name) {
        return NULL;
    }

    // Check if collection already exists
    for (int32_t i = 0; i < db->collection_count; i++) {
        if (strcmp(db->collections[i]->name, collection_name) == 0) {
            return db->collections[i];
        }
    }

    // Create new collection
    mongodb_collection_t *collection = malloc(sizeof(mongodb_collection_t));
    if (!collection) {
        return NULL;
    }

    strncpy(collection->name, collection_name, sizeof(collection->name) - 1);
    collection->name[sizeof(collection->name) - 1] = '\0';

    collection->table = NULL; // This would be linked to the core database table
    collection->documents = NULL;
    collection->document_count = 0;
    collection->max_documents = 0;

    // Add collection to database
    if (db->collection_count >= db->max_collections) {
        db->max_collections = (db->max_collections == 0) ? 1 : db->max_collections * 2;
        mongodb_collection_t **new_collections = realloc(db->collections, db->max_collections * sizeof(mongodb_collection_t*));
        if (!new_collections) {
            free(collection);
            return NULL;
        }
        db->collections = new_collections;
    }

    db->collections[db->collection_count++] = collection;

    return collection;
}

/**
 * @brief Handles update operations on documents
 * @param collection_name The name of the collection
 * @param filter_bson The BSON query document for matching
 * @param update_bson The BSON update document
 * @param upsert Whether to insert if no match found
 * @param multi Whether to update multiple documents (true for updateMany, false for updateOne)
 * @return A struct containing matched_count, modified_count, and upserted_id
 */
typedef struct {
    int matched_count;
    int modified_count;
    char* upserted_id;
} update_result_t;

// Helper function to safely create a copy of a BSON document
static bson_t* safe_bson_copy(bson_t* source) {
    if (!source) return NULL;
    
    bson_t* copy = bson_new();
    if (!copy) return NULL;
    
    bson_iter_t iter;
    if (bson_iter_init(&iter, source)) {
        while (bson_iter_next(&iter)) {
            const char* key = bson_iter_key(&iter);
            const bson_value_t* value = bson_iter_value(&iter);
            bson_append_value(copy, key, -1, value);
        }
    }
    
    return copy;
}

static update_result_t handle_update_command(const char* collection_name, bson_t* filter_bson, bson_t* update_bson, bool upsert, bool multi) {
    update_result_t result = {0, 0, NULL};
    
    if (!is_valid_collection_name(collection_name)) {
        return result;
    }

    collection_t* collection = get_collection(collection_name);
    if (!collection && !upsert) {
        return result;
    }

    printf("-> DEBUG: handle_update_command for collection: %s, upsert: %s, multi: %s\n", 
           collection_name, upsert ? "true" : "false", multi ? "true" : "false");

    // First pass: identify documents to update (without locking)
    typedef struct pending_update {
        char* doc_id;
        int doc_index;
        struct pending_update* next;
    } pending_update_t;
    
    pending_update_t* pending_updates = NULL;
    
    pthread_mutex_lock(&storage->mutex);

    // If collection doesn't exist and upsert is true, create it
    if (!collection && upsert) {
        collection = get_collection(collection_name);
    }

    if (!collection) {
        pthread_mutex_unlock(&storage->mutex);
        return result;
    }

    // Identify matching documents without holding locks
    for (int i = 0; i < collection->document_count; i++) {
        bson_t* doc_bson = bson_new_from_data(
            (const uint8_t*)collection->documents[i].data,
            collection->documents[i].data_len
        );
        
        if (doc_bson && matches_query(doc_bson, filter_bson)) {
            // Add to pending updates list
            pending_update_t* update = malloc(sizeof(pending_update_t));
            update->doc_id = strdup(collection->documents[i].id);
            update->doc_index = i;
            update->next = pending_updates;
            pending_updates = update;
            
            if (!multi) {
                bson_destroy(doc_bson);
                break; // Only update first match if not multi
            }
        }
        
        if (doc_bson) {
            bson_destroy(doc_bson);
        }
    }

    pthread_mutex_unlock(&storage->mutex);

    // Now process updates with document-level locking
    pending_update_t* current_update = pending_updates;
    
    while (current_update) {
        result.matched_count++;
        
        // Acquire document-level lock for transaction isolation
        document_lock_t* doc_lock = acquire_document_lock(current_update->doc_id);
        if (!doc_lock) {
            printf("-> ERROR: Failed to acquire document lock for %s\n", current_update->doc_id);
            current_update = current_update->next;
            continue;
        }
        
        printf("-> Updating document %s with transaction isolation...\n", current_update->doc_id);
        
        // Re-acquire collection lock for the actual update
        pthread_mutex_lock(&storage->mutex);
        
        // Re-find the document (it might have moved due to other operations)
        int doc_index = -1;
        for (int i = 0; i < collection->document_count; i++) {
            if (strcmp(collection->documents[i].id, current_update->doc_id) == 0) {
                doc_index = i;
                break;
            }
        }
        
        if (doc_index >= 0) {
            bson_t* doc_bson = bson_new_from_data(
                (const uint8_t*)collection->documents[doc_index].data,
                collection->documents[doc_index].data_len
            );
            
            if (doc_bson) {
                // Apply update operations to the document
                bson_t* updated_doc = safe_bson_copy(doc_bson);
                bool doc_modified = false;
                
                if (!updated_doc) {
                    printf("-> ERROR: Failed to create document copy for update\n");
                    bson_destroy(doc_bson);
                    continue;
                }
                
                // Parse update operations
                bson_iter_t update_iter;
                if (bson_iter_init(&update_iter, update_bson)) {
                    while (bson_iter_next(&update_iter)) {
                        const char* op_key = bson_iter_key(&update_iter);
                        
                        if (strcmp(op_key, "$set") == 0) {
                            // Handle $set operation
                            bson_iter_t set_iter;
                            if (bson_iter_recurse(&update_iter, &set_iter)) {
                                // Collect all fields to set first, then apply them all at once
                                bson_t* temp_doc = bson_new();
                                bson_iter_t existing_iter;
                                
                                // Copy all existing fields that won't be modified
                                if (bson_iter_init(&existing_iter, updated_doc)) {
                                    while (bson_iter_next(&existing_iter)) {
                                        const char* existing_key = bson_iter_key(&existing_iter);
                                        bool field_will_be_set = false;
                                        
                                        // Check if this field will be set by the $set operation
                                        bson_iter_t check_iter;
                                        if (bson_iter_recurse(&update_iter, &check_iter)) {
                                            while (bson_iter_next(&check_iter)) {
                                                if (strcmp(bson_iter_key(&check_iter), existing_key) == 0) {
                                                    field_will_be_set = true;
                                                    break;
                                                }
                                            }
                                        }
                                        
                                        if (!field_will_be_set) {
                                            const bson_value_t* value = bson_iter_value(&existing_iter);
                                            bson_append_value(temp_doc, existing_key, -1, value);
                                        }
                                    }
                                }
                                
                                // Add all new field values from $set
                                bson_iter_t set_iter_copy;
                                if (bson_iter_recurse(&update_iter, &set_iter_copy)) {
                                    while (bson_iter_next(&set_iter_copy)) {
                                        const char* field_key = bson_iter_key(&set_iter_copy);
                                        const bson_value_t* new_value = bson_iter_value(&set_iter_copy);
                                        bson_append_value(temp_doc, field_key, -1, new_value);
                                    }
                                }
                                
                                // Replace the updated document
                                bson_destroy(updated_doc);
                                updated_doc = temp_doc;
                                doc_modified = true;
                            }
                        } else if (strcmp(op_key, "$inc") == 0) {
                            // Handle $inc operation
                            bson_iter_t inc_iter;
                            if (bson_iter_recurse(&update_iter, &inc_iter)) {
                                // Collect all fields to increment first, then apply them all at once
                                bson_t* temp_doc = bson_new();
                                bson_iter_t existing_iter;
                                
                                // Copy all existing fields that won't be modified
                                if (bson_iter_init(&existing_iter, updated_doc)) {
                                    while (bson_iter_next(&existing_iter)) {
                                        const char* existing_key = bson_iter_key(&existing_iter);
                                        bool field_will_be_inc = false;
                                        
                                        // Check if this field will be incremented
                                        bson_iter_t check_iter;
                                        if (bson_iter_recurse(&update_iter, &check_iter)) {
                                            while (bson_iter_next(&check_iter)) {
                                                if (strcmp(bson_iter_key(&check_iter), existing_key) == 0) {
                                                    field_will_be_inc = true;
                                                    break;
                                                }
                                            }
                                        }
                                        
                                        if (!field_will_be_inc) {
                                            const bson_value_t* value = bson_iter_value(&existing_iter);
                                            bson_append_value(temp_doc, existing_key, -1, value);
                                        }
                                    }
                                }
                                
                                // Add all incremented field values
                                bson_iter_t inc_iter_copy;
                                if (bson_iter_recurse(&update_iter, &inc_iter_copy)) {
                                    while (bson_iter_next(&inc_iter_copy)) {
                                        const char* field_key = bson_iter_key(&inc_iter_copy);
                                        
                                        // Find the field in the original document
                                        bson_iter_t doc_iter;
                                        if (bson_iter_init_find(&doc_iter, updated_doc, field_key)) {
                                            bson_type_t field_type = bson_iter_type(&doc_iter);
                                            bson_type_t inc_type = bson_iter_type(&inc_iter_copy);
                                            
                                            if (field_type == BSON_TYPE_INT32 && inc_type == BSON_TYPE_INT32) {
                                                int32_t current_val = bson_iter_int32(&doc_iter);
                                                int32_t inc_val = bson_iter_int32(&inc_iter_copy);
                                                int32_t new_val = current_val + inc_val;
                                                bson_append_int32(temp_doc, field_key, -1, new_val);
                                            } else {
                                                // If types don't match, just copy the original value
                                                const bson_value_t* value = bson_iter_value(&doc_iter);
                                                bson_append_value(temp_doc, field_key, -1, value);
                                            }
                                        } else {
                                            // Field doesn't exist, add with increment value
                                            const bson_value_t* inc_value = bson_iter_value(&inc_iter_copy);
                                            bson_append_value(temp_doc, field_key, -1, inc_value);
                                        }
                                    }
                                }
                                
                                // Replace the updated document
                                bson_destroy(updated_doc);
                                updated_doc = temp_doc;
                                doc_modified = true;
                            }
                        }
                    }
                }
                
                if (doc_modified) {
                    // Replace the document data
                    const uint8_t* updated_data = bson_get_data(updated_doc);
                    uint32_t updated_len = updated_doc->len;
                    
                    free(collection->documents[doc_index].data);
                    collection->documents[doc_index].data = malloc(updated_len);
                    memcpy(collection->documents[doc_index].data, updated_data, updated_len);
                    collection->documents[doc_index].data_len = updated_len;
                    collection->documents[doc_index].updated = time(NULL);
                    
                    // Save to disk
                    save_document_to_file(collection->collection_name, &collection->documents[doc_index]);
                    
                    result.modified_count++;
                    printf("-> Document %s updated successfully\n", current_update->doc_id);
                }
                
                bson_destroy(updated_doc);
                bson_destroy(doc_bson);
            }
        }
        
        // Release collection lock
        pthread_mutex_unlock(&storage->mutex);
        
        // Release document lock
        release_document_lock(doc_lock);
        
        // Move to next update
        pending_update_t* next_update = current_update->next;
        free(current_update->doc_id);
        free(current_update);
        current_update = next_update;
    }
    
    // Clean up any remaining pending updates
    while (pending_updates) {
        pending_update_t* next = pending_updates->next;
        free(pending_updates->doc_id);
        free(pending_updates);
        pending_updates = next;
    }
    
    printf("-> DEBUG: Update result - matched: %d, modified: %d, upserted: %s\n", 
           result.matched_count, result.modified_count, result.upserted_id ? result.upserted_id : "none");
    
    return result;
}

static void* periodic_checkpoint(void* arg) {
    while (!shutdown_requested) {
        sleep(CHECKPOINT_INTERVAL);
        create_checkpoint();
    }
    return NULL;
}

/**
 * @brief Parses OP_MSG messages with multiple sections support including Section Kind 0x18
 * @param client_socket The client socket for sending replies
 * @param request_id The request ID from the client
 * @param content_buffer The OP_MSG content buffer
 * @param content_length The length of the content
 * @return true if parsing succeeded, false otherwise
 */
static bool parse_op_msg_with_sections(int client_socket, int32_t request_id, const uint8_t* content_buffer, int32_t content_length) {
    printf("🔍 DEBUG: Parsing OP_MSG with sections, length=%d\n", content_length);
    
    if (content_length < 4) {
        printf("❌ DEBUG: Content too short for OP_MSG\n");
        return false;
    }
    
    // Parse flags (4 bytes)
    int32_t flags = *(int32_t*)(content_buffer);
    printf("🔍 DEBUG: OP_MSG flags: 0x%08x\n", flags);
    
    int offset = 4; // Start after flags
    bson_t *command_doc = NULL; // Keep command_doc here
    bson_t *pending_delete_query = NULL; // Store delete query
    bool pending_is_delete_one = false; // Store delete_one flag
    char *pending_collection_name = NULL; // Store collection name for delete
    char *pending_insert_collection_name = NULL; // Store collection name for insert
    char *pending_update_collection_name = NULL; // Store collection name for update
    
    // Update operation storage
    bson_t *pending_update_filter = NULL;
    bson_t *pending_update_document = NULL;
    char *pending_update_collection = NULL;
    bool pending_update_upsert = false;
    bool pending_update_multi = false;
    
    // Parse sections
    while (offset < content_length) {
        if (offset + 1 > content_length) {
            printf("❌ DEBUG: Incomplete section header\n");
            break;
        }
        
        uint8_t section_kind = content_buffer[offset];
        printf("🔍 DEBUG: Section kind: 0x%02x at offset %d\n", section_kind, offset);
        
        switch (section_kind) {
            case 0x00: // Body section
                {
                    printf("✅ DEBUG: Processing Body section (0x00)\n");
                    
                    const uint8_t* bson_data = content_buffer + offset + 1;
                    int32_t remaining_len = content_length - (offset + 1);

                    if (remaining_len < 4) {
                        printf("❌ DEBUG: Not enough data for BSON document length\n");
                        return false;
                    }

                    int32_t doc_len = *(int32_t*)bson_data;

                    if (doc_len > remaining_len) {
                        printf("❌ DEBUG: BSON document extends beyond buffer\n");
                        return false;
                    }
                    
                    command_doc = bson_new_from_data(bson_data, doc_len);
                    if (!command_doc) {
                        printf("❌ DEBUG: Failed to parse BSON command document\n");
                        return false;
                    }
                    
                    // Check if this is a delete command to store collection name
                    bson_iter_t temp_iter;
                    if (bson_iter_init(&temp_iter, command_doc) && bson_iter_find(&temp_iter, "delete")) {
                        const char* temp_name = bson_iter_utf8(&temp_iter, NULL);
                        // Free any existing string to prevent memory leaks
                        if (pending_collection_name) {
                            free(pending_collection_name);
                        }
                        pending_collection_name = strdup(temp_name); // Make a copy of the string
                        printf("-> Storing collection name for delete: %s\n", pending_collection_name);
                    }
                    
                    // Check if this is an insert command to store collection name
                    if (bson_iter_init(&temp_iter, command_doc) && bson_iter_find(&temp_iter, "insert")) {
                        const char* temp_name = bson_iter_utf8(&temp_iter, NULL);
                        // Free any existing string to prevent memory leaks
                        if (pending_insert_collection_name) {
                            free(pending_insert_collection_name);
                        }
                        pending_insert_collection_name = strdup(temp_name); // Make a copy of the string
                        printf("-> Storing collection name for insert: %s\n", pending_insert_collection_name);
                    }
                    
                    // Process all commands immediately - delete handling will be done in document sequence
                    if (!process_mongodb_command(client_socket, request_id, command_doc, &pending_update_collection_name)) {
                        printf("❌ DEBUG: Failed to process MongoDB command\n");
                        bson_destroy(command_doc);
                        return false;
                    }
                    bson_destroy(command_doc);
                    command_doc = NULL;
                    
                    offset += 1 + doc_len;
                }
                break;
                
            case 0x01: // Document sequence
                {
                    printf("✅ DEBUG: Processing Document Sequence section (0x01)\n");
                    fflush(stdout);
                    
                    if (offset + 5 > content_length) {
                        printf("❌ DEBUG: Section size read would exceed buffer\n");
                        return false;
                    }
                    
                    int32_t section_size = *(int32_t*)(content_buffer + offset + 1);
                    printf("-> DEBUG: Section size: %d, content_length: %d, offset: %d\n", section_size, content_length, offset);
                    fflush(stdout);
                    
                    // Validate section size
                    if (section_size < 0 || offset + 1 + section_size > content_length) {
                        printf("❌ DEBUG: Invalid section size\n");
                        return false;
                    }
                    
                    const char* identifier = (const char*)(content_buffer + offset + 5);
                    
                    // Use strnlen for safer string length calculation
                    int max_id_len = section_size - 4; // section_size minus the 4 bytes for section_size itself
                    if (max_id_len <= 0) {
                        printf("❌ DEBUG: Section too small for identifier\n");
                        return false;
                    }
                    
                    int identifier_len = strnlen(identifier, max_id_len) + 1;
                    
                    printf("-> DEBUG: Identifier length: %d, max allowed: %d\n", identifier_len, max_id_len);
                    fflush(stdout);
                    
                    printf("  Identifier: %.20s\n", identifier); // Limit output to 20 chars for safety
                    printf("🔍 DEBUG: pending_collection_name = %s\n", pending_collection_name ? pending_collection_name : "NULL");

                    int documents_offset = offset + 5 + identifier_len;
                    
                    if (pending_insert_collection_name && strcmp(identifier, "documents") == 0) {
                        printf("-> DEBUG: Processing documents for insert into collection: %s\n", pending_insert_collection_name);
                        fflush(stdout);
                        
                        // Actually store the documents using store_bson_document
                        int inserted_count = 0;
                        int temp_offset = documents_offset;
                        
                        printf("-> DEBUG: Starting document storage loop\n");
                        fflush(stdout);
                        
                        while(temp_offset < offset + 1 + section_size) {
                            if (temp_offset + 4 > offset + 1 + section_size) {
                                printf("-> DEBUG: Not enough space for doc length\n");
                                break;
                            }
                            
                            int32_t doc_len = *(int32_t*)(content_buffer + temp_offset);
                            printf("-> DEBUG: Document %d length: %d\n", inserted_count, doc_len);
                            fflush(stdout);
                            
                            if (doc_len <= 0 || temp_offset + doc_len > offset + 1 + section_size) {
                                printf("-> DEBUG: Invalid document length or exceeds section\n");
                                break;
                            }
                            
                            // Actually store the document
                            const uint8_t* doc_data = content_buffer + temp_offset;
                            printf("-> DEBUG: About to call store_bson_document with collection: %s, len: %d\n", pending_insert_collection_name, doc_len);
                            fflush(stdout);
                            char* doc_id = store_bson_document(pending_insert_collection_name, doc_data, doc_len);
                            printf("-> DEBUG: store_bson_document returned: %s\n", doc_id ? doc_id : "NULL");
                            fflush(stdout);
                            if (doc_id) {
                                printf("-> DEBUG: Successfully stored document with ID: %s\n", doc_id);
                                free(doc_id);
                                inserted_count++;
                            } else {
                                printf("-> DEBUG: Failed to store document %d\n", inserted_count);
                            }
                            
                            temp_offset += doc_len;
                        }
                        
                        printf("-> DEBUG: Counted %d documents, sending reply\n", inserted_count);
                        fflush(stdout);
                        
                        bson_t *reply = bson_new();
                        bson_append_int32(reply, "n", -1, inserted_count);
                        bson_append_double(reply, "ok", -1, 1.0);
                        send_op_msg_reply(client_socket, request_id, reply);
                        bson_destroy(reply);
                        
                        printf("-> DEBUG: Insert reply sent successfully\n");
                        fflush(stdout);
                    } else if (strcmp(identifier, "deletes") == 0) {
                        printf("-> Processing deletes document sequence\n");
                        
                        // Store the delete query and limit for use by process_mongodb_command
                        while(documents_offset < offset + 1 + section_size) {
                            int32_t doc_len = *(int32_t*)(content_buffer + documents_offset);
                            const uint8_t* doc_data = content_buffer + documents_offset;
                            
                            // Parse the delete document
                            bson_t *delete_doc = bson_new_from_data(doc_data, doc_len);
                            if (delete_doc) {
                                bson_iter_t delete_iter;
                                
                                // Check for limit field
                                if (bson_iter_init(&delete_iter, delete_doc) && bson_iter_find(&delete_iter, "limit")) {
                                    int32_t limit = bson_iter_int32(&delete_iter);
                                    if (limit == 1) {
                                        pending_is_delete_one = true;
                                        printf("-> Detected delete_one operation (limit=1)\n");
                                    }
                                }
                                
                                // Get the query (q field)
                                if (bson_iter_init(&delete_iter, delete_doc) && bson_iter_find(&delete_iter, "q")) {
                                    const uint8_t *query_data;
                                    uint32_t query_len;
                                    bson_iter_document(&delete_iter, &query_len, &query_data);
                                    pending_delete_query = bson_new_from_data(query_data, query_len);
                                }
                                
                                bson_destroy(delete_doc);
                            }
                            
                            documents_offset += doc_len;
                            break;                         // Only process the first delete operation
                        }
                    } else if (strcmp(identifier, "updates") == 0) {
                        printf("-> Processing updates document sequence\n");
                        
                        // Parse update operations
                        while(documents_offset < offset + 1 + section_size) {
                            if (documents_offset + 4 > offset + 1 + section_size) break;
                            
                            int32_t doc_len = *(int32_t*)(content_buffer + documents_offset);
                            if (doc_len <= 0 || documents_offset + doc_len > offset + 1 + section_size) break;
                            
                            // Parse the update document
                            bson_t *update_doc = bson_new_from_data(content_buffer + documents_offset, doc_len);
                            if (update_doc) {
                                bson_iter_t update_iter;
                                
                                if (bson_iter_init(&update_iter, update_doc)) {
                                    bson_t *filter = NULL;
                                    bson_t *update = NULL;
                                    bool upsert = false;
                                    bool multi = false;
                                    
                                    while (bson_iter_next(&update_iter)) {
                                        const char* key = bson_iter_key(&update_iter);
                                        
                                        if (strcmp(key, "q") == 0) {
                                            // Query/filter document
                                            const uint8_t *filter_data;
                                            uint32_t filter_len;
                                            bson_iter_document(&update_iter, &filter_len, &filter_data);
                                            filter = bson_new_from_data(filter_data, filter_len);
                                        } else if (strcmp(key, "u") == 0) {
                                            // Update document
                                            const uint8_t *update_data;
                                            uint32_t update_len;
                                            bson_iter_document(&update_iter, &update_len, &update_data);
                                            update = bson_new_from_data(update_data, update_len);
                                        } else if (strcmp(key, "upsert") == 0) {
                                            upsert = bson_iter_bool(&update_iter);
                                        } else if (strcmp(key, "multi") == 0) {
                                            multi = bson_iter_bool(&update_iter);
                                        }
                                    }
                                    
                                    // Store the update operation for processing
                                    if (filter && update) {
                                        pending_update_filter = filter;
                                        pending_update_document = update;
                                        pending_update_upsert = upsert;
                                        pending_update_multi = multi;
                                        
                                        // Use the stored collection name
                                        if (pending_update_collection_name) {
                                            pending_update_collection = strdup(pending_update_collection_name);
                                        }
                                        
                                        printf("-> DEBUG: Stored update operation - upsert: %s, multi: %s\n", 
                                               upsert ? "true" : "false", multi ? "true" : "false");
                                    } else {
                                        if (filter) bson_destroy(filter);
                                        if (update) bson_destroy(update);
                                    }
                                }
                                
                                bson_destroy(update_doc);
                            }
                            
                            documents_offset += doc_len;
                            break; // Only process the first update operation
                        }
                    }
                    offset += 1 + section_size;
                }
                break;
                
            default:
                printf("❌ DEBUG: Unknown section kind: 0x%02x\n", section_kind);
                return false;
        }
    }
    
    // Process delete command if we have pending delete data
    if (pending_delete_query) {
        printf("-> Executing pending delete operation\n");
        
        if (pending_collection_name) {
            int deleted_count;
            if (pending_is_delete_one) {
                deleted_count = handle_delete_one_command(pending_collection_name, pending_delete_query);
            } else {
                deleted_count = handle_delete_command(pending_collection_name);
            }
            
            bson_t *reply = bson_new();
            bson_append_int32(reply, "n", -1, deleted_count);
            bson_append_double(reply, "ok", -1, 1.0);
            send_op_msg_reply(client_socket, request_id, reply);
            bson_destroy(reply);
        }
        
        bson_destroy(pending_delete_query);
    }
    
    // Process update command if we have pending update data
    if (pending_update_filter && pending_update_document && pending_update_collection) {
        printf("-> Executing pending update operation\n");
        
        update_result_t result = handle_update_command(
            pending_update_collection, 
            pending_update_filter, 
            pending_update_document,
            pending_update_upsert,
            pending_update_multi
        );
        
        bson_t *reply = bson_new();
        bson_append_int32(reply, "n", -1, result.matched_count);
        bson_append_int32(reply, "nModified", -1, result.modified_count);
        
        if (result.upserted_id) {
            // Add upserted array for MongoDB compatibility
            bson_t upserted_array;
            bson_append_array_begin(reply, "upserted", -1, &upserted_array);
            
            bson_t upserted_doc;
            bson_append_document_begin(&upserted_array, "0", -1, &upserted_doc);
            bson_append_int32(&upserted_doc, "index", -1, 0);
            bson_append_utf8(&upserted_doc, "_id", -1, result.upserted_id, -1);
            bson_append_document_end(&upserted_array, &upserted_doc);
            
            bson_append_array_end(reply, &upserted_array);
            free(result.upserted_id);
        }
        
        bson_append_double(reply, "ok", -1, 1.0);
        send_op_msg_reply(client_socket, request_id, reply);
        bson_destroy(reply);
        
        bson_destroy(pending_update_filter);
        bson_destroy(pending_update_document);
        free(pending_update_collection);
        
        // Reset pointers to prevent double free
        pending_update_filter = NULL;
        pending_update_document = NULL;
        pending_update_collection = NULL;
    }
    
    // Clean up pending_collection_name if it was allocated
    if (pending_collection_name) {
        free(pending_collection_name);
        pending_collection_name = NULL; // Prevent double free
    }
    
    // Clean up pending_insert_collection_name if it was allocated
    if (pending_insert_collection_name) {
        free(pending_insert_collection_name);
        pending_insert_collection_name = NULL; // Prevent double free
    }
    
    // Clean up pending_update_collection_name if it was allocated
    if (pending_update_collection_name) {
        free(pending_update_collection_name);
        pending_update_collection_name = NULL; // Prevent double free
    }
    
    // Clean up command_doc if it still exists
    if (command_doc) {
        bson_destroy(command_doc);
        command_doc = NULL; // Prevent double free
    }
    
    printf("✅ DEBUG: OP_MSG parsing completed successfully\n");
    return true;
}



/**
 * @brief Processes MongoDB commands from parsed BSON documents
 * @param client_socket The client socket for sending replies
 * @param request_id The request ID from the client
 * @param command_doc The BSON command document
 * @return true if command was processed successfully, false otherwise
 */
static bool process_mongodb_command(int client_socket, int32_t request_id, bson_t *command_doc, char **pending_update_collection_name) {
    printf("-> DEBUG: process_mongodb_command called\n");
    bson_iter_t iter;
    const char *collection_name = NULL;

    char *str = bson_as_canonical_extended_json(command_doc, NULL);
    printf("  BSON: %s\n", str);
    bson_free(str);
    fflush(stdout);

    if (bson_iter_init(&iter, command_doc)) {
        while (bson_iter_next(&iter)) {
            const char* key = bson_iter_key(&iter);
            if (strcmp(key, "ismaster") == 0 || strcmp(key, "isMaster") == 0) {
                printf("-> Received isMaster command\n");
                bson_t *reply = bson_new();
                bson_append_bool(reply, "ismaster", -1, true);
                bson_append_bool(reply, "isWritablePrimary", -1, true);
                bson_append_int32(reply, "maxBsonObjectSize", -1, 16777216);
                bson_append_int32(reply, "maxMessageSizeBytes", -1, 48000000);
                bson_append_int32(reply, "maxWriteBatchSize", -1, 100000);
                bson_append_int32(reply, "minWireVersion", -1, 0);
                bson_append_int32(reply, "maxWireVersion", -1, 13);
                
                // Add authentication information that MongoDB Compass expects
                bson_t auth_info;
                bson_append_document_begin(reply, "authInfo", -1, &auth_info);
                
                // Add authenticatedUsers array (empty for no authentication)
                bson_t authenticated_users;
                bson_append_array_begin(&auth_info, "authenticatedUsers", -1, &authenticated_users);
                bson_append_array_end(&auth_info, &authenticated_users);
                
                // Add authenticatedUserRoles array (empty for no authentication)
                bson_t authenticated_roles;
                bson_append_array_begin(&auth_info, "authenticatedUserRoles", -1, &authenticated_roles);
                bson_append_array_end(&auth_info, &authenticated_roles);
                
                bson_append_document_end(reply, &auth_info);
                
                // Add other fields that MongoDB Compass might expect
                bson_append_utf8(reply, "me", -1, "127.0.0.1:27017", -1);
                bson_append_utf8(reply, "setName", -1, "ai-mongodb", -1);
                bson_append_utf8(reply, "setVersion", -1, "1", -1);
                bson_append_int32(reply, "electionId", -1, 1);
                bson_append_utf8(reply, "primary", -1, "127.0.0.1:27017", -1);
                bson_append_int32(reply, "logicalSessionTimeoutMinutes", -1, 30);
                
                bson_append_double(reply, "ok", -1, 1.0);
                send_op_msg_reply(client_socket, request_id, reply);
                bson_destroy(reply);
                return true;
            } else if (strcmp(key, "insert") == 0) {
                collection_name = bson_iter_utf8(&iter, NULL);
                printf("-> Received insert command for collection: %s\n", collection_name);
                
                // Don't send response here - will be handled in document sequence processing
                return true;
            } else if (strcmp(key, "count") == 0 || strcmp(key, "aggregate") == 0) {
                collection_name = bson_iter_utf8(&iter, NULL);
                printf("-> Received count/aggregate command for collection: %s\n", collection_name);
                
                // Parse filter for aggregation pipeline matching
                bson_t *filter_doc = NULL;
                if (strcmp(key, "aggregate") == 0) {
                    bson_iter_t pipeline_iter, match_iter;
                    if (bson_iter_init(&pipeline_iter, command_doc) && bson_iter_find(&pipeline_iter, "pipeline")) {
                        const uint8_t *pipeline_data;
                        uint32_t pipeline_len;
                        bson_iter_array(&pipeline_iter, &pipeline_len, &pipeline_data);
                        
                        bson_t pipeline_array;
                        if (bson_init_static(&pipeline_array, pipeline_data, pipeline_len)) {
                            bson_iter_t array_iter;
                            if (bson_iter_init(&array_iter, &pipeline_array) && bson_iter_next(&array_iter)) {
                                const uint8_t *stage_data;
                                uint32_t stage_len;
                                bson_iter_document(&array_iter, &stage_len, &stage_data);
                                
                                bson_t stage_doc;
                                if (bson_init_static(&stage_doc, stage_data, stage_len)) {
                                    if (bson_iter_init(&match_iter, &stage_doc) && bson_iter_find(&match_iter, "$match")) {
                                        const uint8_t *match_data;
                                        uint32_t match_len;
                                        bson_iter_document(&match_iter, &match_len, &match_data);
                                        filter_doc = bson_new_from_data(match_data, match_len);
                                        printf("-> DEBUG: Found $match filter in aggregation pipeline\n");
                                    }
                                }
                            }
                        }
                    }
                }
                
                // Get actual document count from collection with filtering
                collection_t* collection = get_collection(collection_name);
                int document_count = 0;
                
                if (collection) {
                    pthread_mutex_lock(&storage->mutex);
                    
                    if (filter_doc) {
                        // Count documents that match the filter
                        for (int i = 0; i < collection->document_count; i++) {
                            bson_t *doc_bson = bson_new_from_data(
                                (const uint8_t*)collection->documents[i].data,
                                collection->documents[i].data_len
                            );
                            
                            if (doc_bson && matches_query(doc_bson, filter_doc)) {
                                document_count++;
                            }
                            
                            if (doc_bson) {
                                bson_destroy(doc_bson);
                            }
                        }
                        printf("-> DEBUG: Collection '%s' has %d documents matching filter\n", collection_name, document_count);
                    } else {
                        // Count all documents
                        document_count = collection->document_count;
                        printf("-> DEBUG: Collection '%s' has %d total documents\n", collection_name, document_count);
                    }
                    
                    pthread_mutex_unlock(&storage->mutex);
                } else {
                    printf("-> DEBUG: Collection '%s' not found, count = 0\n", collection_name);
                }
                
                bson_t *reply = bson_new();
                if (strcmp(key, "aggregate") == 0) {
                    // Return aggregation result format for count
                    bson_t cursor_doc;
                    bson_append_document_begin(reply, "cursor", -1, &cursor_doc);
                    bson_append_int64(&cursor_doc, "id", -1, 0);
                    bson_append_utf8(&cursor_doc, "ns", -1, "test_commands.test_collection", -1);
                    
                    bson_t first_batch;
                    bson_append_array_begin(&cursor_doc, "firstBatch", -1, &first_batch);
                    
                    // Add count result as a document in the array
                    if (document_count > 0) {
                        bson_t count_result;
                        bson_append_document_begin(&first_batch, "0", -1, &count_result);
                        bson_append_int32(&count_result, "_id", -1, 1);
                        bson_append_int32(&count_result, "n", -1, document_count);
                        bson_append_document_end(&first_batch, &count_result);
                    }
                    
                    bson_append_array_end(&cursor_doc, &first_batch);
                    bson_append_document_end(reply, &cursor_doc);
                } else {
                    bson_append_int32(reply, "n", -1, document_count);
                }
                bson_append_double(reply, "ok", -1, 1.0);
                send_op_msg_reply(client_socket, request_id, reply);
                bson_destroy(reply);
                
                // Cleanup filter if it was created
                if (filter_doc) {
                    bson_destroy(filter_doc);
                }
                
                return true;
            } else if (strcmp(key, "find") == 0) {
                collection_name = bson_iter_utf8(&iter, NULL);
                printf("-> Received find command for collection: %s\n", collection_name);

                bson_t *filter_doc = NULL;
                bson_iter_t find_iter;
                if (bson_iter_init(&find_iter, command_doc) && bson_iter_find(&find_iter, "filter")) {
                    const uint8_t *filter_data;
                    uint32_t filter_len;
                    bson_iter_document(&find_iter, &filter_len, &filter_data);
                    filter_doc = bson_new_from_data(filter_data, filter_len);
                }

                bson_t *reply = bson_new();
                bson_t cursor_doc;
                bson_append_document_begin(reply, "cursor", -1, &cursor_doc);
                bson_append_int64(&cursor_doc, "id", -1, 0);
                bson_append_utf8(&cursor_doc, "ns", -1, "test_commands.test_collection", -1);

                bson_t first_batch;
                bson_append_array_begin(&cursor_doc, "firstBatch", -1, &first_batch);

                char index_str[16];
                uint32_t i_str = 0;
                
                collection_t* collection = get_collection(collection_name);
                if (collection) {
                    pthread_mutex_lock(&storage->mutex);
                    printf("-> DEBUG: Find operation - collection has %d documents\n", collection->document_count);
                    if (filter_doc) {
                        char *filter_str = bson_as_canonical_extended_json(filter_doc, NULL);
                        printf("-> DEBUG: Find filter: %s\n", filter_str ? filter_str : "NULL");
                        if (filter_str) free(filter_str);
                    } else {
                        printf("-> DEBUG: Find operation - no filter (find all)\n");
                    }
                    
                    for (int i = 0; i < collection->document_count; i++) {
                        bson_t *doc_bson = bson_new_from_data(
                            (const uint8_t*)collection->documents[i].data,
                            collection->documents[i].data_len
                        );

                        if (doc_bson) {
                            bool matches = (!filter_doc || matches_query(doc_bson, filter_doc));
                            printf("-> DEBUG: Document %d matches filter: %s\n", i, matches ? "YES" : "NO");
                            if (matches) {
                                sprintf(index_str, "%d", i_str++);
                                BSON_APPEND_DOCUMENT(&first_batch, index_str, doc_bson);
                            }
                            bson_destroy(doc_bson);
                        }
                    }
                    pthread_mutex_unlock(&storage->mutex);
                }

                bson_append_array_end(&cursor_doc, &first_batch);
                bson_append_document_end(reply, &cursor_doc);
                bson_append_double(reply, "ok", -1, 1.0);
                
                printf("-> DEBUG: Find operation returning %d documents\n", i_str);
                send_op_msg_reply(client_socket, request_id, reply);
                bson_destroy(reply);
                if (filter_doc) {
                    bson_destroy(filter_doc);
                }
                return true;
            } else if (strcmp(key, "delete") == 0 || strcmp(key, "deleteMany") == 0) {
                collection_name = bson_iter_utf8(&iter, NULL);
                printf("-> Received delete command for collection: %s (will be processed in document sequence)\n", collection_name);
                // Delete operations are handled in the Document Sequence section (0x01)
                // No immediate processing needed here, just acknowledge the command
                return true;
            } else if (strcmp(key, "deleteOne") == 0) {
                collection_name = bson_iter_utf8(&iter, NULL);
                printf("-> Received deleteOne command for collection: %s\n", collection_name);
                
                // Look for the "deletes" array containing the query
                bson_iter_t deletes_iter;
                bson_t* query_bson = NULL;
                
                if (bson_iter_init(&deletes_iter, command_doc) && bson_iter_find(&deletes_iter, "deletes")) {
                    bson_iter_t array_iter;
                    if (bson_iter_recurse(&deletes_iter, &array_iter) && bson_iter_next(&array_iter)) {
                        bson_iter_t delete_doc_iter;
                        if (bson_iter_recurse(&array_iter, &delete_doc_iter) && bson_iter_find(&delete_doc_iter, "q")) {
                            const uint8_t *query_data;
                            uint32_t query_len;
                            bson_iter_document(&delete_doc_iter, &query_len, &query_data);
                            query_bson = bson_new_from_data(query_data, query_len);
                        }
                    }
                }
                
                // If no query found, create an empty query (matches all)
                if (!query_bson) {
                    query_bson = bson_new();
                }
                
                int deleted_count = handle_delete_one_command(collection_name, query_bson);
                bson_t *reply = bson_new();
                bson_append_int32(reply, "n", -1, deleted_count);
                bson_append_double(reply, "ok", -1, 1.0);
                send_op_msg_reply(client_socket, request_id, reply);
                
                bson_destroy(query_bson);
                bson_destroy(reply);
                return true;
            } else if (strcmp(key, "find") == 0) {
                collection_name = bson_iter_utf8(&iter, NULL);
                printf("-> Received 'find' for collection: %s\n", collection_name);
                bson_t* results = find_all_documents(collection_name);
                if (results) {
                    send_op_msg_reply(client_socket, request_id, results);
                    bson_destroy(results);
                }
                return true;
            } else if (strcmp(key, "aggregate") == 0) {
                collection_name = bson_iter_utf8(&iter, NULL);
                printf("-> Received aggregate command for collection: %s\n", collection_name);

                bson_t *reply = bson_new();
                bson_t cursor, firstBatch_array;

                BSON_APPEND_DOUBLE(reply, "ok", 1.0);
                BSON_APPEND_DOCUMENT_BEGIN(reply, "cursor", &cursor);
                BSON_APPEND_ARRAY_BEGIN(&cursor, "firstBatch", &firstBatch_array);
                bson_append_array_end(&cursor, &firstBatch_array);
                bson_append_document_end(reply, &cursor);

                send_op_msg_reply(client_socket, request_id, reply);
                                bson_destroy(reply);
                return true;
            } else if (strcmp(key, "distinct") == 0) {
                collection_name = bson_iter_utf8(&iter, NULL);
                printf("-> Received distinct command for collection: %s\n", collection_name);
                
                // Parse the key field for distinct operation
                const char* distinct_key = NULL;
                bson_t* filter_doc = NULL;
                
                bson_iter_t distinct_iter;
                if (bson_iter_init(&distinct_iter, command_doc)) {
                    while (bson_iter_next(&distinct_iter)) {
                        const char* param_key = bson_iter_key(&distinct_iter);
                        if (strcmp(param_key, "key") == 0) {
                            distinct_key = bson_iter_utf8(&distinct_iter, NULL);
                            printf("-> DEBUG: Distinct key: %s\n", distinct_key);
                        } else if (strcmp(param_key, "query") == 0) {
                            const uint8_t *filter_data;
                            uint32_t filter_len;
                            bson_iter_document(&distinct_iter, &filter_len, &filter_data);
                            filter_doc = bson_new_from_data(filter_data, filter_len);
                            printf("-> DEBUG: Distinct has filter\n");
                        }
                    }
                }
                
                if (!distinct_key) {
                    printf("-> ERROR: No key specified for distinct command\n");
                    bson_t *reply = bson_new();
                    bson_append_double(reply, "ok", -1, 0.0);
                    bson_append_utf8(reply, "errmsg", -1, "no key specified", -1);
                    send_op_msg_reply(client_socket, request_id, reply);
                    bson_destroy(reply);
                    return true;
                }
                
                // Get distinct values from collection
                collection_t* collection = get_collection(collection_name);
                bson_t *reply = bson_new();
                bson_t values_array;
                bson_append_array_begin(reply, "values", -1, &values_array);
                
                if (collection) {
                    pthread_mutex_lock(&storage->mutex);
                    
                    // Use a simple array to track distinct values (for simplicity)
                    // In a real implementation, you'd use a more efficient data structure
                    char** distinct_values = NULL;
                    int distinct_count = 0;
                    int distinct_capacity = 0;
                    
                    for (int i = 0; i < collection->document_count; i++) {
                        bson_t *doc_bson = bson_new_from_data(
                            (const uint8_t*)collection->documents[i].data,
                            collection->documents[i].data_len
                        );
                        
                        if (doc_bson) {
                            // Apply filter if specified
                            bool matches_filter = true;
                            if (filter_doc && !matches_query(doc_bson, filter_doc)) {
                                matches_filter = false;
                            }
                            
                            if (matches_filter) {
                                // Extract the field value
                                bson_iter_t field_iter;
                                if (bson_iter_init_find(&field_iter, doc_bson, distinct_key)) {
                                    bson_type_t value_type = bson_iter_type(&field_iter);
                                    char value_str[256] = {0};
                                    bool has_value = false;
                                    
                                    // Convert different types to string for comparison
                                    switch (value_type) {
                                        case BSON_TYPE_UTF8: {
                                            const char* str_val = bson_iter_utf8(&field_iter, NULL);
                                            strncpy(value_str, str_val, sizeof(value_str) - 1);
                                            has_value = true;
                                            break;
                                        }
                                        case BSON_TYPE_INT32: {
                                            int32_t int_val = bson_iter_int32(&field_iter);
                                            snprintf(value_str, sizeof(value_str), "%d", int_val);
                                            has_value = true;
                                            break;
                                        }
                                        case BSON_TYPE_INT64: {
                                            int64_t long_val = bson_iter_int64(&field_iter);
                                            snprintf(value_str, sizeof(value_str), "%lld", (long long)long_val);
                                            has_value = true;
                                            break;
                                        }
                                        case BSON_TYPE_DOUBLE: {
                                            double double_val = bson_iter_double(&field_iter);
                                            snprintf(value_str, sizeof(value_str), "%g", double_val);
                                            has_value = true;
                                            break;
                                        }
                                        case BSON_TYPE_BOOL: {
                                            bool bool_val = bson_iter_bool(&field_iter);
                                            strncpy(value_str, bool_val ? "true" : "false", sizeof(value_str) - 1);
                                            has_value = true;
                                            break;
                                        }
                                        default:
                                            // Skip unsupported types
                                            break;
                                    }
                                    
                                    if (has_value) {
                                        // Check if this value is already in our distinct list
                                        bool is_duplicate = false;
                                        for (int j = 0; j < distinct_count; j++) {
                                            if (strcmp(distinct_values[j], value_str) == 0) {
                                                is_duplicate = true;
                                                break;
                                            }
                                        }
                                        
                                        if (!is_duplicate) {
                                            // Add to distinct values
                                            if (distinct_count >= distinct_capacity) {
                                                distinct_capacity = distinct_capacity == 0 ? 10 : distinct_capacity * 2;
                                                distinct_values = realloc(distinct_values, distinct_capacity * sizeof(char*));
                                            }
                                            distinct_values[distinct_count] = malloc(strlen(value_str) + 1);
                                            strcpy(distinct_values[distinct_count], value_str);
                                            distinct_count++;
                                        }
                                    }
                                }
                            }
                            
                            bson_destroy(doc_bson);
                        }
                    }
                    
                    // Add distinct values to the BSON array, preserving original types
                    for (int i = 0; i < distinct_count; i++) {
                        char index_str[16];
                        sprintf(index_str, "%d", i);
                        
                        // Try to determine the original type and add accordingly
                        const char* val = distinct_values[i];
                        
                        // Check if it's a number
                        char* endptr;
                        long long_val = strtoll(val, &endptr, 10);
                        if (*endptr == '\0' && endptr != val) {
                            // It's an integer
                            if (long_val >= INT32_MIN && long_val <= INT32_MAX) {
                                bson_append_int32(&values_array, index_str, -1, (int32_t)long_val);
                            } else {
                                bson_append_int64(&values_array, index_str, -1, long_val);
                            }
                        } else {
                            // Check if it's a double
                            double double_val = strtod(val, &endptr);
                            if (*endptr == '\0' && endptr != val) {
                                bson_append_double(&values_array, index_str, -1, double_val);
                            } else if (strcmp(val, "true") == 0) {
                                bson_append_bool(&values_array, index_str, -1, true);
                            } else if (strcmp(val, "false") == 0) {
                                bson_append_bool(&values_array, index_str, -1, false);
                            } else {
                                // It's a string
                                bson_append_utf8(&values_array, index_str, -1, val, -1);
                            }
                        }
                    }
                    
                    // Free the distinct values array
                    for (int i = 0; i < distinct_count; i++) {
                        free(distinct_values[i]);
                    }
                    free(distinct_values);
                    
                    pthread_mutex_unlock(&storage->mutex);
                    printf("-> DEBUG: Found %d distinct values for key '%s'\n", distinct_count, distinct_key);
                } else {
                    printf("-> DEBUG: Collection '%s' not found for distinct\n", collection_name);
                }
                
                bson_append_array_end(reply, &values_array);
                bson_append_double(reply, "ok", -1, 1.0);
                send_op_msg_reply(client_socket, request_id, reply);
                bson_destroy(reply);
                
                // Cleanup filter if it was created
                if (filter_doc) {
                    bson_destroy(filter_doc);
                }
                
                return true;
            } else if (strcmp(key, "update") == 0) {
                collection_name = bson_iter_utf8(&iter, NULL);
                printf("-> Received update command for collection: %s\n", collection_name);
                
                // Store collection name for update operations (similar to insert)
                if (collection_name && pending_update_collection_name) {
                    // Free any existing string to prevent memory leaks
                    if (*pending_update_collection_name) {
                        free(*pending_update_collection_name);
                    }
                    const char* temp_name = collection_name;
                    *pending_update_collection_name = strdup(temp_name); // Make a copy of the string
                    printf("-> Storing collection name for update: %s\n", *pending_update_collection_name);
                }
                
                // Parse update parameters from the command document
                bson_iter_t update_iter;
                bool ordered = true;
                
                if (bson_iter_init(&update_iter, command_doc)) {
                    while (bson_iter_next(&update_iter)) {
                        const char* param_key = bson_iter_key(&update_iter);
                        if (strcmp(param_key, "ordered") == 0) {
                            ordered = bson_iter_bool(&update_iter);
                        }
                    }
                }
                
                // Update operations will be processed in the Document Sequence section (0x01)
                // For now, just acknowledge the command
                return true;
            } else if (strcmp(key, "listDatabases") == 0) {
                printf("-> Received listDatabases command\n");
                
                // Create reply with database information
                bson_t *reply = bson_new();
                
                // Create databases array
                bson_t databases_array;
                bson_append_array_begin(reply, "databases", -1, &databases_array);
                
                // Scan the storage directory for databases
                DIR *dir = opendir(STORAGE_DIR);
                if (dir) {
                    struct dirent *entry;
                    int db_index = 0;
                    int64_t total_size = 0;
                    
                    while ((entry = readdir(dir)) != NULL) {
                        // Skip . and .. directories
                        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
                            continue;
                        }
                        
                        // Check if it's a directory (potential database)
                        char db_path[512];
                        snprintf(db_path, sizeof(db_path), "%s/%s", STORAGE_DIR, entry->d_name);
                        
                        struct stat st;
                        if (stat(db_path, &st) == 0 && S_ISDIR(st.st_mode)) {
                            // Calculate database size
                            int64_t db_size = 0;
                            DIR *db_dir = opendir(db_path);
                            if (db_dir) {
                                struct dirent *db_entry;
                                while ((db_entry = readdir(db_dir)) != NULL) {
                                    if (strcmp(db_entry->d_name, ".") == 0 || strcmp(db_entry->d_name, "..") == 0) {
                                        continue;
                                    }
                                    
                                    char file_path[512];
                                    snprintf(file_path, sizeof(file_path), "%s/%s", db_path, db_entry->d_name);
                                    
                                    struct stat file_st;
                                    if (stat(file_path, &file_st) == 0) {
                                        db_size += file_st.st_size;
                                    }
                                }
                                closedir(db_dir);
                            }
                            
                            // Add database to array
                            bson_t db_doc;
                            char index_str[16];
                            sprintf(index_str, "%d", db_index);
                            
                            bson_append_document_begin(&databases_array, index_str, -1, &db_doc);
                            bson_append_utf8(&db_doc, "name", -1, entry->d_name, -1);
                            bson_append_int64(&db_doc, "sizeOnDisk", -1, db_size);
                            bson_append_bool(&db_doc, "empty", -1, (db_size == 0));
                            bson_append_document_end(&databases_array, &db_doc);
                            
                            total_size += db_size;
                            db_index++;
                        }
                    }
                    closedir(dir);
                    
                    bson_append_int64(reply, "totalSize", -1, total_size);
                    bson_append_int32(reply, "totalSizeMb", -1, (int32_t)(total_size / (1024 * 1024)));
                }
                
                bson_append_array_end(reply, &databases_array);
                bson_append_double(reply, "ok", -1, 1.0);
                
                // Ensure the BSON document is properly finalized
                if (!bson_validate(reply, BSON_VALIDATE_NONE, NULL)) {
                    printf("❌ ERROR: Invalid BSON document created for listDatabases\n");
                    bson_destroy(reply);
                    return false;
                }
                
                printf("-> DEBUG: Sending listDatabases response\n");
                send_op_msg_reply(client_socket, request_id, reply);
                bson_destroy(reply);
                return true;
                
            } else if (strcmp(key, "listCollections") == 0) {
                printf("-> Received listCollections command\n");
                
                // Get database name from the command
                const char* db_name = NULL;
                bson_iter_t db_iter;
                if (bson_iter_init(&db_iter, command_doc) && bson_iter_find(&db_iter, "$db")) {
                    db_name = bson_iter_utf8(&db_iter, NULL);
                }
                
                if (!db_name) {
                    // Default to test database if none specified
                    db_name = "test";
                }
                
                printf("-> Listing collections for database: %s\n", db_name);
                
                // Create reply with collection information
                bson_t *reply = bson_new();
                
                // Create cursor object
                bson_t cursor;
                bson_append_document_begin(reply, "cursor", -1, &cursor);
                
                // Create firstBatch array
                bson_t first_batch;
                bson_append_array_begin(&cursor, "firstBatch", -1, &first_batch);
                
                // Scan the database directory for collections
                char db_path[512];
                snprintf(db_path, sizeof(db_path), "%s/%s", STORAGE_DIR, db_name);
                
                DIR *dir = opendir(db_path);
                if (dir) {
                    struct dirent *entry;
                    int coll_index = 0;
                    
                    while ((entry = readdir(dir)) != NULL) {
                        // Skip . and .. directories
                        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
                            continue;
                        }
                        
                        // Check if it's a collection (has .json file)
                        char json_path[512];
                        snprintf(json_path, sizeof(json_path), "%s/%s.json", db_path, entry->d_name);
                        
                        struct stat st;
                        if (stat(json_path, &st) == 0 && S_ISREG(st.st_mode)) {
                            // Add collection to array
                            bson_t coll_doc;
                            char index_str[16];
                            sprintf(index_str, "%d", coll_index);
                            
                            bson_append_document_begin(&first_batch, index_str, -1, &coll_doc);
                            bson_append_utf8(&coll_doc, "name", -1, entry->d_name, -1);
                            bson_append_utf8(&coll_doc, "type", -1, "collection", -1);
                            
                            // Try to get collection stats
                            char bson_dir[512];
                            snprintf(bson_dir, sizeof(bson_dir), "%s/%s", db_path, entry->d_name);
                            
                            DIR *bson_dir_ptr = opendir(bson_dir);
                            if (bson_dir_ptr) {
                                int doc_count = 0;
                                int64_t total_size = 0;
                                
                                struct dirent *bson_entry;
                                while ((bson_entry = readdir(bson_dir_ptr)) != NULL) {
                                    if (strstr(bson_entry->d_name, ".bson") != NULL) {
                                        doc_count++;
                                        
                                        char bson_file[512];
                                        snprintf(bson_file, sizeof(bson_file), "%s/%s", bson_dir, bson_entry->d_name);
                                        
                                        struct stat bson_st;
                                        if (stat(bson_file, &bson_st) == 0) {
                                            total_size += bson_st.st_size;
                                        }
                                    }
                                }
                                closedir(bson_dir_ptr);
                                
                                bson_append_int32(&coll_doc, "count", -1, doc_count);
                                bson_append_int64(&coll_doc, "size", -1, total_size);
                            }
                            
                            bson_append_document_end(&first_batch, &coll_doc);
                            coll_index++;
                        }
                    }
                    closedir(dir);
                }
                
                bson_append_array_end(&cursor, &first_batch);
                bson_append_int64(&cursor, "id", -1, 0); // No cursor ID needed for listCollections
                bson_append_utf8(&cursor, "ns", -1, db_name, -1);
                bson_append_document_end(reply, &cursor);
                
                bson_append_double(reply, "ok", -1, 1.0);
                
                // Ensure the BSON document is properly finalized
                if (!bson_validate(reply, BSON_VALIDATE_NONE, NULL)) {
                    printf("❌ ERROR: Invalid BSON document created for listCollections\n");
                    bson_destroy(reply);
                    return false;
                }
                
                printf("-> DEBUG: Sending listCollections response\n");
                send_op_msg_reply(client_socket, request_id, reply);
                bson_destroy(reply);
                return true;
            } else if (strcmp(key, "hello") == 0) {
                printf("-> Received hello command\n");
                bson_t *reply = bson_new();
                bson_append_bool(reply, "ismaster", -1, true);
                bson_append_bool(reply, "isWritablePrimary", -1, true);
                bson_append_int32(reply, "maxBsonObjectSize", -1, 16777216);
                bson_append_int32(reply, "maxMessageSizeBytes", -1, 48000000);
                bson_append_int32(reply, "maxWriteBatchSize", -1, 100000);
                bson_append_int32(reply, "minWireVersion", -1, 0);
                bson_append_int32(reply, "maxWireVersion", -1, 13);
                
                // Add authentication information that MongoDB Compass expects
                bson_t auth_info;
                bson_append_document_begin(reply, "authInfo", -1, &auth_info);
                
                // Add authenticatedUsers array (empty for no authentication)
                bson_t authenticated_users;
                bson_append_array_begin(&auth_info, "authenticatedUsers", -1, &authenticated_users);
                bson_append_array_end(&auth_info, &authenticated_users);
                
                // Add authenticatedUserRoles array (empty for no authentication)
                bson_t authenticated_roles;
                bson_append_array_begin(&auth_info, "authenticatedUserRoles", -1, &authenticated_roles);
                bson_append_array_end(&auth_info, &authenticated_roles);
                
                bson_append_document_end(reply, &auth_info);
                
                // Add other fields that MongoDB Compass might expect
                bson_append_utf8(reply, "me", -1, "127.0.0.1:27017", -1);
                bson_append_utf8(reply, "setName", -1, "ai-mongodb", -1);
                bson_append_utf8(reply, "setVersion", -1, "1", -1);
                bson_append_int32(reply, "electionId", -1, 1);
                bson_append_utf8(reply, "primary", -1, "127.0.0.1:27017", -1);
                bson_append_int32(reply, "logicalSessionTimeoutMinutes", -1, 30);
                
                bson_append_double(reply, "ok", -1, 1.0);
                send_op_msg_reply(client_socket, request_id, reply);
                bson_destroy(reply);
                return true;
                
            } else if (strcmp(key, "atlasVersion") == 0) {
                printf("-> Received atlasVersion command\n");
                bson_t *reply = bson_new();
                bson_append_int32(reply, "atlasVersion", -1, 1);
                bson_append_double(reply, "ok", -1, 1.0);
                send_op_msg_reply(client_socket, request_id, reply);
                bson_destroy(reply);
                return true;
                
            } else if (strcmp(key, "getParameter") == 0) {
                printf("-> Received getParameter command\n");
                bson_t *reply = bson_new();
                
                // Check what parameter is being requested
                bson_iter_t param_iter;
                if (bson_iter_init(&param_iter, command_doc) && bson_iter_find(&param_iter, "featureCompatibilityVersion")) {
                    // Return feature compatibility version
                    bson_t feature_doc;
                    bson_append_document_begin(reply, "featureCompatibilityVersion", -1, &feature_doc);
                    bson_append_utf8(&feature_doc, "version", -1, "7.0", -1);
                    bson_append_document_end(reply, &feature_doc);
                } else {
                    // Return empty response for unknown parameters
                    bson_append_double(reply, "ok", -1, 1.0);
                }
                
                send_op_msg_reply(client_socket, request_id, reply);
                bson_destroy(reply);
                return true;
            } else {
                // Handle any other unknown command with a basic success response
                printf("-> Received unknown command: %s\n", key);
                bson_t *reply = bson_new();
                bson_append_double(reply, "ok", -1, 1.0);
                send_op_msg_reply(client_socket, request_id, reply);
                bson_destroy(reply);
                return true;
            }
        }
    }
    
    printf("⚠️ DEBUG: No recognizable command found in BSON document\n");
    // Always send a response even if no command was recognized
    bson_t *reply = bson_new();
    bson_append_double(reply, "ok", -1, 1.0);
    send_op_msg_reply(client_socket, request_id, reply);
    bson_destroy(reply);
    return true;
}

/**
 * @brief Checks if a document with identical content already exists in the collection
 * @param collection The collection to check
 * @param bson_data The BSON data to compare against
 * @param bson_size The size of the BSON data
 * @return true if duplicate content found, false otherwise
 */
static bool has_duplicate_content(collection_t* collection, const uint8_t* bson_data, size_t bson_size) {
    if (!collection || !bson_data) return false;
    
    printf("-> DEBUG: Checking for duplicate content, collection has %d documents\n", collection->document_count);
    
    // Parse the new document to get its content (excluding _id)
    bson_t* new_doc = bson_new_from_data(bson_data, bson_size);
    if (!new_doc) {
        printf("-> DEBUG: Failed to parse new document BSON\n");
        return false;
    }
    
    // Iterate through existing documents and compare content
    for (int i = 0; i < collection->document_count; i++) {
        bson_t* existing_doc = bson_new_from_data(collection->documents[i].data, collection->documents[i].data_len);
        if (!existing_doc) {
            printf("-> DEBUG: Failed to parse existing document %d BSON\n", i);
            continue;
        }
        
        // Compare documents field by field, excluding _id
        bool is_duplicate = true;
        bson_iter_t new_iter, existing_iter;
        
        if (bson_iter_init(&new_iter, new_doc) && bson_iter_init(&existing_iter, existing_doc)) {
            while (bson_iter_next(&new_iter)) {
                const char* key = bson_iter_key(&new_iter);
                
                // Skip _id field
                if (strcmp(key, "_id") == 0) {
                    continue;
                }
                
                // Check if the key exists in existing document
                bson_iter_t temp_iter;
                if (!bson_iter_init_find(&temp_iter, existing_doc, key)) {
                    is_duplicate = false;
                    break;
                }
                
                // Compare values
                bson_type_t new_type = bson_iter_type(&new_iter);
                bson_type_t existing_type = bson_iter_type(&temp_iter);
                
                if (new_type != existing_type) {
                    is_duplicate = false;
                    break;
                }
                
                // Compare values based on type
                switch (new_type) {
                    case BSON_TYPE_UTF8: {
                        const char* new_val = bson_iter_utf8(&new_iter, NULL);
                        const char* value = bson_iter_utf8(&temp_iter, NULL);
                        if (!new_val || !value || strcmp(new_val, value) != 0) {
                            is_duplicate = false;
                            goto break_outer;
                        }
                        break;
                    }
                    case BSON_TYPE_INT32: {
                        int32_t new_val = bson_iter_int32(&new_iter);
                        int32_t value = bson_iter_int32(&temp_iter);
                        if (new_val != value) {
                            is_duplicate = false;
                            goto break_outer;
                        }
                        break;
                    }
                    case BSON_TYPE_INT64: {
                        int64_t new_val = bson_iter_int64(&new_iter);
                        int64_t value = bson_iter_int64(&temp_iter);
                        if (new_val != value) {
                            is_duplicate = false;
                            goto break_outer;
                        }
                        break;
                    }
                    case BSON_TYPE_DOUBLE: {
                        double new_val = bson_iter_double(&new_iter);
                        double value = bson_iter_double(&temp_iter);
                        if (new_val != value) {
                            is_duplicate = false;
                            goto break_outer;
                        }
                        break;
                    }
                    case BSON_TYPE_BOOL: {
                        bool new_val = bson_iter_bool(&new_iter);
                        bool value = bson_iter_bool(&temp_iter);
                        if (new_val != value) {
                            is_duplicate = false;
                            goto break_outer;
                        }
                        break;
                    }
                    default:
                        // For other types, assume they're different
                        is_duplicate = false;
                        goto break_outer;
                }
            }
            
            // Also check if existing document has extra fields not in new document
            if (is_duplicate) {
                bson_iter_t temp_iter;
                if (bson_iter_init(&temp_iter, existing_doc)) {
                    while (bson_iter_next(&temp_iter)) {
                        const char* key = bson_iter_key(&temp_iter);
                        if (strcmp(key, "_id") == 0) {
                            continue;
                        }
                        
                        if (!bson_iter_init_find(&new_iter, new_doc, key)) {
                            is_duplicate = false;
                            break;
                        }
                    }
                }
            }
        }
        
        break_outer:
        bson_destroy(existing_doc);
        
        if (is_duplicate) {
            printf("-> DEBUG: Duplicate content found at index %d\n", i);
            bson_destroy(new_doc);
            return true;
        }
    }
    
    bson_destroy(new_doc);
    printf("-> DEBUG: No duplicate content found\n");
    return false;
}