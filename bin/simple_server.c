#include <stdio.h>
#include <stdlib.h>
#include <signal.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <pthread.h>
#include <errno.h>
#include <string.h>
#include "../src/mongodb_server/mongodb_server.h"

volatile sig_atomic_t shutdown_requested = 0;

void signal_handler(int sig) {
    shutdown_requested = 1;
    printf("\n🛑 Shutdown signal received, gracefully stopping server...\n");
    fflush(stdout);
}

int main() {
    printf("🚀 AI MongoDB Server v1.0.1 (Updated via Makefile)\n");
    printf("📅 Built: %s %s\n", __DATE__, __TIME__);
    printf("🌐 Starting server on port 27017...\n");
    fflush(stdout);

    // Initialize persistent storage
    extern void init_persistent_storage(void);
    init_persistent_storage();
    printf("📦 Persistent storage initialized\n");
    fflush(stdout);

    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    int server_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (server_socket < 0) {
        perror("❌ Socket creation failed");
        return 1;
    }

    int opt = 1;
    if (setsockopt(server_socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("❌ setsockopt failed");
        close(server_socket);
        return 1;
    }

    struct sockaddr_in server_addr;
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(27017);

    if (bind(server_socket, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("❌ Bind failed");
        close(server_socket);
        return 1;
    }

    if (listen(server_socket, 10) < 0) {
        perror("❌ Listen failed");
        close(server_socket);
        return 1;
    }

    printf("✅ Server listening on port 27017\n");
    printf("📂 Logs will be written to logs/ directory\n");
    fflush(stdout);

    while (!shutdown_requested) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        
        int client_socket = accept(server_socket, (struct sockaddr*)&client_addr, &client_len);
        if (client_socket < 0) {
            if (!shutdown_requested) {
                perror("❌ Accept failed");
            }
            continue;
        }

        pthread_t thread;
        int* client_sock_ptr = malloc(sizeof(int));
        *client_sock_ptr = client_socket;
        
        if (pthread_create(&thread, NULL, mongodb_client_handler, client_sock_ptr) != 0) {
            perror("❌ Thread creation failed");
            close(client_socket);
            free(client_sock_ptr);
        } else {
            pthread_detach(thread);
        }
    }

    close(server_socket);
    printf("✅ Server shutdown complete\n");
    return 0;
}
