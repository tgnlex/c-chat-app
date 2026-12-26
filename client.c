#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <pthread.h>

#define PORT 8080
#define BUFFER_SIZE 1024

// 1. Background thread: ONLY receives messages from the server
void *receive_handler(void *arg) {
  int sock = *(int *)arg;
  char buffer[BUFFER_SIZE];

  while (1) {
    ssize_t bytes = recv(sock, buffer, sizeof(buffer) - 1, 0);
    if (bytes <= 0) {
      printf("\nDisconnected from server.\n");
      exit(0);
    }
    buffer[bytes] = '\0';
    printf("\r\033[K%s> ", buffer);
    fflush(stdout);
  }
  return NULL;
}

int main() {
  char username[32];
  printf("Enter your username: ");
  if (!fgets(username, sizeof(username), stdin)) return 1;
  username[strcspn(username, "\n")] = '\0';

  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock < 0) {
    perror("socket");
    exit(EXIT_FAILURE);
  }

  struct sockaddr_in server_addr = {
    .sin_family = AF_INET,
    .sin_port = htons(PORT)
  };
  inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr);

  if (connect(sock, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
    perror("connect");
    close(sock);
    exit(EXIT_FAILURE);
  }

  // Send username with newline delimiter for the server handshake
  char handshake[64];
  snprintf(handshake, sizeof(handshake), "%s\n", username);
  if (send(sock, handshake, strlen(handshake), 0) < 0) {
    perror("send username");
    close(sock);
    exit(EXIT_FAILURE);
  }

  printf("Connected to chat! Type messages, /list, /msg <user> <text>, or /quit.\n");

  pthread_t recv_thread;
  if (pthread_create(&recv_thread, NULL, receive_handler, &sock) != 0) {
    perror("pthread_create");
    close(sock);
    exit(EXIT_FAILURE);
  }
  pthread_detach(recv_thread);

  // 2. Main thread: ONLY reads keyboard input and sends it to the server
  char input[BUFFER_SIZE - 64];

  while (1) {
    printf("> ");
    fflush(stdout);
    if (!fgets(input, sizeof(input), stdin)) break;

    if (strcmp(input, "/quit\n") == 0) break;

    if (send(sock, input, strlen(input), 0) < 0) {
      perror("send");
      break;
    }
  }

  close(sock);
  return 0;
}
