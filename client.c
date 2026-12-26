#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <pthread.h>

#define PORT 8080
#define BUFFER_SIZE 1024

int send_all(int fd, const void *buf, size_t len) {
  const char *ptr = (const char *)buf;
  size_t total = 0;
  while (total < len) {
    ssize_t sent = send(fd, ptr + total, len - total, 0);
    if (sent <= 0) return -1;
    total += sent;
  }
  return 0;
}

ssize_t recv_all(int fd, void *buf, size_t len) {
  char *ptr = (char *)buf;
  size_t total = 0;
  while (total < len) {
    ssize_t bytes = recv(fd, ptr + total, len - total, 0);
    if (bytes <= 0) return bytes;
    total += bytes;
  }
  return (ssize_t)total;
}

int send_frame(int fd, const char *msg) {
  uint32_t len = (uint32_t)strlen(msg);
  uint32_t net_len = htonl(len);
  if (send_all(fd, &net_len, sizeof(net_len)) < 0) return -1;
  return send_all(fd, msg, len);
}

ssize_t recv_frame(int fd, char *buf, size_t max_len) {
  uint32_t net_len;
  ssize_t hdr = recv_all(fd, &net_len, sizeof(net_len));
  if (hdr <= 0) return hdr;

  uint32_t len = ntohl(net_len);
  if (len >= max_len) return -1;
  
  ssize_t body = recv_all(fd, buf, len);
  if (body <= 0) return body;

  buf[len] = '\0';
  return (ssize_t)len;
}

// 1. Background thread: ONLY receives messages from the server
void *receive_handler(void *arg) {
  int sock = *(int *)arg;
  char buffer[BUFFER_SIZE];

  while (1) {
    ssize_t bytes = recv_frame(sock, buffer, sizeof(buffer));
    if (bytes <= 0) {
      printf("\nDisconnected from server.\n");
      exit(0);
    }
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
  
  // Send a username as a length-prefixed frame
  if (send_frame(sock, username) < 0) {
    perror("send username");
    close(sock);
    exit(EXIT_FAILURE);
  }
  // Send username with newline delimiter for the server handshake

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

    if (send_frame(sock, input) < 0) {
      perror("send");
      break;
    }
  }

  close(sock);
  return 0;
}
