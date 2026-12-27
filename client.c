#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <signal.h>
#include <errno.h>

#define PORT 8080
#define BUFFER_SIZE 2048

// ANSI escape codes for terminal colors
#define CLR_RESET "\033[0m"
#define CLR_BOLD "\033[1m"
#define CLR_CYAN "\033[36m"
#define CLR_GREEN "\033[32m"
#define CLR_YELLOW "\033[33m"
#define CLR_MAGENTA "\033[35m"
#define CLR_DIM "\033[2m"

volatile sig_atomic_t keep_running = 1;

void handle_sigint(int sig) {
  (void)sig;
  keep_running = 0;
}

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

void print_help(void) {
  printf("\r\033[K" CLR_CYAN CLR_BOLD "--- Available Commands ---" CLR_RESET "\n");
  printf("  " CLR_GREEN "/join <#room>" CLR_RESET "        Switch to or create a chat room\n");
  printf("  " CLR_GREEN "/rooms" CLR_RESET "               List all active rooms and user counts\n");
  printf("  " CLR_GREEN "/list" CLR_RESET "                Show online users in your current room\n");
  printf("  " CLR_GREEN "/msg <user> <text>" CLR_RESET "   Send a private direct message\n");
  printf("  " CLR_GREEN "/nick <newname>" CLR_RESET "      Change your username\n");
  printf("  " CLR_GREEN "/help" CLR_RESET "                Show this command reference\n");
  printf("  " CLR_GREEN "/quit" CLR_RESET "                Disconnect and exit (or press Ctrl+C)\n");
  printf(CLR_CYAN CLR_BOLD "--------------------------" CLR_RESET "\n");
}

void print_colored(const char *msg) {
  printf("\r\033[K");

  if (strncmp(msg, "***", 3) == 0) {
    printf(CLR_YELLOW "%s" CLR_RESET, msg);
  } else if (strstr(msg, "[PM from ") != NULL || strstr(msg, "[PM to ") != NULL) {
    printf(CLR_MAGENTA "%s" CLR_RESET, msg);
  } else if (msg[0] == '[') {
    const char *colon = strstr(msg, "]: ");
    const char *first_end = strchr(msg, ']');
    if (first_end && colon && colon > first_end) {
      int ts_len = (int)(first_end - msg + 1);
      int user_len = (int)(colon - first_end);
      printf(CLR_DIM "%.*s" CLR_RESET CLR_GREEN CLR_BOLD "%.*s" CLR_RESET "%s", ts_len, msg, user_len, first_end + 1, colon + 1);
    } else {
      printf("%s", msg);
    }
  } else {
    printf("%s", msg);
  }
  printf(CLR_CYAN "> " CLR_RESET);
  fflush(stdout);
}

// 1. Background thread: ONLY receives messages from the server
void *receive_handler(void *arg) {
  int sock = *(int *)arg;
  char buffer[BUFFER_SIZE];

  while (keep_running) {
    ssize_t bytes = recv_frame(sock, buffer, sizeof(buffer));
    if (bytes <= 0) {
      if (keep_running) {
        printf("\r\033[K" CLR_YELLOW "Disconnected from server." CLR_RESET "\n");
        fflush(stdout);
      }
      exit(0);
    }
    print_colored(buffer);
  }
  return NULL;
}

int main() {
  struct sigaction sa;
  memset(&sa, 0, sizeof(sa));
  sa.sa_handler = handle_sigint;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;
  if (sigaction(SIGINT, &sa, NULL) < 0) {
    perror("sigaction");
    exit(EXIT_FAILURE);
  }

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

  printf(CLR_CYAN "Connected to chat! Type /help for commands or /quit to exit." CLR_RESET "\n");

  pthread_t recv_thread;
  if (pthread_create(&recv_thread, NULL, receive_handler, &sock) != 0) {
    perror("pthread_create");
    close(sock);
    exit(EXIT_FAILURE);
  }
  pthread_detach(recv_thread);

  // 2. Main thread: ONLY reads keyboard input and sends it to the server
  char input[BUFFER_SIZE - 128];

  while (keep_running) {
    printf(CLR_CYAN "> " CLR_RESET);
    fflush(stdout);
    if (!fgets(input, sizeof(input), stdin)) {
      if (!keep_running || errno == EINTR) break;
      break;
    }

    if (strcmp(input, "/quit\n") == 0 || strcmp(input, "/quit\r\n") == 0) {
      break;
    }
    
    if (strcmp(input, "/help\n") == 0 || strcmp(input, "/help\r\n") == 0) {
      print_help();
      continue;
    }

    if (send_frame(sock, input) < 0) {
      perror("send");
      break;
    }
  }
  keep_running = 0;
  close(sock);
  printf("\r\033[K" CLR_YELLOW "Left chat. Goodbye!" CLR_RESET "\n");
  return 0;
}
