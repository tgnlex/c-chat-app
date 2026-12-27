#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <signal.h>
#include <errno.h>
#include <readline/readline.h>
#include <readline/history.h>

#define PORT 8080
#define BUFFER_SIZE 2048

// ANSI escape codes for terminal colors
#define RL_GREEN "\001\033[1;32m\002"
#define RL_CYAN "\001\033[1;36m\002"
#define RL_RESET "\001\033[0m\002"

#define CLR_RESET "\033[0m"
#define CLR_BOLD "\033[1m"

#define CLR_RED "\033[1;31m"
#define CLR_GREEN "\033[1;32m"
#define CLR_YELLOW "\033[1;33m"
#define CLR_MAGENTA "\033[1;35m"
#define CLR_CYAN "\033[1;36m"
#define CLR_DIM "\033[2m"


volatile sig_atomic_t keep_running = 1;
pthread_mutex_t ui_mutex = PTHREAD_MUTEX_INITIALIZER;
int in_readline = 0;
int global_sock = -1;

void handle_sigint(int sig) {
  (void)sig;
  keep_running = 0;

  if (global_sock >= 0) {
    shutdown(global_sock, SHUT_RDWR);
  }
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
  pthread_mutex_lock(&ui_mutex);
  printf("\r\033[K" CLR_CYAN CLR_BOLD "--- Available Commands ---" CLR_RESET "\n");
  printf("  " CLR_GREEN "/join <#room>" CLR_RESET "        Switch to or create a chat room\n");
  printf("  " CLR_GREEN "/rooms" CLR_RESET "               List all active rooms and user counts\n");
  printf("  " CLR_GREEN "/list" CLR_RESET "                Show online users in your current room\n");
  printf("  " CLR_GREEN "/msg <user> <text>" CLR_RESET "   Send a private direct message\n");
  printf("  " CLR_GREEN "/nick <newname>" CLR_RESET "      Change your username\n");
  printf("  " CLR_GREEN "/help" CLR_RESET "                Show this command reference\n");
  printf("  " CLR_GREEN "/quit" CLR_RESET "                Disconnect and exit (or press Ctrl+C)\n");
  printf(CLR_CYAN CLR_BOLD "--------------------------" CLR_RESET "\n");
  pthread_mutex_unlock(&ui_mutex);
}

void print_colored(const char *msg) {
  pthread_mutex_lock(&ui_mutex);

  // Clear current input line
  printf("\r\033[K");

  if (strncmp(msg, "*** Error:", 10) == 0) {
    printf(CLR_RED "%s" CLR_RESET, msg);
  } else if (strncmp(msg, "***", 3) == 0) {
    printf(CLR_YELLOW "%s" CLR_RESET, msg);
  } else if (strstr(msg, "[PM from ") != NULL || strstr(msg, "[PM to ") != NULL) {
    printf(CLR_MAGENTA "%s" CLR_RESET, msg);
  } else if (msg[0] == '[') {
    const char *colon = strstr(msg, "]: ");
    const char *first_end = strchr(msg, ']');
    if (first_end && colon && colon > first_end) {
      int ts_len = (int)(first_end - msg + 1);
      int user_len = (int)(colon - first_end + 1); // Includes ':'
      printf(CLR_CYAN "%.*s" CLR_RESET CLR_GREEN "%.*s" CLR_RESET "%s",
             ts_len, msg, user_len, first_end + 1, colon + 2);
    } else {
      printf("%s", msg);
    }
  } else {
    printf("%s", msg);
  }

  size_t len = strlen(msg);
  if (len > 0 && msg[len - 1] != '\n') {
    printf("\n");
  }

  // Redraw prompt and any text currently in readline's buffer
  if (in_readline) {
    printf(CLR_CYAN "> " CLR_RESET "%s", rl_line_buffer ? rl_line_buffer : "");
  }

  fflush(stdout);
  pthread_mutex_unlock(&ui_mutex);
}

// 1. Background thread: ONLY receives messages from the server
void *receive_handler(void *arg) {
  int sock = *(int *)arg;
  char buffer[BUFFER_SIZE];

  while (keep_running) {
    ssize_t bytes = recv_frame(sock, buffer, sizeof(buffer));
    if (bytes <= 0) {
      if (keep_running) {
        pthread_mutex_lock(&ui_mutex);
        printf("\r\033[K" CLR_YELLOW "Disconnected from server." CLR_RESET "\n");
        pthread_mutex_unlock(&ui_mutex);
      }
      // Restore terminal state before exiting from background thread
      rl_cleanup_after_signal();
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
    return 1;
  }
  
  // Prevent readline from installing its own SIGINT handler that overrides ours
  rl_catch_signals = 0;

  char username[32];
  printf("Enter your username: ");
  if (!fgets(username, sizeof(username), stdin)) return 1;
  username[strcspn(username, "\n")] = '\0';

  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock < 0) {
    perror("socket");
    exit(EXIT_FAILURE);
  }
  global_sock = sock;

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
  
  const char *prompt = RL_CYAN "> " RL_RESET;

  // 2. Main thread: ONLY reads keyboard input and sends it to the server

  while (keep_running) {
    pthread_mutex_lock(&ui_mutex);
    in_readline = 1;
    pthread_mutex_unlock(&ui_mutex);

    char *line = readline(prompt);
    
    pthread_mutex_lock(&ui_mutex);
    in_readline = 0;
    pthread_mutex_unlock(&ui_mutex);

    if (!line || !keep_running) {
      free(line);
      break;
    }
    // Skip empty lines 
    if (line[0] == '\0') {
      free(line);
      continue;
    }

    // Save non-empty input to Up/Down arrow history
    add_history(line);

   if (strcmp(line, "/quit") == 0) {
      free(line);
      break;
   }
   if (strcmp(line, "/help") == 0) {
      print_help();
      free(line);
      continue;
   }
   // Append newline to match server's expected message formatting
   char outgoing[BUFFER_SIZE - 128];
   snprintf(outgoing, sizeof(outgoing), "%s\n", line);
   free(line);

    if (send_frame(sock, outgoing) < 0) {
      perror("send");
      break;
    }
  }
  keep_running = 0;
  rl_cleanup_after_signal();
  shutdown(sock, SHUT_RDWR);
  close(sock);
  printf("\r\033[K" CLR_YELLOW "Left chat. Goodbye!" CLR_RESET "\n");
  return 0;
}
