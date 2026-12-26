#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <poll.h>
#include <signal.h>
#include <errno.h>
#include <time.h>

#define PORT 8080
#define MAX_CLIENTS 32
#define BUFFER_SIZE 1024
#define NAME_LEN 32
#define HISTORY_SIZE 10
#define MAX_MSG_LEN (BUFFER_SIZE + NAME_LEN + 24)

volatile sig_atomic_t keep_running = 1;

char history[HISTORY_SIZE][MAX_MSG_LEN];
int hist_count = 0;
int hist_head = 0;

void handle_sigint(int sig) {
  (void)sig;
  keep_running = 0;
}

// Loop until all `len` bytes are written or an error occurs
int send_all(int fd, const void *buf, size_t len) {
  const char *ptr = (const char *)buf;
  size_t total = 0;
  while (total < len) {
    ssize_t sent = send(fd, ptr + total, len - total, MSG_NOSIGNAL);
    if (sent <= 0) return -1;
    total += sent;
  }
  return 0;
}
// Loop until all `len` bytes are read, returning <= 0 on disconnect/error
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
// Send a [4-byte length][payload] frame
int send_frame(int fd, const char *msg) {
  uint32_t len = (uint32_t)strlen(msg);
  uint32_t net_len = htonl(len);
  if (send_all(fd, &net_len, sizeof(net_len)) < 0) return -1;
  return send_all(fd, msg, len);
}
// Receive a [4-byte length][payload] frame into `buf`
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

int is_username_taken(char usernames[][NAME_LEN], int nfds, const char *name) {
  for (int j = 1; j < nfds; j++) {
    if (strcasecmp(usernames[j], name) == 0) {
      return 1;
    }
  }
  return 0;
}

void get_timestamp(char *buf, size_t size) {
  time_t now = time(NULL);
  struct tm *tm_info = localtime(&now);
  if (tm_info) {
    strftime(buf, size, "[%H:%M:%S]", tm_info);
  } else {
    snprintf(buf, size, "[00:00:00]");
  }
}

// Push a single line into the in-memory ring buffer only
void push_history_buffer(const char *msg) {
  strncpy(history[hist_head], msg, MAX_MSG_LEN - 1);
  history[hist_head][MAX_MSG_LEN - 1] = '\0';
  hist_head = (hist_head + 1) % HISTORY_SIZE;
  if (hist_count < HISTORY_SIZE) {
    hist_count++;
  }
}

void add_history(const char *msg) {
  push_history_buffer(msg);
  // append to chat.log on disk
  FILE *log_file = fopen("chat.log", "a");
  if (log_file) {
    fprintf(log_file, "%s", msg);
    fclose(log_file);
  }
}

// Optionally load the last HISTORY_SIZE lines from chat.log on startup
void load_history(void) {
  FILE *log_file = fopen("chat.log", "r");
  if (!log_file) {
    // chat.log doesn't exist or was deleted; start cleanly with empty history.
    return;
  }

  char line[MAX_MSG_LEN];
  while (fgets(line, sizeof(line), log_file)) {
    if (line[0] == '\n' || line[0] == '\0') continue;
    push_history_buffer(line);
  }

  fclose(log_file);
  if (hist_count > 0) {
    printf("Loaded %d message(s) from chat.log.\n", hist_count);
  }
}

void send_history(int client_fd) {
  if (hist_count == 0) return;

  send_frame(client_fd, "*** Recent chat history ***\n");
  int start = (hist_head - hist_count + HISTORY_SIZE) % HISTORY_SIZE;
  for (int i = 0; i < hist_count; i++) {
    int idx = (start + i) % HISTORY_SIZE;
    send_frame(client_fd, history[idx]);
  }
  send_frame(client_fd, "*** End of history ***\n");
}

void broadcast(struct pollfd *fds, int nfds, int sender_idx, const char *msg) {
  size_t len = strlen(msg);
  for (int j = 1; j < nfds; j++) {
    if (j != sender_idx) {
      send_frame(fds[j].fd, msg);
    }
  }
}

void handle_command(struct pollfd *fds, char usernames[][NAME_LEN], int nfds,int sender_idx, char *cmd) {
  cmd[strcspn(cmd, "\r\n")] = '\0';

  if (strcmp(cmd, "/list") == 0) {
    char reply[BUFFER_SIZE];
    int offset = snprintf(reply, sizeof(reply), "*** Online users (%d):", nfds - 1);

    for (int j = 1; j < nfds; j++) {
      offset += snprintf(reply + offset, sizeof(reply) - offset, "%s%s", usernames[j], (j < nfds - 1) ? ", " : "");
    }
    snprintf(reply + offset, sizeof(reply) - offset, " ***\n");
    send_frame(fds[sender_idx].fd, reply);
  } else if (strncmp(cmd, "/msg ", 5) == 0) {
    char *target = cmd + 5;
    char *space = strchr(target, ' ');

    if (!space || *(space + 1) == '\0') { 
      send_frame(fds[sender_idx].fd, "*** Usage: /msg <username> <message> ***\n");
      return;
    }
    *space = '\0';
    char *text = space + 1;

    int target_idx = -1;

    for (int j = 1; j < nfds; j++) {
      if (strcmp(usernames[j], target) == 0) {
        target_idx = j;
        break;
      }
    }
    if (target_idx == -1) {
      char err[128];
      snprintf(err, sizeof(err), "*** User '%s' not found ***\n", target);
      send_frame(fds[sender_idx].fd, err);
    } else {
      char ts[16];
      get_timestamp(ts, sizeof(ts));

      char pm[BUFFER_SIZE];
      snprintf(pm, sizeof(pm), "%s [PM from %s]: %s\n", ts, usernames[sender_idx], text);
      send_frame(fds[target_idx].fd, pm);
      
      char confirm[BUFFER_SIZE];
      snprintf(confirm, sizeof(confirm), "%s [PM to %s]: %s\n", ts, usernames[target_idx], text);
      send_frame(fds[sender_idx].fd, confirm);
    }
  } else if (strncmp(cmd, "/nick ", 6) == 0 || strcmp(cmd, "/nick") == 0) { 
    char *new_name = (strlen(cmd) > 6) ? cmd + 6 : "";
    while (*new_name ==  ' ') new_name++;

    if (*new_name == '\0') {
      send_frame(fds[sender_idx].fd, "*** Usage: /nick <newname> ***\n");
    } else if (strlen(new_name) >= NAME_LEN) {
      char err[128];
      snprintf(err, sizeof(err), "*** Error: Username must be under %d characters. ***\n", NAME_LEN);
      send_frame(fds[sender_idx].fd, err);
    } else if (strchr(new_name, ' ') != NULL) {
      send_frame(fds[sender_idx].fd, "*** Error: Usernames cannot contain spaces ***\n");
    } else if (strcmp(usernames[sender_idx], new_name) == 0) {
      send_frame(fds[sender_idx].fd, "*** Error: You are already using that username ***\n");
    } else if (strcasecmp(usernames[sender_idx], new_name) != 0 && is_username_taken(usernames, nfds, new_name)) {
      send_frame(fds[sender_idx].fd, "*** Error: Username is already taken. ***\n");
    } else {
      char old_name[NAME_LEN];
      strcpy(old_name, usernames[sender_idx]);

      strncpy(usernames[sender_idx], new_name, NAME_LEN - 1);
      usernames[sender_idx][NAME_LEN - 1] = '\0';

      char notice[128];
      snprintf(notice, sizeof(notice), "*** %s is now known as %s ***\n", old_name, usernames[sender_idx]);
      printf("%s", notice);
      broadcast(fds, nfds, 0, notice);
    }
  } else {
    send_frame(fds[sender_idx].fd, "*** Unknown command. Available: /list, /msg <user> <text>, /nick <name> /quit ***\n");
  }
}

int main() {
  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0) {
    perror("socket");
    exit(EXIT_FAILURE);
  }

  int opt = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = htons(PORT);

  if (bind(server_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    perror("bind failed");
    close(server_fd);
    exit(EXIT_FAILURE);
  }

  if (listen(server_fd, 10) < 0)  {
    perror("listen");
    close(server_fd);
    exit(EXIT_FAILURE);
  }

  struct sigaction sa;
  memset(&sa, 0, sizeof(sa));
  sa.sa_handler = handle_sigint;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;
  if (sigaction(SIGINT, &sa, NULL) < 0) {
    perror("sigaction");
    close(server_fd);
    exit(EXIT_FAILURE);
  }

  struct pollfd fds[MAX_CLIENTS + 1];
  char usernames[MAX_CLIENTS + 1][NAME_LEN];
  fds[0].fd = server_fd;
  fds[0].events = POLLIN;
  int nfds = 1;
  
  load_history();
  printf("Chat server listening on port %d...\n", PORT);
  
  while (keep_running) {
    int ready = poll(fds, nfds, -1);
    if (ready < 0) {
      if (errno == EINTR) break;
      perror("poll");
      break;
    }

    // Check for new incoming messages;
    if (fds[0].revents & POLLIN) {
      int client_fd = accept(server_fd, NULL, NULL);
      if (client_fd >= 0) {
        if (nfds <= MAX_CLIENTS) {
          char name[NAME_LEN];
          ssize_t len = recv_frame(client_fd, name, sizeof(name));

          if (len <= 0) {
            close(client_fd);
          } else {
            name[strcspn(name, "\r\n")] = '\0';

            if (strlen(name) == 0) {
              close(client_fd);
            } else if (strchr(name, ' ') != NULL) {
              send_frame(client_fd, "*** Error: Username cannot contain spaces. ***\n");
              close(client_fd);
            } else if (is_username_taken(usernames, nfds, name)) {
              send_frame(client_fd, "*** Error: Username is already taken. ***\n");
              close(client_fd); 
            } else {
              fds[nfds].fd = client_fd;
              fds[nfds].events = POLLIN;
              strncpy(usernames[nfds], name, NAME_LEN - 1);
              usernames[nfds][NAME_LEN - 1] = '\0';
              
              send_history(client_fd);

              char notice[128];
              snprintf(notice, sizeof(notice), "*** %s joined the chat ***\n", usernames[nfds]);
              printf("%s", notice);
              broadcast(fds, nfds + 1, nfds, notice);

              nfds++;
            }
          }
        } else {
        printf("Server full, rejecting client.\n");
        close(client_fd);
      }
    }
  }
  // Check all connected clients for incoming messages
  for (int i = 1; i < nfds; i++) {
    if (fds[i].revents & POLLIN) {
      char buffer[BUFFER_SIZE];
      ssize_t bytes = recv_frame(fds[i].fd, buffer, sizeof(buffer));

      if (bytes <= 0) {
        char notice[128];
        snprintf(notice, sizeof(notice), "*** %s left the chat ***\n", usernames[i]);
        printf("%s", notice); 
        broadcast(fds, nfds, i, notice);

        close(fds[i].fd);
        // keep fds and usernames aligned when removing client i
        fds[i] = fds[nfds - 1];
        strcpy(usernames[i], usernames[nfds - 1]);
        nfds--;
        i--;
        } else {
          buffer[bytes] = '\0';
          if (buffer[0] == '/') {
            handle_command(fds, usernames, nfds, i, buffer);
          } else {
            char ts[16];
            get_timestamp(ts, sizeof(ts));
            char formatted[MAX_MSG_LEN];
            snprintf(formatted, sizeof(formatted), "%s [%s]: %s", ts, usernames[i], buffer);
            add_history(formatted);
            broadcast(fds, nfds, i, formatted);
          }
        }
      }
    }
  }

  const char *shutdown_msg = "*** Server is shutting down... ****\n";
  printf("\n%s", shutdown_msg);
  broadcast(fds, nfds, 0, shutdown_msg);

  for (int i = 1; i < nfds; i++) {
    close(fds[i].fd);
  }

  close(server_fd);
  printf("All sockets are closed Goodbye!\n");
  return 0;
}

