#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>
#include <fcntl.h>
#include <time.h>
#include <arpa/inet.h>
#include <poll.h>
#include <signal.h>
#include <errno.h>


#define PORT 8080
#define MAX_CLIENTS 32
#define BUFFER_SIZE 1024
#define NAME_LEN 32
#define HISTORY_SIZE 10
#define MAX_MSG_LEN (BUFFER_SIZE + NAME_LEN + 24)
#define CLIENT_BUF_SIZE (MAX_MSG_LEN * 2)

typedef struct {
  char username[NAME_LEN];
  int registered; // 0 = waiting for initial username frame, 1 = active user
  char in_buf[CLIENT_BUF_SIZE];
  size_t in_len;
} ClientState;

volatile sig_atomic_t keep_running = 1;

char history[HISTORY_SIZE][MAX_MSG_LEN];
int hist_count = 0;
int hist_head = 0;

void handle_sigint(int sig) {
  (void)sig;
  keep_running = 0;
}

int set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0) return -1;
  return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

// Loop until all `len` bytes are written or an error occurs
int send_all(int fd, const void *buf, size_t len) {
  const char *ptr = (const char *)buf;
  size_t total = 0;
  while (total < len) {
    ssize_t sent = send(fd, ptr + total, len - total, MSG_NOSIGNAL);
    if (sent < 0) {
      if (errno == EINTR) continue;
      return -1;
    }
    if (sent == 0) return -1;
    total += sent;
  }
  return 0;
}

int send_frame(int fd, const char *msg) {
  uint32_t len = (uint32_t)strlen(msg);
  uint32_t net_len = htonl(len);
  if (send_all(fd, &net_len, sizeof(net_len)) < 0) return -1;
  return send_all(fd, msg, len);
}


int is_username_taken(ClientState *clients, int nfds, const char *name) {
  for (int j = 1; j < nfds; j++) {
    if (clients[j].registered && strcasecmp(clients[j].username, name) == 0) {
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

void broadcast(struct pollfd *fds, ClientState *clients, int nfds, int sender_idx, const char *msg) {
  for (int j = 1; j < nfds; j++) {
    if (j != sender_idx && clients[j].registered) {
      send_frame(fds[j].fd, msg);
    }
  }
}

void remove_client(struct pollfd *fds, ClientState *clients, int *nfds, int idx) {
  if (clients[idx].registered) {
    char notice[128];
    snprintf(notice, sizeof(notice), "*** %s has left the chat. ***\n", clients[idx].username);
    printf("%s", notice);
    broadcast(fds, clients, *nfds, idx, notice);
  }

  close(fds[idx].fd);
  fds[idx] = fds[*nfds - 1];
  clients[idx] = clients[*nfds - 1];
  (*nfds)--;
}

void handle_command(struct pollfd *fds, ClientState *clients, int nfds,int sender_idx, char *cmd) {
  cmd[strcspn(cmd, "\r\n")] = '\0';

  if (strcmp(cmd, "/list") == 0) {
    char reply[BUFFER_SIZE];
    int active_count = 0;
    for (int j = 1; j < nfds; j++) {
      if (clients[j].registered) active_count++;
    }
    
    int offset = snprintf(reply, sizeof(reply) - offset, "*** Online users (%d): ***\n", active_count);
    int printed = 0;
    for (int j = 1; j < nfds; j++) {
      if (!clients[j].registered) continue;
      offset += snprintf(reply + offset, sizeof(reply) - offset, "%s%s", clients[j].username, (++printed < active_count) ? ", " : "");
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
      if (clients[j].registered && strcasecmp(clients[j].username, target) == 0) {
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

      char pm[MAX_MSG_LEN];
      snprintf(pm, sizeof(pm), "%s [PM from %s]: %s\n", ts, clients[sender_idx].username, text);
      send_frame(fds[target_idx].fd, pm);
      
      char confirm[MAX_MSG_LEN];
      snprintf(confirm, sizeof(confirm), "%s [PM to %s]: %s\n", ts, clients[target_idx].username, text);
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
    } else if (strcmp(clients[sender_idx].username, new_name) == 0) {
      send_frame(fds[sender_idx].fd, "*** Error: You are already using that username ***\n");
    } else if (strcasecmp(clients[sender_idx].username, new_name) != 0 && is_username_taken(clients, nfds, new_name)) {
      send_frame(fds[sender_idx].fd, "*** Error: Username is already taken. ***\n");
    } else {
      char old_name[NAME_LEN];
      strcpy(old_name, clients[sender_idx].username);

      strncpy(clients[sender_idx].username, new_name, NAME_LEN - 1);
      clients[sender_idx].username[NAME_LEN - 1] = '\0';

      char notice[128];
      snprintf(notice, sizeof(notice), "*** %s is now known as %s ***\n", old_name, clients[sender_idx].username);
      printf("%s", notice);
      broadcast(fds, clients, nfds, 0, notice);
    }
  } else {
    send_frame(fds[sender_idx].fd, "*** Unknown command. Available: /list, /msg <user> <text>, /nick <name> /quit ***\n");
  }
}

int process_client_frame(struct pollfd *fds, ClientState *clients, int nfds, int idx, char *msg) {
  if (!clients[idx].registered) {
    msg[strcspn(msg, "\r\n")] = '\0';

    if (strlen(msg) == 0) {
      return -1;
    } else if (strlen(msg) >= NAME_LEN) {
      char err[128];
      snprintf(err, sizeof(err), "*** Error: Username must be under %d characters. ***\n", NAME_LEN); 
      send_frame(fds[idx].fd, err);
      return -1;
    } else if (strchr(msg, ' ') != NULL) {
      send_frame(fds[idx].fd, "*** Error: Username cannot contain spaces. ***\n");
      return -1;
    } else if (is_username_taken(clients, nfds, msg)) {
      send_frame(fds[idx].fd, "*** Error: Username is already taken. ***\n");
      return -1;
    }

    strncpy(clients[idx].username, msg, NAME_LEN - 1);
    clients[idx].username[NAME_LEN - 1] = '\0';
    clients[idx].registered = 1;

    send_history(fds[idx].fd);

    char notice[128];
    snprintf(notice, sizeof(notice), "*** %s joined the chat ***\n", clients[idx].username);   
    printf("%s", notice);
    broadcast(fds, clients, nfds, idx, notice);
    return 0;
  }

  if (msg[0] == '/') {
    handle_command(fds, clients, nfds, idx, msg);
  } else {
    char ts[16];
    get_timestamp(ts, sizeof(ts));

    char formatted[MAX_MSG_LEN];
    snprintf(formatted, sizeof(formatted), "%s [%s]: %s", ts, clients[idx].username, msg);
    add_history(formatted);
    broadcast(fds, clients, nfds, idx, formatted);
  }
  return 0;
}

int main() {
  int server_fd = socket(AF_INET, SOCK_STREAM, 0);

  if (server_fd < 0) {
    perror("socket");
    exit(EXIT_FAILURE);
  }

  int opt = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
  set_nonblocking(server_fd);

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
  ClientState clients[MAX_CLIENTS + 1];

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

    // Accept new incoming connections without blocking on handshake;
    if (fds[0].revents & POLLIN) {
      while (1) {
        int client_fd = accept(server_fd, NULL, NULL);
        if (client_fd < 0) {
          if (errno == EAGAIN || errno == EWOULDBLOCK) break;
          perror("accept");
          break;
        }
        if (nfds <= MAX_CLIENTS) {
          set_nonblocking(client_fd);
          fds[nfds].fd = client_fd;
          fds[nfds].events = POLLIN;
          memset(&clients[nfds], 0, sizeof(ClientState));
          nfds++;
        } else {
          printf("Server full, rejecting client.\n");
          close(client_fd);
        }
      }
    }
    // Check all connected clients for incoming messages
    for (int i = 1; i < nfds; i++) {
      if (fds[i].revents & (POLLIN | POLLHUP | POLLERR)) {
        int disconnect = 0;
        while (1) {
          size_t space = CLIENT_BUF_SIZE - clients[i].in_len;
          if (space == 0) {
            disconnect = 1;
            break;
          }

          ssize_t n = recv(fds[i].fd, clients[i].in_buf + clients[i].in_len, space, 0);
          if (n > 0) {
            clients[i].in_len += (size_t)n;
          } else if (n == 0) {
            disconnect = 1;
            break;
          } else {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            disconnect = 1;
            break;
          }
        }
        while(!disconnect && clients[i].in_len >= 4) {
          uint32_t net_len;
          memcpy(&net_len, clients[i].in_buf, sizeof(net_len));
          uint32_t frame_len = ntohl(net_len);

          if (frame_len >= MAX_MSG_LEN) {
            disconnect = 1;
            break;
          }

          if (clients[i].in_len < 4 + frame_len) {
            break;
          }

          char msg[MAX_MSG_LEN];
          memcpy(msg, clients[i].in_buf + 4, frame_len);
          msg[frame_len] = '\0';

          size_t consumed = 4 + frame_len;
          memmove(clients[i].in_buf, clients[i].in_buf + consumed, clients[i].in_len - consumed);
          clients[i].in_len -= consumed;

          if (process_client_frame(fds, clients, nfds, i, msg) < 0) {
            disconnect = 1;
            break;
          }
        }
        
        if (disconnect) {
          remove_client(fds, clients, &nfds, i);
          i--;
        }
      }
    }
  }
  const char *shutdown_msg = "*** Server is shutting down... ****\n";
  printf("\n%s", shutdown_msg);
  broadcast(fds, clients, nfds, 0, shutdown_msg);

  for (int i = 1; i < nfds; i++) {
    close(fds[i].fd);
  }

  close(server_fd);
  printf("All sockets are closed Goodbye!\n");
  return 0;
}

