#include "common.h"

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

typedef struct {
    int socket_fd;
    int client_id;
    role_t role;
    char login_name[MAX_NAME_LEN];
    atomic_int running;
    pthread_mutex_t io_mutex;
} client_context_t;

const char *role_to_string(role_t role) {
    switch (role) {
    case ROLE_ADMIN:
        return "Admin";
    case ROLE_USER:
        return "User";
    case ROLE_GUEST:
        return "Guest";
    default:
        return "Invalid";
    }
}

const char *command_to_string(command_type_t command) {
    switch (command) {
    case CMD_VIEW_STATUS:
        return "VIEW_STATUS";
    case CMD_REQUEST_DOCK:
        return "REQUEST_DOCK";
    case CMD_UPDATE_SHIP_STATUS:
        return "UPDATE_SHIP_STATUS";
    case CMD_APPROVE_DOCK:
        return "APPROVE_DOCK";
    case CMD_BROADCAST_MESSAGE:
        return "BROADCAST_MESSAGE";
    case CMD_LOGOUT:
        return "LOGOUT";
    case CMD_ADMIN_ASSIGN_DOCK:
        return "ADMIN_ASSIGN_DOCK";
    case CMD_ADMIN_KICK_SHIP:
        return "ADMIN_KICK_SHIP";
    case CMD_NONE:
    default:
        return "NONE";
    }
}

int is_command_allowed(role_t role, command_type_t command) {
    switch (role) {
    case ROLE_ADMIN:
        return (command == CMD_VIEW_STATUS ||
                command == CMD_APPROVE_DOCK ||
                command == CMD_BROADCAST_MESSAGE ||
                command == CMD_ADMIN_ASSIGN_DOCK ||
                command == CMD_ADMIN_KICK_SHIP ||
                command == CMD_LOGOUT);
    case ROLE_USER:
        return (command == CMD_VIEW_STATUS ||
                command == CMD_REQUEST_DOCK ||
                command == CMD_UPDATE_SHIP_STATUS ||
                command == CMD_LOGOUT);
    case ROLE_GUEST:
        return (command == CMD_VIEW_STATUS || command == CMD_LOGOUT);
    default:
        return 0;
    }
}

void init_packet(terminal_packet_t *packet, message_type_t type) {
    if (packet == NULL) {
        return;
    }

    memset(packet, 0, sizeof(*packet));
    packet->magic = PROTOCOL_MAGIC;
    packet->msg_type = type;
}

int send_all(int fd, const void *buf, size_t len) {
    const char *ptr = (const char *)buf;
    size_t sent = 0;

    while (sent < len) {
        ssize_t n = send(fd, ptr + sent, len - sent, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (n == 0) {
            return -1;
        }
        sent += (size_t)n;
    }

    return 0;
}

int recv_all(int fd, void *buf, size_t len) {
    char *ptr = (char *)buf;
    size_t total = 0;

    while (total < len) {
        ssize_t n = recv(fd, ptr + total, len - total, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (n == 0) {
            return 0;
        }
        total += (size_t)n;
    }

    return 1;
}

int send_packet(int fd, const terminal_packet_t *packet) {
    if (packet == NULL) {
        errno = EINVAL;
        return -1;
    }
    return send_all(fd, packet, sizeof(*packet));
}

int recv_packet(int fd, terminal_packet_t *packet) {
    if (packet == NULL) {
        errno = EINVAL;
        return -1;
    }
    return recv_all(fd, packet, sizeof(*packet));
}

static void safe_print(client_context_t *ctx, const char *fmt, ...) {
    va_list args;

    pthread_mutex_lock(&ctx->io_mutex);
    va_start(args, fmt);
    vprintf(fmt, args);
    va_end(args);
    fflush(stdout);
    pthread_mutex_unlock(&ctx->io_mutex);
}

static void trim_newline(char *text) {
    size_t n;

    if (text == NULL) {
        return;
    }

    n = strcspn(text, "\n");
    text[n] = '\0';
}

static void flush_stdin_rest(void) {
    int ch;
    while ((ch = getchar()) != '\n' && ch != EOF) {
        ;
    }
}

static int read_line(char *out, size_t out_len) {
    if (out == NULL || out_len == 0) {
        return -1;
    }

    if (fgets(out, (int)out_len, stdin) == NULL) {
        return -1;
    }

    if (strchr(out, '\n') == NULL) {
        flush_stdin_rest();
    }

    trim_newline(out);
    return 0;
}

static int parse_int(const char *text, int *value_out) {
    char *end = NULL;
    long v;

    if (text == NULL || value_out == NULL) {
        return -1;
    }

    errno = 0;
    v = strtol(text, &end, 10);
    if (errno != 0 || end == text) {
        return -1;
    }

    while (*end == ' ' || *end == '\t') {
        ++end;
    }
    if (*end != '\0') {
        return -1;
    }

    if (v < INT_MIN || v > INT_MAX) {
        return -1;
    }

    *value_out = (int)v;
    return 0;
}

static role_t role_from_login(const char *login_name) {
    if (login_name == NULL) {
        return ROLE_INVALID;
    }

    if (strncmp(login_name, "admin_", 6) == 0) {
        return ROLE_ADMIN;
    }
    if (strncmp(login_name, "ship_", 5) == 0) {
        return ROLE_USER;
    }
    if (strncmp(login_name, "guest_", 6) == 0) {
        return ROLE_GUEST;
    }

    return ROLE_INVALID;
}

static void print_menu_for_role(client_context_t *ctx) {
    pthread_mutex_lock(&ctx->io_mutex);
    printf("\n=== Maritime Command Terminal (%s: %s) ===\n",
           role_to_string(ctx->role),
           ctx->login_name);

    if (ctx->role == ROLE_ADMIN) {
        printf("1. View Docking Bay Status\n");
        printf("2. Approve Docking (record note)\n");
        printf("3. Assign Specific Ship To Bay\n");
        printf("4. Kick Ship Out Of Port\n");
        printf("5. Broadcast Global Message\n");
        printf("6. Logout\n");
    } else if (ctx->role == ROLE_USER) {
        printf("1. View Docking Bay Status\n");
        printf("2. Request Docking Bay\n");
        printf("3. Update Ship Status\n");
        printf("4. Logout\n");
    } else if (ctx->role == ROLE_GUEST) {
        printf("1. View Docking Bay Status\n");
        printf("2. Logout\n");
    }

    printf("menu> ");
    fflush(stdout);
    pthread_mutex_unlock(&ctx->io_mutex);
}

static int connect_to_server(const char *ip, uint16_t port) {
    int fd;
    struct sockaddr_in addr;

    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        close(fd);
        errno = EINVAL;
        return -1;
    }

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }

    return fd;
}

static int authenticate(client_context_t *ctx) {
    terminal_packet_t req;
    terminal_packet_t resp;
    int rc;

    init_packet(&req, MSG_AUTH_REQUEST);
    req.role = ctx->role;
    strncpy(req.login_name, ctx->login_name, MAX_NAME_LEN - 1);
    req.login_name[MAX_NAME_LEN - 1] = '\0';

    if (send_packet(ctx->socket_fd, &req) != 0) {
        return -1;
    }

    rc = recv_packet(ctx->socket_fd, &resp);
    if (rc <= 0) {
        return -1;
    }

    if (resp.magic != PROTOCOL_MAGIC) {
        return -1;
    }

    if (resp.msg_type != MSG_AUTH_RESPONSE && resp.msg_type != MSG_COMMAND_RESPONSE) {
        return -1;
    }

    if (resp.status_code != STATUS_OK) {
        fprintf(stderr, "Authentication failed: %s (status=%d)\n", resp.payload, resp.status_code);
        return -1;
    }

    ctx->client_id = resp.client_id;
    return 0;
}

static int send_command(client_context_t *ctx, command_type_t command, int bay_id, const char *payload) {
    terminal_packet_t req;

    if (!is_command_allowed(ctx->role, command)) {
        errno = EPERM;
        return -1;
    }

    init_packet(&req, MSG_COMMAND_REQUEST);
    req.role = ctx->role;
    req.command = command;
    req.client_id = ctx->client_id;
    req.bay_id = bay_id;
    strncpy(req.login_name, ctx->login_name, MAX_NAME_LEN - 1);
    req.login_name[MAX_NAME_LEN - 1] = '\0';

    if (payload != NULL) {
        strncpy(req.payload, payload, MAX_PAYLOAD_LEN - 1);
        req.payload[MAX_PAYLOAD_LEN - 1] = '\0';
    }

    return send_packet(ctx->socket_fd, &req);
}

static void *receiver_thread_main(void *arg) {
    client_context_t *ctx = (client_context_t *)arg;

    while (atomic_load(&ctx->running)) {
        terminal_packet_t packet;
        int rc = recv_packet(ctx->socket_fd, &packet);

        if (rc <= 0) {
            atomic_store(&ctx->running, 0);
            safe_print(ctx, "\n[system] Disconnected from server.\n");
            break;
        }

        if (packet.magic != PROTOCOL_MAGIC) {
            safe_print(ctx, "\n[system] Protocol mismatch from server.\nmenu> ");
            continue;
        }

        if (packet.msg_type == MSG_BROADCAST_EVENT) {
            safe_print(ctx,
                       "\n[BROADCAST][%s:%s] %s\nmenu> ",
                       role_to_string(packet.role),
                       packet.login_name,
                       packet.payload);
            continue;
        }

        if (packet.msg_type == MSG_COMMAND_RESPONSE) {
            safe_print(ctx,
                       "\n[response][%s] status=%d message=\"%s\"\nmenu> ",
                       command_to_string(packet.command),
                       packet.status_code,
                       packet.payload);

            if (packet.command == CMD_LOGOUT) {
                atomic_store(&ctx->running, 0);
                break;
            }
            continue;
        }

        if (packet.msg_type == MSG_SYSTEM_NOTICE) {
            safe_print(ctx, "\n[system-notice] %s\nmenu> ", packet.payload);
            continue;
        }

        safe_print(ctx,
                   "\n[server] message_type=%d text=\"%s\"\nmenu> ",
                   packet.msg_type,
                   packet.payload);
    }

    return NULL;
}

int main(void) {
    client_context_t ctx;
    pthread_t receiver_tid;
    char input[256];
    int logout_requested = 0;

    memset(&ctx, 0, sizeof(ctx));
    pthread_mutex_init(&ctx.io_mutex, NULL);
    atomic_store(&ctx.running, 1);

    ctx.socket_fd = connect_to_server(SERVER_BIND_IP, SERVER_PORT);
    if (ctx.socket_fd < 0) {
        perror("connect_to_server");
        pthread_mutex_destroy(&ctx.io_mutex);
        return EXIT_FAILURE;
    }

    printf("Connected to %s:%d\n", SERVER_BIND_IP, SERVER_PORT);
    printf("Login name rules: admin_*, ship_*, guest_*\n");
    printf("Enter login name: ");
    fflush(stdout);

    if (read_line(input, sizeof(input)) != 0) {
        fprintf(stderr, "Failed to read login name.\n");
        close(ctx.socket_fd);
        pthread_mutex_destroy(&ctx.io_mutex);
        return EXIT_FAILURE;
    }

    strncpy(ctx.login_name, input, MAX_NAME_LEN - 1);
    ctx.login_name[MAX_NAME_LEN - 1] = '\0';
    ctx.role = role_from_login(ctx.login_name);

    if (ctx.role == ROLE_INVALID) {
        fprintf(stderr, "Invalid login prefix. Use admin_*, ship_*, or guest_*.\n");
        close(ctx.socket_fd);
        pthread_mutex_destroy(&ctx.io_mutex);
        return EXIT_FAILURE;
    }

    if (authenticate(&ctx) != 0) {
        close(ctx.socket_fd);
        pthread_mutex_destroy(&ctx.io_mutex);
        return EXIT_FAILURE;
    }

    printf("Authenticated as %s (client_id=%d)\n",
           role_to_string(ctx.role),
           ctx.client_id);

    if (pthread_create(&receiver_tid, NULL, receiver_thread_main, &ctx) != 0) {
        perror("pthread_create");
        close(ctx.socket_fd);
        pthread_mutex_destroy(&ctx.io_mutex);
        return EXIT_FAILURE;
    }

    while (atomic_load(&ctx.running)) {
        int choice = -1;

        if (logout_requested) {
            usleep(50000);
            continue;
        }

        print_menu_for_role(&ctx);
        if (read_line(input, sizeof(input)) != 0) {
            safe_print(&ctx, "\n[system] Input stream closed.\n");
            break;
        }

        if (parse_int(input, &choice) != 0) {
            safe_print(&ctx, "[system] Invalid numeric choice.\n");
            continue;
        }

        if (ctx.role == ROLE_ADMIN) {
            if (choice == 1) {
                if (send_command(&ctx, CMD_VIEW_STATUS, -1, NULL) != 0) {
                    perror("send_command VIEW_STATUS");
                    break;
                }
            } else if (choice == 2) {
                safe_print(&ctx, "Enter approval note: ");
                if (read_line(input, sizeof(input)) != 0) {
                    break;
                }
                if (send_command(&ctx, CMD_APPROVE_DOCK, -1, input) != 0) {
                    perror("send_command APPROVE_DOCK");
                    break;
                }
            } else if (choice == 3) {
                int bay_id;
                char ship_name[MAX_PAYLOAD_LEN];

                safe_print(&ctx, "Enter ship login (ship_*): ");
                if (read_line(ship_name, sizeof(ship_name)) != 0) {
                    break;
                }

                safe_print(&ctx, "Enter bay ID (0-9): ");
                if (read_line(input, sizeof(input)) != 0) {
                    break;
                }
                if (parse_int(input, &bay_id) != 0) {
                    safe_print(&ctx, "[system] Invalid bay ID.\n");
                    continue;
                }

                if (send_command(&ctx, CMD_ADMIN_ASSIGN_DOCK, bay_id, ship_name) != 0) {
                    perror("send_command ADMIN_ASSIGN_DOCK");
                    break;
                }
            } else if (choice == 4) {
                safe_print(&ctx, "Enter ship login to kick (ship_*): ");
                if (read_line(input, sizeof(input)) != 0) {
                    break;
                }
                if (send_command(&ctx, CMD_ADMIN_KICK_SHIP, -1, input) != 0) {
                    perror("send_command ADMIN_KICK_SHIP");
                    break;
                }
            } else if (choice == 5) {
                safe_print(&ctx, "Enter broadcast message: ");
                if (read_line(input, sizeof(input)) != 0) {
                    break;
                }
                if (send_command(&ctx, CMD_BROADCAST_MESSAGE, -1, input) != 0) {
                    perror("send_command BROADCAST_MESSAGE");
                    break;
                }
            } else if (choice == 6) {
                if (send_command(&ctx, CMD_LOGOUT, -1, NULL) != 0) {
                    perror("send_command LOGOUT");
                    break;
                }
                logout_requested = 1;
                safe_print(&ctx, "[system] Waiting for logout acknowledgement...\n");
            } else {
                safe_print(&ctx, "[system] Unknown menu choice.\n");
            }
        } else if (ctx.role == ROLE_USER) {
            if (choice == 1) {
                if (send_command(&ctx, CMD_VIEW_STATUS, -1, NULL) != 0) {
                    perror("send_command VIEW_STATUS");
                    break;
                }
            } else if (choice == 2) {
                int bay_id;

                safe_print(&ctx, "Enter bay ID (0-9): ");
                if (read_line(input, sizeof(input)) != 0) {
                    break;
                }
                if (parse_int(input, &bay_id) != 0) {
                    safe_print(&ctx, "[system] Invalid bay ID.\n");
                    continue;
                }
                if (send_command(&ctx, CMD_REQUEST_DOCK, bay_id, NULL) != 0) {
                    perror("send_command REQUEST_DOCK");
                    break;
                }
            } else if (choice == 3) {
                safe_print(&ctx, "Enter ship status update: ");
                if (read_line(input, sizeof(input)) != 0) {
                    break;
                }
                if (send_command(&ctx, CMD_UPDATE_SHIP_STATUS, -1, input) != 0) {
                    perror("send_command UPDATE_SHIP_STATUS");
                    break;
                }
            } else if (choice == 4) {
                if (send_command(&ctx, CMD_LOGOUT, -1, NULL) != 0) {
                    perror("send_command LOGOUT");
                    break;
                }
                logout_requested = 1;
                safe_print(&ctx, "[system] Waiting for logout acknowledgement...\n");
            } else {
                safe_print(&ctx, "[system] Unknown menu choice.\n");
            }
        } else {
            if (choice == 1) {
                if (send_command(&ctx, CMD_VIEW_STATUS, -1, NULL) != 0) {
                    perror("send_command VIEW_STATUS");
                    break;
                }
            } else if (choice == 2) {
                if (send_command(&ctx, CMD_LOGOUT, -1, NULL) != 0) {
                    perror("send_command LOGOUT");
                    break;
                }
                logout_requested = 1;
                safe_print(&ctx, "[system] Waiting for logout acknowledgement...\n");
            } else {
                safe_print(&ctx, "[system] Unknown menu choice.\n");
            }
        }
    }

    atomic_store(&ctx.running, 0);
    shutdown(ctx.socket_fd, SHUT_RDWR);
    pthread_join(receiver_tid, NULL);
    close(ctx.socket_fd);
    pthread_mutex_destroy(&ctx.io_mutex);

    printf("Client terminated.\n");
    return EXIT_SUCCESS;
}
