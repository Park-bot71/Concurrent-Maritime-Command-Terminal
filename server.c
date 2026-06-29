#include "common.h"
#include "logger.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

typedef struct {
    int socket_fd;
    int client_id;
    int waiting_slot_reserved;
    role_t role;
    char login_name[MAX_NAME_LEN];
} client_session_t;

static volatile sig_atomic_t g_shutdown_requested = 0;
static int g_listen_fd = -1;
static int g_msgq_id = -1;

static int g_docking_bays[DOCKING_BAY_COUNT];
static pthread_mutex_t g_bays_mutex = PTHREAD_MUTEX_INITIALIZER;

static sem_t g_waiting_queue_sem;

static client_slot_t g_clients[MAX_CLIENTS];
static pthread_mutex_t g_clients_mutex = PTHREAD_MUTEX_INITIALIZER;

static pthread_t g_broadcaster_tid;

static int g_next_client_id = 1;
static pthread_mutex_t g_id_mutex = PTHREAD_MUTEX_INITIALIZER;

static int setup_server_socket(const char *ip, uint16_t port);
static int install_signal_handlers(void);
static void handle_sigint(int signo);

static void *client_thread_main(void *arg);
static void *broadcaster_thread_main(void *arg);

static int authenticate_client(client_session_t *session);
static int validate_login_for_role(role_t role, const char *login_name);
static int handle_command(client_session_t *session, const terminal_packet_t *request);
static int handle_view_status(client_session_t *session);
static int handle_dock_request(client_session_t *session, int bay_id);
static int release_bays_for_client(int client_id);
static int handle_admin_assign_dock(client_session_t *session, const char *ship_name, int bay_id);
static int handle_admin_kick_ship(client_session_t *session, const char *ship_name);
static int find_connected_ship(const char *ship_name, int *client_id_out, int *socket_fd_out);

static void register_client(const client_session_t *session);
static void unregister_client(int socket_fd);
static void close_all_client_sockets(void);
static void broadcast_to_all_clients(const char *text, const char *from_name, role_t from_role);

static int send_response_packet(int fd, status_code_t status, command_type_t cmd, const char *text);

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

static int setup_server_socket(const char *ip, uint16_t port) {
    int fd = -1;
    int opt = 1;
    struct sockaddr_in addr;

    fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }

    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        close(fd);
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

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }

    if (listen(fd, SOMAXCONN) < 0) {
        close(fd);
        return -1;
    }

    return fd;
}

static int install_signal_handlers(void) {
    struct sigaction sa;
    struct sigaction ign;

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_sigint;
    sigemptyset(&sa.sa_mask);

    if (sigaction(SIGINT, &sa, NULL) < 0) {
        return -1;
    }

    if (sigaction(SIGTERM, &sa, NULL) < 0) {
        return -1;
    }

    memset(&ign, 0, sizeof(ign));
    ign.sa_handler = SIG_IGN;
    sigemptyset(&ign.sa_mask);
    if (sigaction(SIGPIPE, &ign, NULL) < 0) {
        return -1;
    }

    return 0;
}

static void handle_sigint(int signo) {
    (void)signo;
    g_shutdown_requested = 1;
    if (g_listen_fd >= 0) {
        close(g_listen_fd);
        g_listen_fd = -1;
    }
}

static void register_client(const client_session_t *session) {
    int i;

    pthread_mutex_lock(&g_clients_mutex);
    for (i = 0; i < MAX_CLIENTS; ++i) {
        if (!g_clients[i].in_use) {
            g_clients[i].in_use = 1;
            g_clients[i].socket_fd = session->socket_fd;
            g_clients[i].client_id = session->client_id;
            g_clients[i].role = session->role;
            strncpy(g_clients[i].login_name, session->login_name, MAX_NAME_LEN - 1);
            g_clients[i].login_name[MAX_NAME_LEN - 1] = '\0';
            break;
        }
    }
    pthread_mutex_unlock(&g_clients_mutex);
}

static void unregister_client(int socket_fd) {
    int i;

    pthread_mutex_lock(&g_clients_mutex);
    for (i = 0; i < MAX_CLIENTS; ++i) {
        if (g_clients[i].in_use && g_clients[i].socket_fd == socket_fd) {
            memset(&g_clients[i], 0, sizeof(g_clients[i]));
            break;
        }
    }
    pthread_mutex_unlock(&g_clients_mutex);
}

static void close_all_client_sockets(void) {
    int i;

    pthread_mutex_lock(&g_clients_mutex);
    for (i = 0; i < MAX_CLIENTS; ++i) {
        if (g_clients[i].in_use) {
            close(g_clients[i].socket_fd);
            g_clients[i].socket_fd = -1;
            g_clients[i].in_use = 0;
        }
    }
    pthread_mutex_unlock(&g_clients_mutex);
}

static void broadcast_to_all_clients(const char *text, const char *from_name, role_t from_role) {
    int i;
    terminal_packet_t packet;

    init_packet(&packet, MSG_BROADCAST_EVENT);
    packet.role = from_role;
    packet.command = CMD_BROADCAST_MESSAGE;
    packet.status_code = STATUS_OK;
    strncpy(packet.login_name, from_name, MAX_NAME_LEN - 1);
    packet.login_name[MAX_NAME_LEN - 1] = '\0';
    strncpy(packet.payload, text, MAX_PAYLOAD_LEN - 1);
    packet.payload[MAX_PAYLOAD_LEN - 1] = '\0';

    pthread_mutex_lock(&g_clients_mutex);
    for (i = 0; i < MAX_CLIENTS; ++i) {
        if (!g_clients[i].in_use || g_clients[i].socket_fd < 0) {
            continue;
        }
        (void)send_packet(g_clients[i].socket_fd, &packet);
    }
    pthread_mutex_unlock(&g_clients_mutex);
}

static int validate_login_for_role(role_t role, const char *login_name) {
    size_t len;

    if (login_name == NULL) {
        return 0;
    }

    len = strnlen(login_name, MAX_NAME_LEN);
    if (len == 0 || len >= MAX_NAME_LEN) {
        return 0;
    }

    switch (role) {
    case ROLE_ADMIN:
        return strncmp(login_name, "admin_", 6) == 0;
    case ROLE_USER:
        return strncmp(login_name, "ship_", 5) == 0;
    case ROLE_GUEST:
        return strncmp(login_name, "guest_", 6) == 0;
    default:
        return 0;
    }
}

static int send_response_packet(int fd, status_code_t status, command_type_t cmd, const char *text) {
    terminal_packet_t response;

    init_packet(&response, MSG_COMMAND_RESPONSE);
    response.command = cmd;
    response.status_code = status;
    if (text != NULL) {
        strncpy(response.payload, text, MAX_PAYLOAD_LEN - 1);
        response.payload[MAX_PAYLOAD_LEN - 1] = '\0';
    }

    return send_packet(fd, &response);
}

static int authenticate_client(client_session_t *session) {
    terminal_packet_t request;
    terminal_packet_t response;
    int rc;

    rc = recv_packet(session->socket_fd, &request);
    if (rc <= 0) {
        return -1;
    }
    if (request.magic != PROTOCOL_MAGIC || request.msg_type != MSG_AUTH_REQUEST) {
        (void)send_response_packet(session->socket_fd, STATUS_ERR_PROTOCOL, CMD_NONE, "invalid auth packet");
        return -1;
    }
    if (!validate_login_for_role(request.role, request.login_name)) {
        (void)send_response_packet(session->socket_fd, STATUS_ERR_AUTH, CMD_NONE, "role/login mismatch");
        return -1;
    }

    session->role = request.role;
    strncpy(session->login_name, request.login_name, MAX_NAME_LEN - 1);
    session->login_name[MAX_NAME_LEN - 1] = '\0';

    if (session->role == ROLE_USER) {
        if (sem_trywait(&g_waiting_queue_sem) != 0) {
            (void)send_response_packet(session->socket_fd, STATUS_ERR_BUSY, CMD_NONE, "waiting queue full");
            return -1;
        }
        session->waiting_slot_reserved = 1;
    }

    init_packet(&response, MSG_AUTH_RESPONSE);
    response.role = session->role;
    response.client_id = session->client_id;
    response.status_code = STATUS_OK;
    strncpy(response.login_name, session->login_name, MAX_NAME_LEN - 1);
    response.login_name[MAX_NAME_LEN - 1] = '\0';
    snprintf(response.payload, MAX_PAYLOAD_LEN, "authenticated as %s", role_to_string(session->role));
    if (send_packet(session->socket_fd, &response) != 0) {
        return -1;
    }

    write_audit_log("LOGIN client_id=%d role=%s user=%s",
                    session->client_id,
                    role_to_string(session->role),
                    session->login_name);
    return 0;
}

static int handle_view_status(client_session_t *session) {
    int i;
    int offset = 0;
    char status_text[MAX_PAYLOAD_LEN];

    pthread_mutex_lock(&g_bays_mutex);
    for (i = 0; i < DOCKING_BAY_COUNT; ++i) {
        int written = snprintf(status_text + offset,
                               sizeof(status_text) - (size_t)offset,
                               "B%d=%s ",
                               i,
                               g_docking_bays[i] == 0 ? "FREE" : "OCC");
        if (written < 0) {
            pthread_mutex_unlock(&g_bays_mutex);
            return -1;
        }
        if ((size_t)written >= sizeof(status_text) - (size_t)offset) {
            offset = (int)sizeof(status_text) - 1;
            break;
        }
        offset += written;
    }
    pthread_mutex_unlock(&g_bays_mutex);

    status_text[sizeof(status_text) - 1] = '\0';
    return send_response_packet(session->socket_fd, STATUS_OK, CMD_VIEW_STATUS, status_text);
}

static int handle_dock_request(client_session_t *session, int bay_id) {
    int already_set = 0;
    int err = STATUS_OK;

    if (bay_id < 0 || bay_id >= DOCKING_BAY_COUNT) {
        return send_response_packet(session->socket_fd, STATUS_ERR_INVALID_ARG, CMD_REQUEST_DOCK, "invalid bay id");
    }

    pthread_mutex_lock(&g_bays_mutex);
    if (g_docking_bays[bay_id] == 0) {
        g_docking_bays[bay_id] = session->client_id;
    } else {
        already_set = 1;
        err = STATUS_ERR_BUSY;
    }
    pthread_mutex_unlock(&g_bays_mutex);

    if (already_set) {
        write_audit_log("DOCK_REQUEST_DENIED bay=%d requester=%s client_id=%d",
                        bay_id,
                        session->login_name,
                        session->client_id);
        return send_response_packet(session->socket_fd, err, CMD_REQUEST_DOCK, "bay already occupied");
    }

    write_audit_log("DOCK_REQUEST_APPROVED bay=%d requester=%s client_id=%d",
                    bay_id,
                    session->login_name,
                    session->client_id);
    return send_response_packet(session->socket_fd, STATUS_OK, CMD_REQUEST_DOCK, "docking bay allocated");
}

static int release_bays_for_client(int client_id) {
    int i;
    int released = 0;

    pthread_mutex_lock(&g_bays_mutex);
    for (i = 0; i < DOCKING_BAY_COUNT; ++i) {
        if (g_docking_bays[i] == client_id) {
            g_docking_bays[i] = 0;
            released++;
        }
    }
    pthread_mutex_unlock(&g_bays_mutex);

    return released;
}

static int find_connected_ship(const char *ship_name, int *client_id_out, int *socket_fd_out) {
    int i;

    if (ship_name == NULL || client_id_out == NULL || socket_fd_out == NULL) {
        return -1;
    }

    pthread_mutex_lock(&g_clients_mutex);
    for (i = 0; i < MAX_CLIENTS; ++i) {
        if (!g_clients[i].in_use) {
            continue;
        }
        if (g_clients[i].role != ROLE_USER) {
            continue;
        }
        if (strncmp(g_clients[i].login_name, ship_name, MAX_NAME_LEN) != 0) {
            continue;
        }

        *client_id_out = g_clients[i].client_id;
        *socket_fd_out = g_clients[i].socket_fd;
        pthread_mutex_unlock(&g_clients_mutex);
        return 0;
    }
    pthread_mutex_unlock(&g_clients_mutex);

    return -1;
}

static int handle_admin_assign_dock(client_session_t *session, const char *ship_name, int bay_id) {
    int ship_client_id = -1;
    int ship_socket_fd = -1;
    int i;
    int assigned = 0;
    terminal_packet_t notice;

    if (ship_name == NULL || strncmp(ship_name, "ship_", 5) != 0) {
        return send_response_packet(session->socket_fd,
                                    STATUS_ERR_INVALID_ARG,
                                    CMD_ADMIN_ASSIGN_DOCK,
                                    "target must be ship_*");
    }
    if (bay_id < 0 || bay_id >= DOCKING_BAY_COUNT) {
        return send_response_packet(session->socket_fd,
                                    STATUS_ERR_INVALID_ARG,
                                    CMD_ADMIN_ASSIGN_DOCK,
                                    "invalid bay id");
    }

    if (find_connected_ship(ship_name, &ship_client_id, &ship_socket_fd) != 0) {
        return send_response_packet(session->socket_fd,
                                    STATUS_ERR_INVALID_ARG,
                                    CMD_ADMIN_ASSIGN_DOCK,
                                    "target ship not connected");
    }

    pthread_mutex_lock(&g_bays_mutex);
    if (g_docking_bays[bay_id] == 0 || g_docking_bays[bay_id] == ship_client_id) {
        for (i = 0; i < DOCKING_BAY_COUNT; ++i) {
            if (i != bay_id && g_docking_bays[i] == ship_client_id) {
                g_docking_bays[i] = 0;
            }
        }
        g_docking_bays[bay_id] = ship_client_id;
        assigned = 1;
    }
    pthread_mutex_unlock(&g_bays_mutex);

    if (!assigned) {
        write_audit_log("ADMIN_ASSIGN_DENIED admin=%s target=%s bay=%d reason=occupied",
                        session->login_name,
                        ship_name,
                        bay_id);
        return send_response_packet(session->socket_fd,
                                    STATUS_ERR_BUSY,
                                    CMD_ADMIN_ASSIGN_DOCK,
                                    "target bay already occupied");
    }

    write_audit_log("ADMIN_ASSIGN_OK admin=%s target=%s bay=%d",
                    session->login_name,
                    ship_name,
                    bay_id);

    init_packet(&notice, MSG_SYSTEM_NOTICE);
    notice.command = CMD_ADMIN_ASSIGN_DOCK;
    notice.status_code = STATUS_OK;
    notice.role = ROLE_ADMIN;
    strncpy(notice.login_name, session->login_name, MAX_NAME_LEN - 1);
    notice.login_name[MAX_NAME_LEN - 1] = '\0';
    snprintf(notice.payload, MAX_PAYLOAD_LEN, "Admin assigned you to Bay %d", bay_id);
    (void)send_packet(ship_socket_fd, &notice);

    return send_response_packet(session->socket_fd,
                                STATUS_OK,
                                CMD_ADMIN_ASSIGN_DOCK,
                                "ship assigned to bay");
}

static int handle_admin_kick_ship(client_session_t *session, const char *ship_name) {
    int ship_client_id = -1;
    int ship_socket_fd = -1;
    int released = 0;
    terminal_packet_t notice;

    if (ship_name == NULL || strncmp(ship_name, "ship_", 5) != 0) {
        return send_response_packet(session->socket_fd,
                                    STATUS_ERR_INVALID_ARG,
                                    CMD_ADMIN_KICK_SHIP,
                                    "target must be ship_*");
    }

    if (find_connected_ship(ship_name, &ship_client_id, &ship_socket_fd) != 0) {
        return send_response_packet(session->socket_fd,
                                    STATUS_ERR_INVALID_ARG,
                                    CMD_ADMIN_KICK_SHIP,
                                    "target ship not connected");
    }

    released = release_bays_for_client(ship_client_id);

    init_packet(&notice, MSG_SYSTEM_NOTICE);
    notice.command = CMD_ADMIN_KICK_SHIP;
    notice.status_code = STATUS_OK;
    notice.role = ROLE_ADMIN;
    strncpy(notice.login_name, session->login_name, MAX_NAME_LEN - 1);
    notice.login_name[MAX_NAME_LEN - 1] = '\0';
    snprintf(notice.payload, MAX_PAYLOAD_LEN, "Kicked from port by admin %s", session->login_name);
    (void)send_packet(ship_socket_fd, &notice);
    (void)shutdown(ship_socket_fd, SHUT_RDWR);

    write_audit_log("ADMIN_KICK admin=%s target=%s released_bays=%d",
                    session->login_name,
                    ship_name,
                    released);

    return send_response_packet(session->socket_fd,
                                STATUS_OK,
                                CMD_ADMIN_KICK_SHIP,
                                "ship kicked and dock released");
}

static int handle_command(client_session_t *session, const terminal_packet_t *request) {
    broadcast_message_t msg;

    if (!is_command_allowed(session->role, request->command)) {
        write_audit_log("FORBIDDEN role=%s user=%s cmd=%s",
                        role_to_string(session->role),
                        session->login_name,
                        command_to_string(request->command));
        return send_response_packet(session->socket_fd, STATUS_ERR_FORBIDDEN, request->command, "command not allowed");
    }

    switch (request->command) {
    case CMD_VIEW_STATUS:
        return handle_view_status(session);

    case CMD_REQUEST_DOCK:
        return handle_dock_request(session, request->bay_id);

    case CMD_UPDATE_SHIP_STATUS:
        write_audit_log("SHIP_STATUS user=%s msg=%s", session->login_name, request->payload);
        return send_response_packet(session->socket_fd, STATUS_OK, CMD_UPDATE_SHIP_STATUS, "status updated");

    case CMD_BROADCAST_MESSAGE:
        memset(&msg, 0, sizeof(msg));
        msg.mtype = BROADCAST_MTYPE;
        msg.from_client_id = session->client_id;
        msg.from_role = session->role;
        strncpy(msg.from_name, session->login_name, MAX_NAME_LEN - 1);
        msg.from_name[MAX_NAME_LEN - 1] = '\0';
        strncpy(msg.text, request->payload, MAX_PAYLOAD_LEN - 1);
        msg.text[MAX_PAYLOAD_LEN - 1] = '\0';
        if (msgsnd(g_msgq_id, &msg, sizeof(msg) - sizeof(long), 0) != 0) {
            return send_response_packet(session->socket_fd, STATUS_ERR_INTERNAL, CMD_BROADCAST_MESSAGE, "queue send failed");
        }
        write_audit_log("BROADCAST_QUEUED by=%s msg=%s", session->login_name, msg.text);
        return send_response_packet(session->socket_fd, STATUS_OK, CMD_BROADCAST_MESSAGE, "broadcast queued");

    case CMD_APPROVE_DOCK:
        write_audit_log("APPROVE_DOCK issued by=%s details=%s", session->login_name, request->payload);
        return send_response_packet(session->socket_fd, STATUS_OK, CMD_APPROVE_DOCK, "approval recorded");

    case CMD_ADMIN_ASSIGN_DOCK:
        return handle_admin_assign_dock(session, request->payload, request->bay_id);

    case CMD_ADMIN_KICK_SHIP:
        return handle_admin_kick_ship(session, request->payload);

    case CMD_LOGOUT:
        return send_response_packet(session->socket_fd, STATUS_OK, CMD_LOGOUT, "logout acknowledged");

    case CMD_NONE:
    default:
        return send_response_packet(session->socket_fd, STATUS_ERR_INVALID_ARG, request->command, "unknown command");
    }
}

static void *client_thread_main(void *arg) {
    client_session_t *session = (client_session_t *)arg;
    terminal_packet_t request;
    int rc;
    int released_bays = 0;

    if (authenticate_client(session) != 0) {
        write_audit_log("AUTH_FAILED socket=%d client_id=%d", session->socket_fd, session->client_id);
        close(session->socket_fd);
        free(session);
        return NULL;
    }

    register_client(session);

    while (!g_shutdown_requested) {
        rc = recv_packet(session->socket_fd, &request);
        if (rc <= 0) {
            break;
        }
        if (request.magic != PROTOCOL_MAGIC || request.msg_type != MSG_COMMAND_REQUEST) {
            (void)send_response_packet(session->socket_fd, STATUS_ERR_PROTOCOL, CMD_NONE, "protocol violation");
            break;
        }

        if (handle_command(session, &request) != 0) {
            break;
        }

        if (request.command == CMD_LOGOUT) {
            break;
        }
    }

    if (session->role == ROLE_USER) {
        released_bays = release_bays_for_client(session->client_id);
    }

    if (released_bays > 0) {
        write_audit_log("AUTO_RELEASE client_id=%d user=%s released_bays=%d",
                        session->client_id,
                        session->login_name,
                        released_bays);
    }

    write_audit_log("DISCONNECT client_id=%d role=%s user=%s",
                    session->client_id,
                    role_to_string(session->role),
                    session->login_name);

    unregister_client(session->socket_fd);
    if (session->waiting_slot_reserved) {
        sem_post(&g_waiting_queue_sem);
    }
    close(session->socket_fd);
    free(session);
    return NULL;
}

static void *broadcaster_thread_main(void *arg) {
    (void)arg;
    while (!g_shutdown_requested) {
        broadcast_message_t msg;
        ssize_t got = msgrcv(g_msgq_id, &msg, sizeof(msg) - sizeof(long), BROADCAST_MTYPE, 0);

        if (got < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EIDRM || errno == EINVAL) {
                break;
            }
            continue;
        }

        broadcast_to_all_clients(msg.text, msg.from_name, msg.from_role);
        write_audit_log("BROADCAST_DISPATCHED from=%s msg=%s", msg.from_name, msg.text);
    }
    return NULL;
}

int main(void) {
    struct sockaddr_in peer_addr;
    socklen_t peer_len = sizeof(peer_addr);

    memset(g_docking_bays, 0, sizeof(g_docking_bays));
    memset(g_clients, 0, sizeof(g_clients));

    if (install_signal_handlers() != 0) {
        perror("sigaction");
        return EXIT_FAILURE;
    }

    if (sem_init(&g_waiting_queue_sem, 0, WAITING_QUEUE_CAPACITY) != 0) {
        perror("sem_init");
        return EXIT_FAILURE;
    }

    g_msgq_id = msgget(IPC_PRIVATE, IPC_CREAT | 0600);
    if (g_msgq_id < 0) {
        perror("msgget");
        sem_destroy(&g_waiting_queue_sem);
        return EXIT_FAILURE;
    }

    if (pthread_create(&g_broadcaster_tid, NULL, broadcaster_thread_main, NULL) != 0) {
        perror("pthread_create broadcaster");
        msgctl(g_msgq_id, IPC_RMID, NULL);
        sem_destroy(&g_waiting_queue_sem);
        return EXIT_FAILURE;
    }

    g_listen_fd = setup_server_socket(SERVER_BIND_IP, SERVER_PORT);
    if (g_listen_fd < 0) {
        perror("setup_server_socket");
        g_shutdown_requested = 1;
        msgctl(g_msgq_id, IPC_RMID, NULL);
        pthread_join(g_broadcaster_tid, NULL);
        sem_destroy(&g_waiting_queue_sem);
        return EXIT_FAILURE;
    }

    printf("Port server listening on %s:%d\n", SERVER_BIND_IP, SERVER_PORT);
    write_audit_log("SERVER_START bind=%s:%d", SERVER_BIND_IP, SERVER_PORT);

    while (!g_shutdown_requested) {
        client_session_t *session;
        pthread_t tid;

        session = (client_session_t *)calloc(1, sizeof(*session));
        if (session == NULL) {
            perror("calloc");
            break;
        }

        session->socket_fd = accept(g_listen_fd, (struct sockaddr *)&peer_addr, &peer_len);
        if (session->socket_fd < 0) {
            free(session);
            if (errno == EINTR) {
                continue;
            }
            if (g_shutdown_requested) {
                break;
            }
            perror("accept");
            break;
        }

        pthread_mutex_lock(&g_id_mutex);
        session->client_id = g_next_client_id++;
        pthread_mutex_unlock(&g_id_mutex);

        if (pthread_create(&tid, NULL, client_thread_main, session) != 0) {
            perror("pthread_create client");
            close(session->socket_fd);
            free(session);
            continue;
        }
        pthread_detach(tid);
    }

    g_shutdown_requested = 1;
    if (g_listen_fd >= 0) {
        close(g_listen_fd);
        g_listen_fd = -1;
    }

    close_all_client_sockets();

    if (g_msgq_id >= 0) {
        msgctl(g_msgq_id, IPC_RMID, NULL);
        g_msgq_id = -1;
    }
    pthread_join(g_broadcaster_tid, NULL);

    sem_destroy(&g_waiting_queue_sem);
    pthread_mutex_destroy(&g_bays_mutex);
    pthread_mutex_destroy(&g_clients_mutex);
    pthread_mutex_destroy(&g_id_mutex);

    write_audit_log("SERVER_STOP");
    printf("Server shutdown complete.\n");
    return EXIT_SUCCESS;
}
