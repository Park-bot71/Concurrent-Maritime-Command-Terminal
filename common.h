#ifndef COMMON_H
#define COMMON_H

#include <stdint.h>
#include <stddef.h>

#define SERVER_BIND_IP "127.0.0.1"
#define SERVER_PORT 5050

#define MAX_CLIENTS 64
#define MAX_NAME_LEN 32
#define MAX_PAYLOAD_LEN 256
#define DOCKING_BAY_COUNT 10
#define WAITING_QUEUE_CAPACITY 6

#define PROTOCOL_MAGIC 0x504F5254u /* "PORT" */
#define BROADCAST_MTYPE 1L

typedef enum {
    ROLE_INVALID = 0,
    ROLE_ADMIN = 1,
    ROLE_USER = 2,
    ROLE_GUEST = 3
} role_t;

typedef enum {
    MSG_NONE = 0,
    MSG_AUTH_REQUEST = 1,
    MSG_AUTH_RESPONSE = 2,
    MSG_COMMAND_REQUEST = 3,
    MSG_COMMAND_RESPONSE = 4,
    MSG_BROADCAST_EVENT = 5,
    MSG_SYSTEM_NOTICE = 6
} message_type_t;

typedef enum {
    CMD_NONE = 0,
    CMD_VIEW_STATUS = 1,
    CMD_REQUEST_DOCK = 2,
    CMD_UPDATE_SHIP_STATUS = 3,
    CMD_APPROVE_DOCK = 4,
    CMD_BROADCAST_MESSAGE = 5,
    CMD_LOGOUT = 6,
    CMD_ADMIN_ASSIGN_DOCK = 7,
    CMD_ADMIN_KICK_SHIP = 8
} command_type_t;

typedef enum {
    STATUS_OK = 0,
    STATUS_ERR_PROTOCOL = -1,
    STATUS_ERR_AUTH = -2,
    STATUS_ERR_FORBIDDEN = -3,
    STATUS_ERR_INVALID_ARG = -4,
    STATUS_ERR_BUSY = -5,
    STATUS_ERR_INTERNAL = -6
} status_code_t;

typedef struct {
    uint32_t magic;
    message_type_t msg_type;
    role_t role;
    command_type_t command;
    int32_t client_id;
    int32_t bay_id;
    int32_t status_code;
    char login_name[MAX_NAME_LEN];
    char payload[MAX_PAYLOAD_LEN];
} terminal_packet_t;

typedef struct {
    long mtype;
    int32_t from_client_id;
    role_t from_role;
    char from_name[MAX_NAME_LEN];
    char text[MAX_PAYLOAD_LEN];
} broadcast_message_t;

typedef struct {
    int in_use;
    int socket_fd;
    int client_id;
    role_t role;
    char login_name[MAX_NAME_LEN];
} client_slot_t;

const char *role_to_string(role_t role);
const char *command_to_string(command_type_t command);
int is_command_allowed(role_t role, command_type_t command);

int send_all(int fd, const void *buf, size_t len);
int recv_all(int fd, void *buf, size_t len);
int send_packet(int fd, const terminal_packet_t *packet);
int recv_packet(int fd, terminal_packet_t *packet);

void init_packet(terminal_packet_t *packet, message_type_t type);

#endif /* COMMON_H */
