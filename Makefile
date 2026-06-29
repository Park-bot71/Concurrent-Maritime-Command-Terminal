CC = gcc
CFLAGS = -std=gnu11 -Wall -Wextra -Werror
LDFLAGS = -pthread

all: server client

server: server.c common.h logger.h logger.c
	$(CC) $(CFLAGS) $(LDFLAGS) server.c logger.c -o server

client: client.c common.h
	$(CC) $(CFLAGS) $(LDFLAGS) client.c -o client

clean:
	rm -f server client
