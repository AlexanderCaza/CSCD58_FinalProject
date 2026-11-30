CC = gcc
CFLAGS = -Wall -Wextra

TARGETS = client_node broker_node

CLIENT_SRCS = client_node.c client_controller.c lqtt_client.c packet.c raw_ethernet.c
BROKER_SRCS = broker_node.c broker_controller.c lqtt_broker.c packet.c raw_ethernet.c

all: $(TARGETS)

client_node: $(CLIENT_SRCS) client_controller.h lqtt_client.h packet.h raw_ethernet.h
	$(CC) $(CFLAGS) $(CLIENT_SRCS) -o client_node

broker_node: $(BROKER_SRCS) broker_controller.h lqtt_broker.h packet.h raw_ethernet.h
	$(CC) $(CFLAGS) $(BROKER_SRCS) -o broker_node

clean:
	rm -f $(TARGETS) *.o

.PHONY: all clean