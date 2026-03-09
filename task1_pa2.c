/*
# Copyright 2025 University of Kentucky
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# SPDX-License-Identifier: Apache-2.0
*/

/* 
Please specify the group members here

# Student #1: Michelle Alcantara
# Student #2: 
# Student #3: 

*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <pthread.h>

#define MAX_EVENTS 64
#define MESSAGE_SIZE 16
#define DEFAULT_CLIENT_THREADS 4
#define PIPELINE_DEPTH 8

char *server_ip = "127.0.0.1";
int server_port = 12345;
int num_client_threads = DEFAULT_CLIENT_THREADS;
int num_requests = 1000000;

typedef struct {
    int epoll_fd;
    int socket_fd;
    // add server address
    struct sockaddr_in server_addr;
    socklen_t server_addr_len;
    long long total_rtt;
    long total_messages;
    float request_rate;
    // counters
    long tx_cnt;
    long rx_cnt;
} client_thread_data_t;

void *client_thread_func(void *arg) {
    client_thread_data_t *data = (client_thread_data_t *)arg;
    struct epoll_event event, events[MAX_EVENTS];
    char send_buf[MESSAGE_SIZE] = "ABCDEFGHIJKMLNOP";
    char recv_buf[MESSAGE_SIZE];
    struct timeval start, end;

    data->request_rate = 0;
    data->total_rtt = 0;
    data->total_messages = 0;
    data->tx_cnt = 0;
    data->rx_cnt = 0;
    long sent_requests = 0;
    int idle_rounds = 0;

    // Register the socket in the epoll instance
    event.events = EPOLLIN;
    event.data.fd = data->socket_fd;
    epoll_ctl(data->epoll_fd, EPOLL_CTL_ADD, data->socket_fd, &event);

    while (1) {
        int sent_this_round = 0;

        while (sent_this_round < PIPELINE_DEPTH && sent_requests < num_requests) {
            gettimeofday(&start, NULL);
            // Send a message
            sendto(data->socket_fd, send_buf, MESSAGE_SIZE, 0,
            (struct sockaddr *)&data->server_addr, data->server_addr_len); // UDP names destination address
            
            data->tx_cnt++; // count packet successfully sent
            sent_requests++;
            sent_this_round++;
        }

        // Wait for the response
        int n_events = epoll_wait(data->epoll_fd, events, MAX_EVENTS, 100);

        if (n_events == 0) {
            idle_rounds++;
        } else {
            idle_rounds = 0;
        }

        for (int i = 0; i < n_events; i++) {
            if (events[i].data.fd == data->socket_fd) {
                struct sockaddr_in reply_addr;
                socklen_t reply_len = sizeof(reply_addr);

                recvfrom(data->socket_fd, recv_buf, MESSAGE_SIZE, 0,
                    (struct sockaddr *)&reply_addr, &reply_len);

                data->rx_cnt++; // count packet successfully received
                data->total_messages++;
            }
        }

        // Break after a fixed number of messages
        if (sent_requests >= num_requests && idle_rounds >= 5) {
            break;
        }
    }

    // Update request rate
    // data->request_rate = (float) data->total_messages * 1000000 / (float) data->total_rtt;

    // printf("Total RTT: %lld s\n", data->total_rtt / 1000000);
    // printf("Total messages: %ld\n", data->total_messages);
    // printf("RPS: %f\n", data->request_rate);

    close(data->socket_fd);
    close(data->epoll_fd);
    return NULL;
}

void run_client() {
    pthread_t threads[num_client_threads];
    client_thread_data_t thread_data[num_client_threads];
    struct sockaddr_in server_addr;

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(server_port);
    inet_pton(AF_INET, server_ip, &server_addr.sin_addr);

    // Create client threads
    for (int i = 0; i < num_client_threads; i++) {
        thread_data[i].epoll_fd = epoll_create1(0);
        thread_data[i].socket_fd = socket(AF_INET, SOCK_DGRAM, 0); // SOCK_DGRAM = UDP
        thread_data[i].server_addr = server_addr;
        thread_data[i].server_addr_len = sizeof(server_addr); // Save server address
    }

    for (int i = 0; i < num_client_threads; i++) {
        pthread_create(&threads[i], NULL, client_thread_func, &thread_data[i]);
    }

    // Wait for threads to complete
    long long total_rtt = 0;
    long total_messages = 0;
    float total_request_rate = 0;
    long total_tx = 0;
    long total_rx = 0;

    for (int i = 0; i < num_client_threads; i++) {
        pthread_join(threads[i], NULL);
        total_rtt += thread_data[i].total_rtt;
        total_messages += thread_data[i].total_messages;
        total_tx += thread_data[i].tx_cnt;
        total_rx += thread_data[i].rx_cnt;
    }

    printf("tx_cnt: %ld\n", total_tx);
    printf("rx_cnt: %ld\n", total_rx);
    printf("lost_pkt_cnt: %ld\n", total_tx - total_rx);
    // if (total_messages > 0) {
    //     printf("Average RTT: %lld us\n", total_rtt / total_messages);
    //     printf("Total Request Rate: %f messages/s\n", total_request_rate);
    // }
}

void run_server() {
    int server_fd = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in server_addr;

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(server_port);

    bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr));

    int epoll_fd = epoll_create1(0);
    struct epoll_event event, events[MAX_EVENTS];

    event.events = EPOLLIN;
    event.data.fd = server_fd;
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, server_fd, &event);

    while (1) {
        int n_events = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);
        for (int i = 0; i < n_events; i++) {
            if (events[i].data.fd == server_fd) {
                char buffer[MESSAGE_SIZE];
                struct sockaddr_in client_addr;
                socklen_t client_len = sizeof(client_addr);

                int n = recvfrom(server_fd, buffer, MESSAGE_SIZE, 0,
                                (struct sockaddr *)&client_addr, &client_len);

                if (n > 0) {
                    sendto(server_fd, buffer, n, 0,
                        (struct sockaddr *)&client_addr, client_len);
                }
            }
        }
    }

    close(server_fd);
    close(epoll_fd);
}

int main(int argc, char *argv[]) {
    if (argc > 1 && strcmp(argv[1], "server") == 0) {
        if (argc > 2) server_ip = argv[2];
        if (argc > 3) server_port = atoi(argv[3]);

        run_server();
    } else if (argc > 1 && strcmp(argv[1], "client") == 0) {
        if (argc > 2) server_ip = argv[2];
        if (argc > 3) server_port = atoi(argv[3]);
        if (argc > 4) num_client_threads = atoi(argv[4]);
        if (argc > 5) num_requests = atoi(argv[5]);

        run_client();
    } else {
        printf("Usage: %s <server|client> [server_ip server_port num_client_threads num_requests]\n", argv[0]);
    }

    return 0;
}