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
# Student #1: Aiden Hemmer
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
#include <fcntl.h>
#include <errno.h>
#include <stdint.h>

#define MAX_EVENTS 64
#define MESSAGE_SIZE 16
#define DEFAULT_CLIENT_THREADS 4

/* Task 1 tuning knobs */
#define PIPELINE_SIZE 64
#define TIMEOUT_US 10000   /* 10 ms */

char *server_ip = "127.0.0.1";
int server_port = 12345;
int num_client_threads = DEFAULT_CLIENT_THREADS;
int num_requests = 100000;

typedef struct {
    uint32_t seq_num;
    char data[MESSAGE_SIZE];
} udp_packet_t;

typedef struct {
    int active;
    int counted_lost;
    struct timeval send_time;
} inflight_entry_t;

typedef struct {
    int epoll_fd;
    int socket_fd;

    long tx_cnt;
    long rx_cnt;
    long lost_pkt_cnt;

    long long total_rtt;
    float request_rate;
} client_thread_data_t;

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static long long time_diff_us(struct timeval a, struct timeval b) {
    long long a_us = (long long)a.tv_sec * 1000000LL + a.tv_usec;
    long long b_us = (long long)b.tv_sec * 1000000LL + b.tv_usec;
    return b_us - a_us;
}

static void fill_payload(char *buf, int len, uint32_t seq) {
    for (int i = 0; i < len; i++) {
        buf[i] = 'A' + (seq + i) % 26;
    }
}

void *client_thread_func(void *arg) {
    client_thread_data_t *data = (client_thread_data_t *)arg;
    struct epoll_event event, events[MAX_EVENTS];
    inflight_entry_t inflight[num_requests];
    udp_packet_t pkt, reply;
    struct timeval now;

    memset(inflight, 0, sizeof(inflight));

    memset(&event, 0, sizeof(event));
    event.events = EPOLLIN;
    event.data.fd = data->socket_fd;

    if (epoll_ctl(data->epoll_fd, EPOLL_CTL_ADD, data->socket_fd, &event) == -1) {
        perror("client epoll_ctl ADD");
        return NULL;
    }

    data->tx_cnt = 0;
    data->rx_cnt = 0;
    data->lost_pkt_cnt = 0;
    data->total_rtt = 0;
    data->request_rate = 0.0f;

    uint32_t next_seq = 0;
    long inflight_count = 0;

    struct timeval thread_start, thread_end;
    gettimeofday(&thread_start, NULL);

    while (data->rx_cnt + data->lost_pkt_cnt < num_requests) {
        /* Fill pipeline */
        while (inflight_count < PIPELINE_SIZE && next_seq < (uint32_t)num_requests) {
            memset(&pkt, 0, sizeof(pkt));
            pkt.seq_num = next_seq;
            fill_payload(pkt.data, MESSAGE_SIZE, next_seq);

            ssize_t sent = send(data->socket_fd, &pkt, sizeof(pkt), 0);
            if (sent == (ssize_t)sizeof(pkt)) {
                gettimeofday(&inflight[next_seq].send_time, NULL);
                inflight[next_seq].active = 1;
                inflight[next_seq].counted_lost = 0;

                data->tx_cnt++;
                inflight_count++;
                next_seq++;
            } else if (sent == -1 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
                break;
            } else {
                perror("client send");
                break;
            }
        }

        /* Wait briefly for replies */
        int nfds = epoll_wait(data->epoll_fd, events, MAX_EVENTS, 1);
        if (nfds == -1) {
            if (errno == EINTR) continue;
            perror("client epoll_wait");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            if (events[i].data.fd != data->socket_fd) continue;
            if (!(events[i].events & EPOLLIN)) continue;

            while (1) {
                ssize_t r = recv(data->socket_fd, &reply, sizeof(reply), 0);
                if (r == (ssize_t)sizeof(reply)) {
                    uint32_t seq = reply.seq_num;
                    if (seq < (uint32_t)num_requests && inflight[seq].active) {
                        gettimeofday(&now, NULL);
                        data->total_rtt += time_diff_us(inflight[seq].send_time, now);

                        inflight[seq].active = 0;
                        inflight_count--;
                        data->rx_cnt++;
                    }
                } else if (r == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                    break;
                } else if (r == -1 && errno == EINTR) {
                    continue;
                } else {
                    break;
                }
            }
        }

        /* Check timeouts. Count as lost for Task 1 */
        gettimeofday(&now, NULL);
        for (uint32_t seq = 0; seq < next_seq; seq++) {
            if (inflight[seq].active && !inflight[seq].counted_lost) {
                long long elapsed = time_diff_us(inflight[seq].send_time, now);
                if (elapsed >= TIMEOUT_US) {
                    inflight[seq].counted_lost = 1;
                    inflight[seq].active = 0;
                    inflight_count--;
                    data->lost_pkt_cnt++;
                }
            }
        }
    }

    gettimeofday(&thread_end, NULL);
    long long total_time_us = time_diff_us(thread_start, thread_end);
    if (total_time_us > 0) {
        data->request_rate = (float)((double)data->rx_cnt * 1000000.0 / (double)total_time_us);
    }

    return NULL;
}

void run_client() {
    pthread_t threads[num_client_threads];
    client_thread_data_t thread_data[num_client_threads];
    struct sockaddr_in server_addr;

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons((uint16_t)server_port);

    if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid server IP: %s\n", server_ip);
        return;
    }

    for (int i = 0; i < num_client_threads; i++) {
        int sockfd = socket(AF_INET, SOCK_DGRAM, 0);
        if (sockfd == -1) {
            perror("client socket");
            return;
        }

        if (connect(sockfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) == -1) {
            perror("client connect");
            close(sockfd);
            return;
        }

        if (set_nonblocking(sockfd) == -1) {
            perror("client set_nonblocking");
            close(sockfd);
            return;
        }

        int epfd = epoll_create1(0);
        if (epfd == -1) {
            perror("client epoll_create1");
            close(sockfd);
            return;
        }

        thread_data[i].socket_fd = sockfd;
        thread_data[i].epoll_fd = epfd;
        thread_data[i].tx_cnt = 0;
        thread_data[i].rx_cnt = 0;
        thread_data[i].lost_pkt_cnt = 0;
        thread_data[i].total_rtt = 0;
        thread_data[i].request_rate = 0.0f;
    }

    for (int i = 0; i < num_client_threads; i++) {
        if (pthread_create(&threads[i], NULL, client_thread_func, &thread_data[i]) != 0) {
            perror("pthread_create");
            return;
        }
    }

    long total_tx = 0;
    long total_rx = 0;
    long total_lost = 0;
    long long total_rtt = 0;
    double total_request_rate = 0.0;

    for (int i = 0; i < num_client_threads; i++) {
        pthread_join(threads[i], NULL);

        long long avg_rtt_i = 0;
        if (thread_data[i].rx_cnt > 0) {
            avg_rtt_i = thread_data[i].total_rtt / thread_data[i].rx_cnt;
        }

        printf("Thread %d TX: %ld\n", i, thread_data[i].tx_cnt);
        printf("Thread %d RX: %ld\n", i, thread_data[i].rx_cnt);
        printf("Thread %d Lost: %ld\n", i, thread_data[i].lost_pkt_cnt);
        printf("Thread %d Average RTT: %lld us\n", i, avg_rtt_i);
        printf("Thread %d Request Rate: %f messages/s\n", i, thread_data[i].request_rate);

        total_tx += thread_data[i].tx_cnt;
        total_rx += thread_data[i].rx_cnt;
        total_lost += thread_data[i].lost_pkt_cnt;
        total_rtt += thread_data[i].total_rtt;
        total_request_rate += thread_data[i].request_rate;

        close(thread_data[i].socket_fd);
        close(thread_data[i].epoll_fd);
    }

    long long avg_rtt = 0;
    if (total_rx > 0) {
        avg_rtt = total_rtt / total_rx;
    }

    printf("Total TX: %ld\n", total_tx);
    printf("Total RX: %ld\n", total_rx);
    printf("Total Lost: %ld\n", total_lost);
    printf("Average RTT: %lld us\n", avg_rtt);
    printf("Total Request Rate: %f messages/s\n", (float)total_request_rate);
}

void run_server() {
    int sockfd, epfd;
    struct sockaddr_in server_addr, client_addr;
    socklen_t client_len = sizeof(client_addr);
    struct epoll_event ev, events[MAX_EVENTS];
    udp_packet_t pkt;

    sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    if (sockfd == -1) {
        perror("server socket");
        return;
    }

    int opt = 1;
    if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) == -1) {
        perror("server setsockopt");
        close(sockfd);
        return;
    }

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons((uint16_t)server_port);

    if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid bind IP: %s\n", server_ip);
        close(sockfd);
        return;
    }

    if (bind(sockfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) == -1) {
        perror("server bind");
        close(sockfd);
        return;
    }

    if (set_nonblocking(sockfd) == -1) {
        perror("server set_nonblocking");
        close(sockfd);
        return;
    }

    epfd = epoll_create1(0);
    if (epfd == -1) {
        perror("server epoll_create1");
        close(sockfd);
        return;
    }

    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    ev.data.fd = sockfd;

    if (epoll_ctl(epfd, EPOLL_CTL_ADD, sockfd, &ev) == -1) {
        perror("server epoll_ctl ADD");
        close(epfd);
        close(sockfd);
        return;
    }

    while (1) {
        int nfds = epoll_wait(epfd, events, MAX_EVENTS, -1);
        if (nfds == -1) {
            if (errno == EINTR) continue;
            perror("server epoll_wait");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            if (events[i].data.fd != sockfd) continue;
            if (!(events[i].events & EPOLLIN)) continue;

            while (1) {
                ssize_t r = recvfrom(sockfd, &pkt, sizeof(pkt), 0,
                                     (struct sockaddr *)&client_addr, &client_len);

                if (r == (ssize_t)sizeof(pkt)) {
                    ssize_t s = sendto(sockfd, &pkt, sizeof(pkt), 0,
                                       (struct sockaddr *)&client_addr, client_len);
                    if (s == -1 && errno != EAGAIN && errno != EWOULDBLOCK) {
                        perror("server sendto");
                    }
                } else if (r == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                    break;
                } else if (r == -1 && errno == EINTR) {
                    continue;
                } else {
                    break;
                }
            }
        }
    }

    close(epfd);
    close(sockfd);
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
