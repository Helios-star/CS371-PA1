/*
# Copyright 2025 University of Kentucky
# Licensed under the Apache License, Version 2.0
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

#define MAX_EVENTS 64
#define MESSAGE_SIZE 16
#define DEFAULT_CLIENT_THREADS 4

char *server_ip = "127.0.0.1";
int server_port = 12345;
int num_client_threads = DEFAULT_CLIENT_THREADS;
int num_requests = 1000000;

/*
 * This structure is used to store per-thread data in the client
 */
typedef struct {
    int epoll_fd;        /* epoll instance fd (per thread) */
    int socket_fd;       /* connected socket fd */
    long long total_rtt; /* sum of RTTs in microseconds */
    long total_messages; /* number of completed request-response pairs */
    float request_rate;  /* requests per second for this thread */
} client_thread_data_t;

static long long timeval_diff_us(const struct timeval *a, const struct timeval *b) {
    // returns b - a in microseconds
    long long sec = (long long)b->tv_sec - (long long)a->tv_sec;
    long long usec = (long long)b->tv_usec - (long long)a->tv_usec;
    return sec * 1000000LL + usec;
}

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int send_all(int fd, const void *buf, size_t len) {
    const char *p = (const char *)buf;
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, p + sent, len - sent, 0);
        if (n > 0) {
            sent += (size_t)n;
            continue;
        }
        if (n == -1 && (errno == EINTR)) continue;
        if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            // For simplicity, spin until writable. (Could also epoll for EPOLLOUT.)
            continue;
        }
        return -1;
    }
    return 0;
}

static int recv_all(int fd, void *buf, size_t len) {
    char *p = (char *)buf;
    size_t recvd = 0;
    while (recvd < len) {
        ssize_t n = recv(fd, p + recvd, len - recvd, 0);
        if (n > 0) {
            recvd += (size_t)n;
            continue;
        }
        if (n == 0) return 0; // peer closed
        if (n == -1 && errno == EINTR) continue;
        if (n == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            // caller should wait for EPOLLIN
            return -2;
        }
        return -1;
    }
    return 1; // got full len
}

/*
 * This function runs in a separate client thread to handle communication with the server
 */
void *client_thread_func(void *arg) {
    client_thread_data_t *data = (client_thread_data_t *)arg;
    struct epoll_event event, events[MAX_EVENTS];
    char recv_buf[MESSAGE_SIZE];

    // Exactly 16 bytes, no null terminator
    static const char send_buf[MESSAGE_SIZE] = {
        'A','B','C','D','E','F','G','H',
        'I','J','K','M','L','N','O','P'
    };

    // Register the connected socket in this thread's epoll
    memset(&event, 0, sizeof(event));
    event.events = EPOLLIN;          // wait for server response (readable)
    event.data.fd = data->socket_fd;
    if (epoll_ctl(data->epoll_fd, EPOLL_CTL_ADD, data->socket_fd, &event) == -1) {
        perror("epoll_ctl (client add socket)");
        return NULL;
    }

    data->total_rtt = 0;
    data->total_messages = 0;

    // Track request rate using wall-clock time for the whole loop
    struct timeval thread_start, thread_end;
    gettimeofday(&thread_start, NULL);

    for (int i = 0; i < num_requests; i++) {
        struct timeval start, end;
        gettimeofday(&start, NULL);

        // Send 16 bytes
        if (send_all(data->socket_fd, send_buf, MESSAGE_SIZE) != 0) {
            perror("send");
            break;
        }

        // Wait for response using epoll
        while (1) {
            int nfds = epoll_wait(data->epoll_fd, events, MAX_EVENTS, -1);
            if (nfds == -1) {
                if (errno == EINTR) continue;
                perror("epoll_wait (client)");
                goto done;
            }

            int got_reply = 0;
            for (int e = 0; e < nfds; e++) {
                if (events[e].data.fd == data->socket_fd && (events[e].events & EPOLLIN)) {
                    // Read exactly 16 bytes (may need multiple recv calls)
                    while (1) {
                        int r = recv_all(data->socket_fd, recv_buf, MESSAGE_SIZE);
                        if (r == 1) { // full reply
                            got_reply = 1;
                            break;
                        } else if (r == 0) { // server closed
                            goto done;
                        } else if (r == -2) {
                            // need more EPOLLIN
                            break;
                        } else {
                            perror("recv");
                            goto done;
                        }
                    }
                }
                if (got_reply) break;
            }

            if (got_reply) break;
        }

        gettimeofday(&end, NULL);
        data->total_rtt += timeval_diff_us(&start, &end);
        data->total_messages += 1;
    }

done:
    gettimeofday(&thread_end, NULL);
    long long elapsed_us = timeval_diff_us(&thread_start, &thread_end);
    double elapsed_s = (elapsed_us > 0) ? (elapsed_us / 1000000.0) : 0.0;

    if (elapsed_s > 0.0) {
        data->request_rate = (float)(data->total_messages / elapsed_s);
    } else {
        data->request_rate = 0.0f;
    }

    // Cleanup thread resources
    if (data->socket_fd >= 0) close(data->socket_fd);
    if (data->epoll_fd >= 0) close(data->epoll_fd);

    return NULL;
}

/*
 * This function orchestrates multiple client threads
 */
void run_client() {
    pthread_t threads[num_client_threads];
    client_thread_data_t thread_data[num_client_threads];
    struct sockaddr_in server_addr;

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(server_port);
    if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid server_ip: %s\n", server_ip);
        exit(1);
    }

    // Create socket + epoll for each thread, connect, then launch thread
    for (int i = 0; i < num_client_threads; i++) {
        thread_data[i].socket_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (thread_data[i].socket_fd < 0) {
            perror("socket (client)");
            exit(1);
        }

        // Optional: nonblocking is helpful with epoll-based IO
        if (set_nonblocking(thread_data[i].socket_fd) == -1) {
            perror("set_nonblocking (client socket)");
            // not fatal, but usually works
        }

        // Connect (for nonblocking connect, handle EINPROGRESS)
        int rc = connect(thread_data[i].socket_fd, (struct sockaddr *)&server_addr, sizeof(server_addr));
        if (rc == -1) {
            if (errno != EINPROGRESS) {
                perror("connect (client)");
                close(thread_data[i].socket_fd);
                exit(1);
            }
            // Wait briefly for connection to complete by polling writability could be done,
            // but many environments connect quickly. We'll proceed and let send/epoll expose issues.
        }

        thread_data[i].epoll_fd = epoll_create1(0);
        if (thread_data[i].epoll_fd < 0) {
            perror("epoll_create1 (client)");
            close(thread_data[i].socket_fd);
            exit(1);
        }

        thread_data[i].total_rtt = 0;
        thread_data[i].total_messages = 0;
        thread_data[i].request_rate = 0.0f;

        pthread_create(&threads[i], NULL, client_thread_func, &thread_data[i]);
    }

    // Wait and aggregate
    long long total_rtt = 0;
    long total_messages = 0;
    float total_request_rate = 0.0f;

    for (int i = 0; i < num_client_threads; i++) {
        pthread_join(threads[i], NULL);

        if (thread_data[i].total_messages > 0) {
            long long avg_thread_rtt = thread_data[i].total_rtt / thread_data[i].total_messages;
            printf("[Thread %d] Avg RTT: %lld us | Request Rate: %f messages/s | Messages: %ld\n",
                   i, avg_thread_rtt, thread_data[i].request_rate, thread_data[i].total_messages);
        } else {
            printf("[Thread %d] No completed messages.\n", i);
        }

        total_rtt += thread_data[i].total_rtt;
        total_messages += thread_data[i].total_messages;
        total_request_rate += thread_data[i].request_rate;
    }

    if (total_messages > 0) {
        printf("Average RTT: %lld us\n", total_rtt / total_messages);
    } else {
        printf("Average RTT: N/A (no messages)\n");
    }
    printf("Total Request Rate: %f messages/s\n", total_request_rate);
}

void run_server() {
    int listen_fd = -1;
    int epoll_fd = -1;
    struct sockaddr_in addr;

    listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        perror("socket (server)");
        exit(1);
    }

    int opt = 1;
    if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt (SO_REUSEADDR)");
        // not fatal
    }

    if (set_nonblocking(listen_fd) == -1) {
        perror("set_nonblocking (listen_fd)");
        // not fatal, but recommended
    }

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server_port);
    if (inet_pton(AF_INET, server_ip, &addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid server_ip: %s\n", server_ip);
        close(listen_fd);
        exit(1);
    }

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind (server)");
        close(listen_fd);
        exit(1);
    }

    if (listen(listen_fd, SOMAXCONN) < 0) {
        perror("listen (server)");
        close(listen_fd);
        exit(1);
    }

    epoll_fd = epoll_create1(0);
    if (epoll_fd < 0) {
        perror("epoll_create1 (server)");
        close(listen_fd);
        exit(1);
    }

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    ev.data.fd = listen_fd;

    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev) < 0) {
        perror("epoll_ctl (server add listen_fd)");
        close(epoll_fd);
        close(listen_fd);
        exit(1);
    }

    printf("Server listening on %s:%d\n", server_ip, server_port);

    struct epoll_event events[MAX_EVENTS];

    while (1) {
        int nfds = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);
        if (nfds < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait (server)");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            int fd = events[i].data.fd;

            if (fd == listen_fd) {
                // Accept as many as possible (nonblocking)
                while (1) {
                    int client_fd = accept(listen_fd, NULL, NULL);
                    if (client_fd < 0) {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        perror("accept (server)");
                        break;
                    }

                    set_nonblocking(client_fd);

                    struct epoll_event cev;
                    memset(&cev, 0, sizeof(cev));
                    cev.events = EPOLLIN;
                    cev.data.fd = client_fd;

                    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &cev) < 0) {
                        perror("epoll_ctl (server add client_fd)");
                        close(client_fd);
                    }
                }
            } else {
                // Read message and echo back
                char buf[MESSAGE_SIZE];

                // Try to read exactly 16 bytes; if not enough, keep reading until EAGAIN
                int r = recv_all(fd, buf, MESSAGE_SIZE);

                if (r == 1) {
                    if (send_all(fd, buf, MESSAGE_SIZE) != 0) {
                        perror("send_all (server echo)");
                        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                        close(fd);
                    }
                } else if (r == 0) {
                    // client closed
                    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                    close(fd);
                } else if (r == -2) {
                    // not enough data yet, wait for next EPOLLIN
                    continue;
                } else {
                    perror("recv_all (server)");
                    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                    close(fd);
                }
            }
        }
    }

    close(epoll_fd);
    close(listen_fd);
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
