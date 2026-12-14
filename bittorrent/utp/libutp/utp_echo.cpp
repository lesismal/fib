// utp_echo: an echo over libutp on the loopback, the same shape as the fib
// uTP benchmark (bittorrent/utp/bench_test.go): 64 KiB bursts written on one
// connection and echoed back, timed. One process, two libutp contexts, each
// with its own UDP socket on 127.0.0.1.
#include <arpa/inet.h>
#include <assert.h>
#include <errno.h>
#include <initializer_list>
#include <netinet/in.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <fcntl.h>
#include <unistd.h>

#include "utp.h"

struct Ctx {
	utp_context *u;
	int fd;
};

static Ctx g_srv, g_cli;
static utp_socket *g_srvSock, *g_cliSock;
static size_t g_target, g_sent, g_recvd;
static bool g_done;
static char g_burst[64 << 10];

static double now_s() {
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return ts.tv_sec + ts.tv_nsec / 1e9;
}

static uint64 cb_sendto(utp_callback_arguments *a) {
	Ctx *c = (Ctx *)utp_context_get_userdata(a->context);
	sendto(c->fd, a->buf, a->len, 0, a->address, a->address_len);
	return 0;
}

static uint64 cb_firewall(utp_callback_arguments *) { return 0; }

static uint64 cb_error(utp_callback_arguments *a) {
	fprintf(stderr, "libutp error: %s\n", utp_error_code_names[a->error_code]);
	return 0;
}

static uint64 srv_accept(utp_callback_arguments *a) {
	g_srvSock = a->socket;
	return 0;
}

// The echo's own pending bytes: utp_write takes what the window allows, so
// what it does not take waits here until the socket is writable again.
static char g_pending[4 << 20];
static size_t g_pendingLen;

static void srv_flush() {
	while (g_srvSock && g_pendingLen > 0) {
		ssize_t w = utp_write(g_srvSock, g_pending, g_pendingLen);
		if (w <= 0) {
			return;
		}
		if ((size_t)w < g_pendingLen) {
			memmove(g_pending, g_pending + w, g_pendingLen - (size_t)w);
		}
		g_pendingLen -= (size_t)w;
	}
}

static uint64 srv_read(utp_callback_arguments *a) {
	if (a->len > 0 && g_srvSock) {
		size_t n = a->len;
		if (n > sizeof(g_pending) - g_pendingLen) {
			n = sizeof(g_pending) - g_pendingLen;
		}
		memcpy(g_pending + g_pendingLen, a->buf, n);
		g_pendingLen += n;
	}
	utp_read_drained(a->socket);
	srv_flush();
	return 0;
}

static uint64 srv_state(utp_callback_arguments *a) {
	if (a->state == UTP_STATE_CONNECT || a->state == UTP_STATE_WRITABLE) {
		srv_flush();
	}
	return 0;
}

static void cli_write() {
	if (!g_cliSock) {
		return;
	}
	while (g_sent < g_target) {
		size_t n = g_target - g_sent;
		if (n > sizeof(g_burst)) {
			n = sizeof(g_burst);
		}
		ssize_t w = utp_write(g_cliSock, g_burst, n);
		if (w <= 0) {
			return;
		}
		g_sent += (size_t)w;
	}
}

static uint64 cli_state(utp_callback_arguments *a) {
	if (a->state == UTP_STATE_CONNECT || a->state == UTP_STATE_WRITABLE) {
		cli_write();
	}
	return 0;
}

static uint64 cli_read(utp_callback_arguments *a) {
	g_recvd += a->len;
	utp_read_drained(a->socket);
	if (g_recvd >= g_target) {
		g_done = true;
	}
	return 0;
}

int main(int argc, char **argv) {
	g_target = argc > 1 ? strtoull(argv[1], NULL, 10) : (256ull << 20);
	for (size_t i = 0; i < sizeof(g_burst); i++) {
		g_burst[i] = (char)('a' + i % 26);
	}

	g_srv.fd = socket(AF_INET, SOCK_DGRAM, 0);
	g_cli.fd = socket(AF_INET, SOCK_DGRAM, 0);
	if (g_srv.fd < 0 || g_cli.fd < 0) {
		perror("socket");
		return 1;
	}
	struct sockaddr_in sa;
	memset(&sa, 0, sizeof(sa));
	sa.sin_family = AF_INET;
	sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	if (bind(g_srv.fd, (struct sockaddr *)&sa, sizeof(sa)) != 0) {
		perror("bind");
		return 1;
	}
	if (bind(g_cli.fd, (struct sockaddr *)&sa, sizeof(sa)) != 0) {
		perror("bind");
		return 1;
	}
	// Big socket buffers and non-blocking sockets: the loop drains each
	// socket whole, so the kernel does not drop datagrams between reads.
	int bufsz = 4 << 20;
	for (int fd : {g_srv.fd, g_cli.fd}) {
		setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufsz, sizeof(bufsz));
		setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bufsz, sizeof(bufsz));
		fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
	}
	socklen_t sl = sizeof(sa);
	if (getsockname(g_srv.fd, (struct sockaddr *)&sa, &sl) != 0) {
		perror("getsockname");
		return 1;
	}

	g_srv.u = utp_init(2);
	g_cli.u = utp_init(2);
	assert(g_srv.u && g_cli.u);
	utp_context_set_userdata(g_srv.u, &g_srv);
	utp_context_set_userdata(g_cli.u, &g_cli);
	for (utp_context *u : {g_srv.u, g_cli.u}) {
		utp_set_callback(u, UTP_SENDTO, &cb_sendto);
		utp_set_callback(u, UTP_ON_FIREWALL, &cb_firewall);
		utp_set_callback(u, UTP_ON_ERROR, &cb_error);
	}
	utp_set_callback(g_srv.u, UTP_ON_ACCEPT, &srv_accept);
	utp_set_callback(g_srv.u, UTP_ON_READ, &srv_read);
	utp_set_callback(g_srv.u, UTP_ON_STATE_CHANGE, &srv_state);
	utp_set_callback(g_cli.u, UTP_ON_STATE_CHANGE, &cli_state);
	utp_set_callback(g_cli.u, UTP_ON_READ, &cli_read);

	// The server's listening socket takes no connect; the client's connects
	// to the server's UDP port.
	utp_create_socket(g_srv.u);
	g_cliSock = utp_create_socket(g_cli.u);
	if (utp_connect(g_cliSock, (struct sockaddr *)&sa, sizeof(sa)) != 0) {
		fprintf(stderr, "utp_connect failed\n");
		return 1;
	}

	double start = now_s();
	char buf[2048];
	for (;;) {
		struct timeval tv = {0, 200};
		fd_set rd;
		FD_ZERO(&rd);
		FD_SET(g_srv.fd, &rd);
		FD_SET(g_cli.fd, &rd);
		int maxfd = g_srv.fd > g_cli.fd ? g_srv.fd : g_cli.fd;
		int rc = select(maxfd + 1, &rd, NULL, NULL, &tv);
		Ctx *ctxs[2] = {&g_srv, &g_cli};
		int fds[2] = {g_srv.fd, g_cli.fd};
		for (int i = 0; i < 2; i++) {
			if (rc > 0 && FD_ISSET(fds[i], &rd)) {
				// Drain the socket: every datagram queued is one the other
				// side sent, and processing one per select is what kept the
				// window from filling.
				for (;;) {
					struct sockaddr_in from;
					socklen_t flen = sizeof(from);
					ssize_t n = recvfrom(fds[i], buf, sizeof(buf), 0, (struct sockaddr *)&from, &flen);
					if (n < 0) {
						break;
					}
					utp_process_udp(ctxs[i]->u, (const byte *)buf, (size_t)n,
							(struct sockaddr *)&from, flen);
				}
			}
			utp_check_timeouts(ctxs[i]->u);
			utp_issue_deferred_acks(ctxs[i]->u);
		}
		cli_write();
		srv_flush();
		if (g_done) {
			break;
		}
		if (now_s() - start > 60) {
			fprintf(stderr, "timed out: sent %zu, received %zu of %zu\n", g_sent, g_recvd, g_target);
			return 2;
		}
	}
	double elapsed = now_s() - start;
	printf("libutp echo: %zu bytes each way in %.3f s = %.1f MB/s (one way)\n",
	       g_recvd, elapsed, (double)g_recvd / elapsed / (1024.0 * 1024.0));
	utp_close(g_cliSock);
	return 0;
}
