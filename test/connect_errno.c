/*
 * Copyright (c) 2026 RayforceDB Team
 * All rights reserved.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a
 * copy of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 */


/* Exercise the public client against a synthetic address list. Only this
 * translation unit substitutes system calls, including both cleanup calls. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "core/sock.h"

struct attempt {
  int socket_error;
  int connect_error;
  int so_error; /* EINPROGRESS with no SO_ERROR scripted means poll expires */
};

static struct {
  const char *name;
  int gai, timeout_ms;
  struct addrinfo list[3];
  struct sockaddr addr[3];
  const struct attempt *attempts;
  int count, opened, closed, resolved, freed;
  int flags, connected, polled, queried;
} fixture;

#define CHECK(expr)                                                            \
  do {                                                                         \
    if (!(expr)) {                                                             \
      fprintf(stderr, "connect errno (%s): expected %s at line %d\n",           \
              fixture.name, #expr, __LINE__);                                  \
      exit(1);                                                                 \
    }                                                                          \
  } while (0)

static int mock_getaddrinfo(const char *host, const char *service,
                            const struct addrinfo *hints,
                            struct addrinfo **res) {
  CHECK(!fixture.resolved && host && !strcmp(service, "5010"));
  CHECK(hints->ai_socktype == SOCK_STREAM);
  fixture.resolved = 1;
  *res = fixture.count ? fixture.list : NULL;
  errno = ENOMEM;
  return fixture.gai;
}

static void mock_freeaddrinfo(struct addrinfo *res) {
  CHECK(res == fixture.list && !fixture.freed);
  fixture.freed = 1;
  errno = EIO;
}

static int mock_socket(int family, int type, int protocol) {
  CHECK(fixture.resolved && !fixture.freed && fixture.opened < fixture.count);
  CHECK(family == AF_INET && type == SOCK_STREAM && protocol == 0);
  int err = fixture.attempts[fixture.opened++].socket_error;
  if (err) {
    errno = err;
    return -1;
  }
  fixture.flags = fixture.connected = fixture.polled = fixture.queried = 0;
  return 100 + fixture.opened;
}

static const struct attempt *current(int fd) {
  CHECK(fixture.opened && fd == 100 + fixture.opened && !fixture.freed);
  return &fixture.attempts[fixture.opened - 1];
}

static int mock_fcntl(int fd, int cmd, int flags) {
  current(fd);
  CHECK(fixture.timeout_ms > 0);
  if (cmd == F_GETFL)
    return fixture.flags;
  CHECK(cmd == F_SETFL);
  fixture.flags = flags;
  return 0;
}

static int mock_connect(int fd, const struct sockaddr *addr, socklen_t len) {
  const struct attempt *a = current(fd);
  CHECK(addr == &fixture.addr[fixture.opened - 1] && len == sizeof *addr);
  CHECK(!!(fixture.flags & O_NONBLOCK) == (fixture.timeout_ms > 0));
  CHECK(!fixture.connected && a->connect_error);
  fixture.connected = 1;
  errno = a->connect_error;
  return -1;
}

static int mock_poll(struct pollfd *p, nfds_t n, int ms) {
  CHECK(n == 1 && p->events == POLLOUT && ms == fixture.timeout_ms);
  const struct attempt *a = current(p->fd);
  CHECK(fixture.connected && a->connect_error == EINPROGRESS && !fixture.polled);
  fixture.polled = 1;
  p->revents = a->so_error ? POLLOUT | POLLERR : 0;
  return p->revents != 0;
}

static int mock_getsockopt(int fd, int level, int opt, void *val,
                           socklen_t *len) {
  const struct attempt *a = current(fd);
  CHECK(fixture.polled && a->so_error && !fixture.queried);
  CHECK(level == SOL_SOCKET && opt == SO_ERROR && *len == sizeof(int));
  fixture.queried = 1;
  *(int *)val = a->so_error;
  return 0;
}

static int mock_close(int fd) {
  const struct attempt *a = current(fd);
  CHECK(fixture.connected && fixture.polled == (a->connect_error == EINPROGRESS));
  CHECK(fixture.queried == (a->so_error != 0));
  fixture.connected = 0;
  fixture.closed++;
  errno = ENOSPC;
  return -1;
}

/* A failed open must never reach the handshake or keepalive setup. */
static int unexpected_io(int fd, ...) {
  fprintf(stderr, "%s: unexpected I/O on fd %d\n", fixture.name, fd);
  exit(1);
}

#define getaddrinfo mock_getaddrinfo
#define freeaddrinfo mock_freeaddrinfo
#define socket mock_socket
#define fcntl mock_fcntl
#define connect mock_connect
#define poll mock_poll
#define getsockopt mock_getsockopt
#define close mock_close
#define setsockopt unexpected_io
#define send unexpected_io
#define recv unexpected_io
#define ray_sock_set_keepalive unexpected_io
#include "../q.c"

static void check_result(int rc, int saved, int want_rc, int want_errno,
                         int want_gai) {
  int gai = q_connect_gai_error();
  if (rc != want_rc || saved != want_errno || gai != want_gai) {
    fprintf(stderr, "%s: rc/errno/gai = %d/%d/%d, expected %d/%d/%d\n",
            fixture.name, rc, saved, gai, want_rc, want_errno, want_gai);
    exit(1);
  }
}

static void check_failure(const char *name, int gai, int ms,
                          const struct attempt *attempts, int n, int want_rc,
                          int want_errno, int want_gai) {
  memset(&fixture, 0, sizeof fixture);
  fixture.name = name;
  fixture.gai = gai;
  fixture.timeout_ms = ms;
  fixture.attempts = attempts;
  fixture.count = n;
  CHECK(n <= 3);
  int expected_closes = 0;
  for (int i = 0; i < n; i++) {
    fixture.list[i] = (struct addrinfo){
        .ai_family = AF_INET,
        .ai_socktype = SOCK_STREAM,
        .ai_addr = &fixture.addr[i],
        .ai_addrlen = sizeof fixture.addr[i],
        .ai_next = i + 1 < n ? &fixture.list[i + 1] : NULL};
    expected_closes += !attempts[i].socket_error;
  }
  errno = EBADF;
  int rc = q_connect("fixture", 5010, NULL, NULL, ms);
  check_result(rc, errno, want_rc, want_errno, want_gai);
  CHECK(fixture.resolved && fixture.opened == n);
  CHECK(fixture.closed == expected_closes && fixture.freed == (n > 0));
}

static void connect_errno_checks(void) {
  check_failure("noname", EAI_NONAME, 0, NULL, 0, Q_ERR_SOCKET, 0, EAI_NONAME);
#ifdef EAI_SYSTEM
  check_failure("system", EAI_SYSTEM, 0, NULL, 0, Q_ERR_SOCKET, ENOMEM,
                EAI_SYSTEM);
#endif
  /* Even an early validation failure must clear the previous resolver code. */
  fixture.name = "bad port";
  errno = EBADF;
  int rc = q_connect("fixture", 70000, NULL, NULL, 1);
  check_result(rc, errno, Q_ERR_SOCKET, EINVAL, 0);
  fixture.name = "null host";
  errno = EBADF;
  rc = q_connect(NULL, 5010, NULL, NULL, 0);
  check_result(rc, errno, Q_ERR_SOCKET, EINVAL, 0);
  fixture.name = "empty host";
  errno = EBADF;
  rc = q_connect_opts("", 5010, NULL, NULL, 0, Q_KEEPALIVE_OFF);
  check_result(rc, errno, Q_ERR_SOCKET, EINVAL, 0);

  check_failure("empty list", 0, 0, NULL, 0, Q_ERR_SOCKET, 0, EAI_NONAME);
  const struct attempt refused = {.connect_error = ECONNREFUSED};
  const struct attempt pending = {.connect_error = EINPROGRESS,
                                  .so_error = ECONNREFUSED};
  const struct attempt timeout = {.connect_error = EINPROGRESS};
  const struct attempt unsupported = {.socket_error = EAFNOSUPPORT};
  check_failure("blocking", 0, 0, &refused, 1, Q_ERR_SOCKET, ECONNREFUSED, 0);
  check_failure("immediate", 0, 37, &refused, 1, Q_ERR_SOCKET, ECONNREFUSED, 0);
  check_failure("SO_ERROR", 0, 37, &pending, 1, Q_ERR_SOCKET, ECONNREFUSED, 0);
  check_failure("poll timeout", 0, 37, &timeout, 1, Q_ERR_TIMEOUT, ETIMEDOUT, 0);

  const struct attempt mixed[] = {timeout, pending, unsupported};
  check_failure("timeout wins", 0, 37, mixed, 3, Q_ERR_TIMEOUT, ETIMEDOUT, 0);
  const struct attempt connects[] = {
      {.connect_error = ENETUNREACH}, pending, unsupported};
  check_failure("last connect wins", 0, 37, connects, 3, Q_ERR_SOCKET,
                ECONNREFUSED, 0);
  const struct attempt sockets[] = {unsupported, {.socket_error = EMFILE}};
  check_failure("last socket wins", 0, 0, sockets, 2, Q_ERR_SOCKET, EMFILE, 0);
}

int main(void) {
  connect_errno_checks();
  puts("connect errno checks passed");
  return 0;
}
