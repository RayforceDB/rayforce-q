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

/*
 * rayforce_q.c — the glue that turns a plain rayforce binary into rayforce-q.
 */

#include "q.h"        /* q_connect / q_send / q_close            */
#include "q_server.h" /* q_serve, q_conn_*, ray_poll_t           */

#include "core/runtime.h" /* ray_runtime_get_poll                */
#include "lang/env.h"     /* ray_env_bind, ray_env_bind_flat     */
#include "lang/eval.h"    /* ray_fn_*, RAY_FN_NONE               */

#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

/* Connections live on the event loop whenever there is one — that is what
 * makes a handle able to receive pushes and not just answers. A host without
 * a poll (a binding embedding only the client, the .rfl test driver) keeps
 * the plain blocking q.c path, and the handle stays the raw socket fd.
 *
 * The two are never mixed inside one process, so a handle is unambiguous:
 * with a poll every handle is a selector id, without one every handle is an
 * fd. */
static ray_poll_t *q_poll(void) { return (ray_poll_t *)ray_runtime_get_poll(); }

static int q_parse_port(const char *s, int *out) {
  if (s == NULL || *s == '\0')
    return 0;
  errno = 0;
  char *end = NULL;
  long v = strtol(s, &end, 10);
  if (errno != 0 || end == s || *end != '\0' || v < 1 || v > 65535)
    return 0;
  *out = (int)v;
  return 1;
}

static int64_t q_atom_i64(ray_t *a, int *ok) {
  *ok = 1;
  if (a == NULL) {
    *ok = 0;
    return 0;
  }
  switch (a->type) {
  case -RAY_I64:
    return a->i64;
  case -RAY_I32:
    return a->i32;
  case -RAY_I16:
    return a->i16;
  case -RAY_U8:
    return a->u8;
  default:
    *ok = 0;
    return 0;
  }
}

static int64_t q_handle_i64(ray_t *a, int *ok) {
  if (a != NULL && a->type == -RAY_I64 && a->i64 >= 0) {
    *ok = 1;
    return a->i64;
  }
  *ok = 0;
  return 0;
}

static ray_t *q_copy_str_arg(ray_t *a, const char *name, char *buf,
                             size_t cap) {
  buf[0] = '\0';
  if (a == NULL)
    return NULL;
  if (a->type != -RAY_STR)
    return ray_error("type", ".q.connect: %s must be a string", name);
  size_t n = ray_str_len(a);
  if (n >= cap)
    return ray_error("length", ".q.connect: %s too long", name);
  memcpy(buf, ray_str_ptr(a), n);
  buf[n] = '\0';
  return NULL;
}

/* The options a trailing symbol of .q.connect may name: 'trusted, the
 * attach flag Q_CONN_TRUSTED. Returns NULL with *flags set, or an error. */
static ray_t *q_connect_option(ray_t *a, unsigned *flags) {
  ray_t *name = ray_sym_str(a->i64); /* borrowed */
  const char *s = name ? ray_str_ptr(name) : NULL;
  size_t len = name ? ray_str_len(name) : 0;
  if (s != NULL && len == 7 && memcmp(s, "trusted", 7) == 0) {
    *flags |= Q_CONN_TRUSTED;
    return NULL;
  }
  return ray_error("domain", ".q.connect: the option must be 'trusted");
}

/* (.q.connect host port [user password [timeout_ms]] ['trusted]) -> handle
 *
 * A trailing 'trusted evaluates what the peer pushes unrestricted, even under
 * -U (q_conn_attach_opts, Q_CONN_TRUSTED). Without a poll there is nothing
 * pushed to evaluate, so it changes nothing. */
static ray_t *qb_connect(ray_t **args, int64_t n) {
  unsigned flags = 0;
  if (n >= 3 && n <= 6 && args[n - 1] != NULL &&
      args[n - 1]->type == -RAY_SYM) {
    ray_t *opt_err = q_connect_option(args[n - 1], &flags);
    if (opt_err)
      return opt_err;
    n--;
  }
  if (n < 2 || n > 5)
    return ray_error(
        "arity",
        ".q.connect: host port [user password [timeout_ms]] ['trusted]");
  if (args[0] == NULL || args[0]->type != -RAY_STR)
    return ray_error("type", ".q.connect: host must be a string");
  int ok;
  int64_t port = q_atom_i64(args[1], &ok);
  if (!ok)
    return ray_error("type", ".q.connect: port must be an integer");
  if (port < 1 || port > 65535)
    return ray_error("range", ".q.connect: port must be in 1..65535");

  char host[256];
  size_t hn = ray_str_len(args[0]);
  if (hn >= sizeof host)
    return ray_error("length", ".q.connect: host too long");
  memcpy(host, ray_str_ptr(args[0]), hn);
  host[hn] = '\0';

  if (n >= 3 && (args[2] == NULL || args[2]->type != -RAY_STR))
    return ray_error("type", ".q.connect: user must be a string");
  if (n >= 4 && (args[3] == NULL || args[3]->type != -RAY_STR))
    return ray_error("type", ".q.connect: password must be a string");

  char user[128], password[128];
  ray_t *arg_err =
      q_copy_str_arg(n >= 3 ? args[2] : NULL, "user", user, sizeof user);
  if (arg_err)
    return arg_err;
  arg_err = q_copy_str_arg(n >= 4 ? args[3] : NULL, "password", password,
                           sizeof password);
  if (arg_err)
    return arg_err;
  int timeout_ms = 0;
  if (n >= 5) {
    int tok;
    int64_t timeout_value = q_atom_i64(args[4], &tok);
    if (!tok || timeout_value < 0 || timeout_value > INT_MAX) {
      q_secure_zero(password, sizeof password);
      if (!tok)
        return ray_error("type", ".q.connect: timeout must be an integer");
      return ray_error("range", ".q.connect: timeout must be in 0..INT_MAX ms");
    }
    timeout_ms = (int)timeout_value;
  }

  int fd = q_connect(host, (int)port, user, password, timeout_ms);
  q_secure_zero(password, sizeof password);
  if (fd < 0) {
    switch (fd) {
    case Q_ERR_TIMEOUT:
      return ray_error("timeout", ".q.connect: connect timed out");
    case Q_ERR_HANDSHAKE:
      return ray_error("auth", ".q.connect: handshake/auth failed");
    default:
      return ray_error("connect", ".q.connect: connect failed");
    }
  }

  ray_poll_t *poll = q_poll();
  if (poll == NULL)
    return ray_i64(fd);

  int64_t id = q_conn_attach_opts(poll, fd, flags);
  if (id < 0) {
    q_close(fd);
    return ray_error("connect", ".q.connect: cannot attach to the event loop");
  }
  return ray_i64(id);
}

/* (.q.send handle msg) -> decoded response (may itself be a Q server error). */
static ray_t *qb_send(ray_t *handle, ray_t *msg) {
  int ok;
  int64_t fd = q_handle_i64(handle, &ok);
  if (!ok)
    return ray_error("type", ".q.send: handle must be a non-negative i64");

  ray_poll_t *poll = q_poll();
  if (poll != NULL)
    return q_conn_send(poll, fd, msg);
  if (fd > INT_MAX)
    return ray_error("range", ".q.send: handle exceeds the socket range");

  char err[128] = {0};
  ray_t *res = q_send((int)fd, msg, err, sizeof err);
  if (res == NULL) {
    /* Distinguish a closed/invalid fd and an expired .q.connect timeout
     * from a transport failure. */
    const char *code = strstr(err, "handle")      ? "handle"
                       : strstr(err, "timed out") ? "timeout"
                                                  : "send";
    return ray_error(code, "%s", err[0] ? err : ".q.send: send failed");
  }
  return res;
}

/* (.q.close handle) -> null. */
static ray_t *qb_close(ray_t *handle) {
  int ok;
  int64_t fd = q_handle_i64(handle, &ok);
  if (!ok)
    return ray_error("type", ".q.close: handle must be a non-negative i64");

  ray_poll_t *poll = q_poll();
  if (poll != NULL) {
    if (!q_conn_is_handle(poll, fd))
      return ray_error("handle", ".q.close: not an open Q connection");
    q_conn_close(poll, fd);
  } else if (fd > INT_MAX) {
    return ray_error("range", ".q.close: handle exceeds the socket range");
  } else if (q_close((int)fd) < 0) {
    return ray_error("handle", ".q.close: not an open connection");
  }
  return RAY_NULL_OBJ;
}

/* (.q.handle) -> the connection (inbound or outbound) whose frame is being
 * handled, or whose close hook is running; -1 outside such a handler. */
static ray_t *qb_handle(ray_t **args, int64_t n) {
  (void)args;
  if (n != 0)
    return ray_error("arity", ".q.handle takes no arguments");
  return ray_i64(q_poll() != NULL ? q_conn_current() : -1);
}

/* (.q.post handle msg) -> null. Sends msg as a q ASYNC frame on any open q
 * connection, inbound or outbound, without waiting: how a publisher pushes
 * (`upd; data) to a subscriber it learned from (.q.handle). */
static ray_t *qb_post(ray_t *handle, ray_t *msg) {
  int ok;
  int64_t id = q_handle_i64(handle, &ok);
  if (!ok)
    return ray_error("type", ".q.post: handle must be a non-negative i64");
  ray_poll_t *poll = q_poll();
  if (poll == NULL)
    return ray_error("handle", ".q.post: needs an event loop (no poll)");
  ray_t *err = q_conn_post(poll, id, msg);
  return err ? err : RAY_NULL_OBJ;
}

/* (.q.handles) -> a table of the open inbound q connections: handle,
 * queued_bytes, limit_bytes. Restricted, like .q.post: the handles it lists
 * are the means to post to other peers. */
static ray_t *qb_handles(ray_t **args, int64_t n) {
  (void)args;
  if (n != 0)
    return ray_error("arity", ".q.handles takes no arguments");
  return q_conn_table(q_poll());
}

/* (.q.on 'sync|'async|'close|'open fn) -> null. Registers (or, for a
 * non-lambda, clears) the hook for inbound q frames; see q_server.h. */
static ray_t *qb_on(ray_t *kind, ray_t *fn) {
  if (kind == NULL || kind->type != -RAY_SYM)
    return ray_error("type",
                     ".q.on: hook must be 'sync, 'async, 'close or 'open");
  ray_t *name = ray_sym_str(kind->i64); /* borrowed */
  const char *s = name ? ray_str_ptr(name) : NULL;
  size_t n = name ? ray_str_len(name) : 0;
  int which = -1;
  if (s != NULL) {
    if (n == 4 && memcmp(s, "sync", 4) == 0)
      which = Q_HOOK_SYNC;
    else if (n == 5 && memcmp(s, "async", 5) == 0)
      which = Q_HOOK_ASYNC;
    else if (n == 5 && memcmp(s, "close", 5) == 0)
      which = Q_HOOK_CLOSE;
    else if (n == 4 && memcmp(s, "open", 4) == 0)
      which = Q_HOOK_OPEN;
  }
  if (which < 0)
    return ray_error("domain",
                     ".q.on: hook must be 'sync, 'async, 'close or 'open");
  q_hook_set(which, fn);
  return RAY_NULL_OBJ;
}

/* (.q.dispatch_sync req) -> the reply to a sync q request: the `.q.on 'sync`
 * hook's value, or the default evaluation without one. The journal records a
 * hooked request as a call of this, so a replay re-runs the hook. */
static ray_t *qb_dispatch_sync(ray_t *req) { return q_dispatch_sync(req); }

/* (.q.as_kind 'datetime value) -> a reply-local q wire-kind wrapper. */
static ray_t *qb_as_kind(ray_t *kind, ray_t *value) {
  return q_wrap_as_kind(kind, value);
}

/* (.q.with_kinds schema table) -> a reply-local per-column wrapper. */
static ray_t *qb_with_kinds(ray_t *schema, ray_t *value) {
  return q_wrap_with_kinds(schema, value);
}

/* (.q.readonly) -> the allow-list of read-only request heads (a symbol vector);
 * (.q.readonly syms) sets it and returns it, an empty vector clears; see
 * q_server.h. */
static ray_t *qb_readonly(ray_t **args, int64_t n) {
  if (n > 1)
    return ray_error("arity", ".q.readonly takes zero or one argument");
  if (n == 1) {
    ray_t *a = args[0];
    int ok = a != NULL && !RAY_IS_ERR(a) &&
             (a->type == RAY_SYM || (a->type >= 0 && ray_len(a) == 0));
    if (!ok || q_readonly_set(a) != 0)
      return ray_error("type", ".q.readonly: expected a symbol vector");
  }
  return q_readonly_get();
}

/* (.q.querylog) -> whether q requests are written to the core's query log;
 * (.q.querylog true|false) sets it and returns it. Off by default; see
 * q_server.h. */
static ray_t *qb_querylog(ray_t **args, int64_t n) {
  if (n > 1)
    return ray_error("arity", ".q.querylog takes zero or one argument");
  if (n == 1) {
    ray_t *a = args[0];
    if (a == NULL || RAY_IS_ERR(a) || a->type != -RAY_BOOL)
      return ray_error("type", ".q.querylog: expected true or false");
    q_querylog_set(a->b8 != 0);
  }
  return ray_bool(q_querylog_get() != 0);
}

/* Bind a builtin under its reserved-namespace name (`.q.*`): ray_env_bind
 * builds the namespace dict, ray_env_bind_flat registers the flat name for REPL
 * completion. */
static void q_bind(const char *name, ray_t *fn) {
  int64_t id = ray_sym_intern(name, strlen(name));
  ray_env_bind(id, fn);
  ray_env_bind_flat(id, fn);
}

/* Call once after ray_runtime_create(), before the REPL / script runs. */
void q_env_register(void) {
  ray_t *f;

  /* A runtime that is gone took its hooks' heap with it. */
  q_hooks_forget();
  q_readonly_forget();
  q_querylog_forget();

  f = ray_fn_vary(".q.connect", RAY_FN_RESTRICTED, qb_connect);
  q_bind(".q.connect", f);
  ray_release(f);

  f = ray_fn_binary(".q.send", RAY_FN_RESTRICTED, qb_send);
  q_bind(".q.send", f);
  ray_release(f);

  f = ray_fn_unary(".q.close", RAY_FN_RESTRICTED, qb_close);
  q_bind(".q.close", f);
  ray_release(f);

  f = ray_fn_vary(".q.handle", RAY_FN_NONE, qb_handle);
  q_bind(".q.handle", f);
  ray_release(f);

  f = ray_fn_vary(".q.handles", RAY_FN_RESTRICTED, qb_handles);
  q_bind(".q.handles", f);
  ray_release(f);

  f = ray_fn_binary(".q.post", RAY_FN_RESTRICTED, qb_post);
  q_bind(".q.post", f);
  ray_release(f);

  f = ray_fn_binary(".q.on", RAY_FN_RESTRICTED, qb_on);
  q_bind(".q.on", f);
  ray_release(f);

  f = ray_fn_vary(".q.readonly", RAY_FN_RESTRICTED, qb_readonly);
  q_bind(".q.readonly", f);
  ray_release(f);

  f = ray_fn_vary(".q.querylog", RAY_FN_RESTRICTED, qb_querylog);
  q_bind(".q.querylog", f);
  ray_release(f);

  f = ray_fn_unary(".q.dispatch_sync", RAY_FN_NONE, qb_dispatch_sync);
  q_bind(".q.dispatch_sync", f);
  ray_release(f);

  f = ray_fn_binary(".q.as_kind", RAY_FN_NONE, qb_as_kind);
  q_bind(".q.as_kind", f);
  ray_release(f);

  f = ray_fn_binary(".q.with_kinds", RAY_FN_NONE, qb_with_kinds);
  q_bind(".q.with_kinds", f);
  ray_release(f);
}

/* Whether `-q` started a listener. The core's main() keeps a process alive
 * for its own `-p` listener only; the patched main() asks this too, so a
 * process serving Q is not taken for a one-shot script. */
static int q_listening;
int q_serve_active(void) { return q_listening; }

#ifndef RAY_POLL_AUTH_API
/* A core without the public verifier cannot enforce -u/-U here. Refuse the
 * listener rather than starting a port that silently ignores its password. */
static int q_auth_unavailable(int argc, char **argv) {
  static const char *const with_value[] = {
      "-p", "--port", "-c", "--cores", "-t", "--timeit", "-Q",
      "--querylog", "-f", "--file", "-u", "-U", "-l", "-L",
      "-m", "--mem", "-q", "--q-serve", NULL};
  int password = 0;
  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "--") == 0) break;
    if (strcmp(argv[i], "-u") == 0 || strcmp(argv[i], "-U") == 0)
      password = 1;
    for (int k = 0; with_value[k]; k++)
      if (strcmp(argv[i], with_value[k]) == 0) { i++; break; }
  }
  if (password)
    fprintf(stderr, "q: -u/-U with -q needs a core with RAY_POLL_AUTH_API\n");
  return password;
}
#endif

/* Folded entry point, called from the rayforce binary's main().
 * Returns the listener id on success, 0 when no Q-server flag is present,
 * or -1 when a Q-server flag is malformed or cannot be started. */
int64_t q_serve_from_args(ray_poll_t *poll, int argc, char **argv) {
  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "--") == 0)
      break;
    if (strcmp(argv[i], "-q") == 0 || strcmp(argv[i], "--q-serve") == 0) {
      if (i + 1 >= argc) {
        fprintf(stderr, "q: missing port after %s (expected 1..65535)\n",
                argv[i]);
        return -1;
      }
      /* PORT or HOST:PORT (mirrors the core's --port HOST:PORT). The host
       * comes from the argument, else RAYFORCE_Q_BIND_HOST, else loopback:
       * a q listener evaluates what it is sent, so it must be asked for
       * before it faces the network ("0.0.0.0" binds every interface). */
      const char *spec = argv[++i];
      char host[64];
      const char *arg_host = NULL;
      const char *colon = strrchr(spec, ':');
      if (colon != NULL) {
        size_t hn = (size_t)(colon - spec);
        if (hn >= sizeof host) {
          fprintf(stderr, "q: invalid host in %s\n", spec);
          return -1;
        }
        memcpy(host, spec, hn);
        host[hn] = '\0';
        arg_host = host;
        spec = colon + 1;
      }
      int port = 0;
      if (!q_parse_port(spec, &port)) {
        fprintf(stderr, "q: invalid port %s (expected 1..65535)\n", spec);
        return -1;
      }
#ifndef RAY_POLL_AUTH_API
      if (q_auth_unavailable(argc, argv)) return -1;
#endif
      const char *bind_host = arg_host;
      if (bind_host == NULL || *bind_host == '\0')
        bind_host = getenv("RAYFORCE_Q_BIND_HOST");
      if (bind_host == NULL || *bind_host == '\0')
        bind_host = "127.0.0.1";
      int64_t id = q_serve_at(poll, bind_host, port);
      q_listening = id >= 0;
      return id;
    }
  }
  return 0;
}
