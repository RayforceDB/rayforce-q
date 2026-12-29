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

#define _GNU_SOURCE
/*
 * Q IPC wire-format client core (see q.h). Language-neutral
 */

#include "q.h"
/* q_decode_bounded is declared in q_server.h, so check the definition against
 * it where the header ships beside q.c. A binding that copies q.c and q.h alone
 * still builds. */
#if defined(__has_include)
#if __has_include("q_server.h")
#include "q_server.h"
#endif
#endif

#include "core/runtime.h" /* ray_error_msg (not public before core v3) */
#include "core/ipc.h"  /* RAY_IPC_KEEPALIVE_* */
#include "core/sock.h" /* ray_sock_set_keepalive */
#include "table/sym.h" /* RAY_SYM_W64 */

_Static_assert(Q_KEEPALIVE_AUTO == RAY_IPC_KEEPALIVE_AUTO &&
                   Q_KEEPALIVE_OFF == RAY_IPC_KEEPALIVE_OFF,
               "q keepalive constants must mean what the core's do");

#include <errno.h>
#include <fcntl.h>
#include <math.h>
#include <netdb.h>
#include <poll.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

/* Two helpers the rayforce core public header does not (yet) export. Defined
 * here so q stays self-contained and binding-independent. */

/* Dict attr bit on ray_t->attrs (v2: a dict is RAY_LIST + this bit).
 * Value must match src/mem/heap.h. */
#ifndef RAY_ATTR_DICT
#define RAY_ATTR_DICT 0x02
#endif

/* Byte width of a fixed-size scalar/vec element, for both atom (negative) and
 * vec (positive) type codes. Returns 0 for variable-width/unknown types
 * (RAY_LIST, RAY_SYM, RAY_STR, RAY_TABLE, RAY_DICT, ...). */
static inline size_t ray_scalar_elem_size(int8_t type) {
  switch (type < 0 ? -type : type) {
  case RAY_BOOL:
  case RAY_U8:
    return 1;
  case RAY_I16:
    return 2;
  case RAY_I32:
  case RAY_DATE:
  case RAY_TIME:
  case RAY_F32:
    return 4;
  case RAY_I64:
  case RAY_F64:
  case RAY_TIMESTAMP:
#if Q_HAVE_TIMESPAN
  case RAY_TIMESPAN:
#endif
    return 8;
  case RAY_GUID:
    return 16;
  default:
    return 0;
  }
}

#define Q_KB 1  /* boolean      */
#define Q_UU 2  /* guid (16B)   */
#define Q_KG 4  /* byte         */
#define Q_KH 5  /* short        */
#define Q_KI 6  /* int          */
#define Q_KJ 7  /* long         */
#define Q_KE 8  /* real (f32)   */
#define Q_KF 9  /* float (f64)  */
#define Q_KC 10 /* char         */
#define Q_KS 11 /* symbol       */
#define Q_KP 12 /* timestamp    */
#define Q_KM 13 /* month        */
#define Q_KD 14 /* date         */
#define Q_KZ 15 /* datetime     */
#define Q_KN 16 /* timespan     */
#define Q_KU 17 /* minute       */
#define Q_KV 18 /* second       */
#define Q_KT 19 /* time         */
#define Q_XT 98 /* table        */
#define Q_XD 99 /* dict         */
#define Q_ID 101 /* identity     */
#define Q_ERR (-128)

#define Q_MSG_SYNC 1
#define Q_MSG_RESPONSE 2
#define Q_CAP_MAX 3
/* The most a classic header's 4-byte size can declare, less the header. A
 * connection this process opened takes frames up to it: the peer is one the
 * caller chose, and capability 3 lets it send no more. q_server.c holds a
 * connection its listener accepted to 256 MiB instead. */
#define Q_MAX_CLIENT_BODY ((int64_t)INT32_MAX - (int64_t)sizeof(q_header_t))

typedef struct {
  uint8_t endianness;
  uint8_t msgtype;
  uint8_t compressed;
  uint8_t reserved;
  uint32_t size;
} q_header_t;

#define Q_LITTLE_ENDIAN 1

static void q_set_err(char *err, size_t errlen, const char *msg) {
  if (err != NULL && errlen > 0)
    snprintf(err, errlen, "%s", msg);
}

static void q_suppress_sigpipe(int fd) {
#ifdef SO_NOSIGPIPE
  int yes = 1;
  setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof yes);
#else
  (void)fd;
#endif
}

/* A decode error. ray_error keeps only the first 7 bytes of its code, so the
 * text goes in the message too, where ray_error_msg() reads it whole. */
static ray_t *q_des_err(const char *msg) { return ray_error(msg, "%s", msg); }

/* Build a v2 table from a RAY_SYM-vec of column ids and an array of column
 * vectors. Retains each column internally; the caller keeps ownership of the
 * inputs. (Local copy so q has no binding-specific dependencies.) */
static ray_t *q_build_table(const int64_t *col_ids, ray_t *const *cols,
                            int64_t ncols) {
  ray_t *tbl = ray_table_new(ncols);
  if (tbl == NULL)
    return q_des_err("table_new failed");
  if (RAY_IS_ERR(tbl))
    return tbl;
  for (int64_t i = 0; i < ncols; i++) {
    if (cols[i] == NULL) {
      ray_release(tbl);
      return q_des_err("table column is null");
    }
    /* ray_table_add_col retains the column internally and may return a new
     * pointer on realloc. It consumes tbl on every path, failure included,
     * so a failed add has already released it. */
    ray_t *res = ray_table_add_col(tbl, col_ids[i], cols[i]);
    if (res == NULL || RAY_IS_ERR(res))
      return res ? res : q_des_err("table_add_col failed");
    tbl = res;
  }
  return tbl;
}

static void q_release_any(ray_t *obj) {
  if (obj == NULL)
    return;
  if (RAY_IS_ERR(obj))
    ray_error_free(obj);
  else
    ray_release(obj);
}

static ssize_t q_recv_all(int fd, void *buf, size_t n) {
  size_t total = 0;
  uint8_t *p = (uint8_t *)buf;
  while (total < n) {
    ssize_t r = recv(fd, p + total, n - total, 0);
    if (r == 0) {
      errno = ECONNRESET;
      return -1;
    }
    if (r < 0) {
      if (errno == EINTR)
        continue;
      return -1;
    }
    total += (size_t)r;
  }
  return (ssize_t)total;
}

static ssize_t q_send_all(int fd, const void *buf, size_t n) {
  q_suppress_sigpipe(fd);
  size_t total = 0;
  const uint8_t *p = (const uint8_t *)buf;
  while (total < n) {
#ifdef MSG_NOSIGNAL
    ssize_t r = send(fd, p + total, n - total, MSG_NOSIGNAL);
#else
    ssize_t r = send(fd, p + total, n - total, 0);
#endif
    if (r <= 0) {
      if (r < 0 && errno == EINTR)
        continue;
      return -1;
    }
    total += (size_t)r;
  }
  return (ssize_t)total;
}

/* Connect one address with an optional timeout (ms)
 * Returns 0 on success, -1 on plain failure, -2 on timeout. On failure errno
 * names the cause: the connect error (also when it arrives through SO_ERROR
 * after a non-blocking connect), or ETIMEDOUT when the timeout ran out. */
static int q_connect_one(const struct addrinfo *p, int timeout_ms, int fd) {
  if (timeout_ms <= 0)
    return connect(fd, p->ai_addr, p->ai_addrlen) == 0 ? 0 : -1;

  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
    return -1;

  int rc = connect(fd, p->ai_addr, p->ai_addrlen);
  if (rc == 0) {
    fcntl(fd, F_SETFL, flags);
    return 0;
  }
  if (errno != EINPROGRESS)
    return -1;

  struct pollfd pfd = {.fd = fd, .events = POLLOUT};
  int pr;
  do {
    pr = poll(&pfd, 1, timeout_ms);
  } while (pr < 0 && errno == EINTR);
  if (pr == 0) {
    errno = ETIMEDOUT; /* not the EINPROGRESS connect left */
    return -2;         /* timeout */
  }
  if (pr < 0)
    return -1;

  int soerr = 0;
  socklen_t slen = sizeof soerr;
  if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &slen) < 0)
    return -1;
  if (soerr != 0) {
    errno = soerr; /* the connect's own failure, e.g. ECONNREFUSED */
    return -1;
  }

  fcntl(fd, F_SETFL, flags); /* back to blocking */
  return 0;
}

/* The getaddrinfo code of this thread's latest q_connect_opts call, read by
 * q_connect_gai_error. */
static _Thread_local int q_gai_error;

/* Open a TCP connection. On failure errno names the cause and survives the
 * cleanup (close, freeaddrinfo); a name that does not resolve leaves its
 * EAI_* code in q_gai_error. */
static int q_open_socket(const char *host, int port, int timeout_ms,
                         int *timed_out) {
  *timed_out = 0;
  char service[16];
  snprintf(service, sizeof(service), "%d", port);

  struct addrinfo hints = {0};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;

  struct addrinfo *res = NULL;
  int gai = getaddrinfo(host, service, &hints, &res);
  if (gai != 0 || res == NULL) {
    int saved = errno;
    q_gai_error = gai != 0 ? gai : EAI_NONAME;
#ifdef EAI_SYSTEM
    /* EAI_SYSTEM: errno holds the cause. Any other code has no errno that
     * means it, so errno is cleared rather than left naming something
     * earlier. */
    errno = gai == EAI_SYSTEM ? saved : 0;
#else
    (void)saved;
    errno = 0;
#endif
    return -1;
  }

  int fd = -1;
  int any_timeout = 0;
  int sock_err = 0, conn_err = 0;
  for (struct addrinfo *p = res; p != NULL; p = p->ai_next) {
    fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
    if (fd < 0) {
      sock_err = errno;
      continue;
    }
    int rc = q_connect_one(p, timeout_ms, fd);
    if (rc == 0)
      break;
    conn_err = errno;
    if (rc == -2)
      any_timeout = 1;
    close(fd);
    fd = -1;
  }
  freeaddrinfo(res);
  if (fd < 0) {
    *timed_out = any_timeout;
    /* A timeout on any address is reported as Q_ERR_TIMEOUT, so errno then
     * says ETIMEDOUT. Otherwise the last connect failure, or the last socket
     * failure when no address got as far as connect (a family the host cannot
     * open must not hide a refused connect on another). */
    errno = any_timeout ? ETIMEDOUT : conn_err ? conn_err : sock_err;
  }
  return fd;
}

/* Apply a send/recv timeout (ms) to a connected socket. */
static void q_set_timeout(int fd, int timeout_ms) {
  if (timeout_ms <= 0)
    return;
  struct timeval tv = {.tv_sec = timeout_ms / 1000,
                       .tv_usec = (timeout_ms % 1000) * 1000};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
}

static int8_t q_type_of(int8_t ray_type) {
  int sign = (ray_type < 0) ? -1 : 1;
  int t = (ray_type < 0) ? -ray_type : ray_type;
  switch (t) {
  case RAY_BOOL:
    return (int8_t)(sign * Q_KB);
  case RAY_U8:
    return (int8_t)(sign * Q_KG);
  case RAY_I16:
    return (int8_t)(sign * Q_KH);
  case RAY_I32:
    return (int8_t)(sign * Q_KI);
  case RAY_I64:
    return (int8_t)(sign * Q_KJ);
  case RAY_F32:
    return (int8_t)(sign * Q_KE);
  case RAY_F64:
    return (int8_t)(sign * Q_KF);
  case RAY_DATE:
    return (int8_t)(sign * Q_KD);
  case RAY_TIME:
    return (int8_t)(sign * Q_KT);
  case RAY_TIMESTAMP:
    return (int8_t)(sign * Q_KP);
#if Q_HAVE_TIMESPAN
  case RAY_TIMESPAN:
    return (int8_t)(sign * Q_KN);
#endif
  case RAY_GUID:
    return (int8_t)(sign * Q_UU);
  case RAY_SYM:
    return (int8_t)(sign * Q_KS);
  case RAY_STR:
    return (int8_t)(sign * Q_KC);
  case RAY_LIST:
    return 0;
  case RAY_TABLE:
    return Q_XT;
  case RAY_DICT:
    return Q_XD;
  case RAY_ERROR:
    return Q_ERR;
  default:
    return 0;
  }
}

/* Keep all recursive codec walks bounded. A frame-size limit alone does not
 * prevent a tiny, deeply nested list from exhausting the C stack. */
#define Q_MAX_NESTING 128
#define Q_SIZE_OVERFLOW (-1)

/* The text of a q error frame for a RAY_ERROR. The code alone is all the
 * object carries; the explanation lives in the runtime's last-error slot
 * (ray_error_msg), which the server loads with the error it is about to send
 * (see q_send_result). q shows the frame as `'<text>`, so give it
 * "code: message" -- or the message alone when it already starts with the
 * code -- and the bare code when there is no message. */
static size_t q_error_text(ray_t *obj, char *buf, size_t cap) {
  const char *code = ray_err_code(obj);
  const char *msg = ray_error_msg();
  if (code == NULL)
    code = "";
  size_t cl = strlen(code);
  int n;
  if (msg == NULL || msg[0] == '\0')
    n = snprintf(buf, cap, "%s", code);
  else if (cl > 0 && strncmp(msg, code, cl) == 0 &&
           (msg[cl] == '\0' || msg[cl] == ':' || msg[cl] == ' '))
    n = snprintf(buf, cap, "%s", msg);
  else
    n = snprintf(buf, cap, "%s%s%s", code, cl ? ": " : "", msg);
  if (n < 0)
    return 0;
  return (size_t)n < cap ? (size_t)n : cap - 1;
}

enum {
  Q_WRAP_AS_KIND = 1,
  Q_WRAP_WITH_KINDS = 2,
};

/* A wrapper is a normal owning RAY_LIST for core lifecycle purposes, tagged
 * in its otherwise-unused aux bytes with an address no Rayfall value can
 * manufacture accidentally. It is therefore not confused with an ordinary
 * application LIST shape, while old cores can still retain/release it. */
static const char q_kind_wrapper_magic;

static int q_kind_from_sym(ray_t *kind) {
  if (kind == NULL || kind->type != -RAY_SYM)
    return 0;
  ray_t *name = ray_sym_str(kind->i64);
  const char *s = name ? ray_str_ptr(name) : NULL;
  size_t n = name ? ray_str_len(name) : 0;
  int wire = 0;
  if (s != NULL) {
    if (n == 8 && memcmp(s, "datetime", 8) == 0)
      wire = Q_KZ;
    else if (n == 5 && memcmp(s, "month", 5) == 0)
      wire = Q_KM;
    else if (n == 6 && memcmp(s, "minute", 6) == 0)
      wire = Q_KU;
    else if (n == 6 && memcmp(s, "second", 6) == 0)
      wire = Q_KV;
  }
  if (name)
    ray_release(name);
  return wire;
}

static ray_t *q_wrap_value(int mode, ray_t *spec, ray_t *value) {
  if (spec == NULL || value == NULL)
    return ray_error("type", "q: wire-kind wrapper arguments cannot be null");
  ray_t *wrapper = ray_list_new(0);
  if (wrapper != NULL && !RAY_IS_ERR(wrapper))
    wrapper = ray_list_append(wrapper, spec);
  if (wrapper != NULL && !RAY_IS_ERR(wrapper))
    wrapper = ray_list_append(wrapper, value);
  if (wrapper == NULL || RAY_IS_ERR(wrapper))
    return wrapper ? wrapper : ray_error("oom", "q: wire-kind wrapper alloc");
  wrapper->slice_parent = (ray_t *)(uintptr_t)&q_kind_wrapper_magic;
  wrapper->slice_offset = mode;
  return wrapper;
}

ray_t *q_wrap_as_kind(ray_t *kind, ray_t *value) {
  if (q_kind_from_sym(kind) == 0)
    return ray_error("domain", ".q.as_kind: kind must be 'datetime, 'month, "
                               "'minute or 'second");
  return q_wrap_value(Q_WRAP_AS_KIND, kind, value);
}

ray_t *q_wrap_with_kinds(ray_t *schema, ray_t *value) {
  if (schema == NULL || schema->type != RAY_DICT)
    return ray_error("type", ".q.with_kinds: schema must be a symbol dict");
  if (value == NULL || (value->type != RAY_TABLE && value->type != RAY_DICT))
    return ray_error("type", ".q.with_kinds: value must be a table or dict");
  return q_wrap_value(Q_WRAP_WITH_KINDS, schema, value);
}

static int q_unwrap_kind(ray_t *obj, int *mode, ray_t **spec, ray_t **value) {
  if (obj == NULL || obj->type != RAY_LIST || obj->len != 2 ||
      obj->slice_parent != (ray_t *)(uintptr_t)&q_kind_wrapper_magic ||
      (obj->slice_offset != Q_WRAP_AS_KIND &&
       obj->slice_offset != Q_WRAP_WITH_KINDS))
    return 0;
  *mode = (int)obj->slice_offset;
  ray_t **items = (ray_t **)ray_data(obj);
  *spec = items[0];
  *value = items[1];
  return 1;
}

static _Thread_local char q_encode_detail[256];

static void q_encode_error(const char *fmt, ...) {
  if (q_encode_detail[0] != '\0')
    return;
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(q_encode_detail, sizeof q_encode_detail, fmt, ap);
  va_end(ap);
}

static int64_t q_size_obj(ray_t *obj, int depth);
static int64_t q_ser_obj(uint8_t *buf, ray_t *obj);
static ray_t *q_des_obj(uint8_t **buf, int64_t *len, int depth);
static inline int64_t q_kz_days_to_nanos(double days);
static int32_t q_km_months_to_days(int32_t months, int32_t unused);

/* Resolve element i of a SYM vector to its string atom.  Splayed/mmap SYM
 * vectors carry narrow storage widths (attrs low bits, RAY_SYM_W8..W64)
 * and ids that are positions in the vector's own resolution domain (the
 * table's symfile), not runtime intern ids — reading them as int64_t
 * runtime ids walks off the payload and resolves garbage.  The runtime
 * W64 case degenerates to the old ray_sym_str behavior.  The returned
 * atom is BORROWED from the domain: do not release. */
static ray_t *q_sym_vec_str(ray_t *obj, int64_t i) {
  const void *p = ray_data(obj);
  int64_t id;
  switch (obj->attrs & 0x03) { /* storage width bits: RAY_SYM_W8..W64 */
  case RAY_SYM_W8:
    id = ((const uint8_t *)p)[i];
    break;
  case RAY_SYM_W16:
    id = ((const uint16_t *)p)[i];
    break;
  case RAY_SYM_W32:
    id = ((const uint32_t *)p)[i];
    break;
  default:
    id = ((const int64_t *)p)[i];
    break;
  }
  return ray_sym_domain_str(ray_sym_vec_domain(obj), id);
}

/* q has no string-vector type. In a table it represents text columns either
 * as a general list of char vectors or, when every cell is one character, as
 * one char vector. The ordinary decoder maps a char vector to a RAY_STR atom,
 * which is right outside a table but is not a valid multi-row column. Convert
 * both table-only shapes to the native RAY_STR vector. Returns NULL when col
 * is not one of those shapes, otherwise a newly-owned vector or error. */
static ray_t *q_table_str_col(ray_t *col) {
  int64_t n;
  ray_t **items = NULL;
  if (col != NULL && col->type == -RAY_STR) {
    n = (int64_t)ray_str_len(col);
  } else if (col != NULL && col->type == RAY_LIST && col->len > 0) {
    n = col->len;
    items = (ray_t **)ray_data(col);
    for (int64_t i = 0; i < n; i++)
      if (items[i] == NULL || items[i]->type != -RAY_STR)
        return NULL;
  } else {
    return NULL;
  }

  ray_t *out = ray_vec_new(RAY_STR, n);
  if (out == NULL || RAY_IS_ERR(out))
    return out ? out : q_des_err("q: string column alloc failed");
  for (int64_t i = 0; i < n; i++) {
    const char *s;
    size_t len;
    if (items != NULL) {
      s = ray_str_ptr(items[i]);
      len = ray_str_len(items[i]);
    } else {
      s = ray_str_ptr(col) + i;
      len = 1;
    }
    ray_t *next = ray_str_vec_append(out, s, len);
    if (next == NULL || RAY_IS_ERR(next)) {
      ray_release(out);
      return next ? next : q_des_err("q: string column append failed");
    }
    out = next;
  }
  return out;
}

/* Replace *col with its native RAY_STR form when it is one of the q text
 * column shapes q_table_str_col converts. Returns NULL when *col was kept or
 * replaced, or an error; *col stays owned by the caller either way. Both
 * table builders, q_make_table and q_des_table_cols, run every column
 * through it (#98). */
static ray_t *q_table_text_col(ray_t **col) {
  ray_t *str_col = q_table_str_col(*col);
  if (str_col == NULL)
    return NULL;
  if (RAY_IS_ERR(str_col))
    return str_col;
  ray_release(*col);
  *col = str_col;
  return NULL;
}

/* Build a v2 table from RAY_SYM-vec of names and RAY_LIST of vectors. */
static ray_t *q_make_table(ray_t *keys, ray_t *vals) {
  if (keys == NULL || vals == NULL || keys->type != RAY_SYM ||
      vals->type != RAY_LIST || keys->len != vals->len) {
    if (keys)
      ray_release(keys);
    if (vals)
      ray_release(vals);
    return q_des_err("q: malformed table — expected (sym-vec, list)");
  }
  ray_t **cols = (ray_t **)ray_data(vals);
  for (int64_t i = 0; i < vals->len; i++) {
    ray_t *e = q_table_text_col(&cols[i]);
    if (e != NULL) {
      ray_release(keys);
      ray_release(vals);
      return e;
    }
  }
  ray_t *tbl = q_build_table((const int64_t *)ray_data(keys),
                             (ray_t *const *)cols, keys->len);
  ray_release(keys);
  ray_release(vals);
  return tbl;
}

/* Build a dict from its decoded keys and values; consumes both refs. A plain
 * dict (e.g. `a`b!1 2) becomes a native rayforce dict. A keyed table arrives
 * as a dict whose key and value are both tables. Rayforce has no keyed-table
 * type here, so keep that as a 2-element RAY_LIST + ATTR_DICT (key-table,
 * value-table). */
static ray_t *q_make_dict(ray_t *keys, ray_t *vals) {
  if (keys->type == RAY_TABLE && vals->type == RAY_TABLE) {
    ray_t *kt = ray_list_new(0);
    kt = ray_list_append(kt, keys);
    ray_release(keys); /* append retains; drop our ref */
    kt = ray_list_append(kt, vals);
    ray_release(vals);
    if (kt && !RAY_IS_ERR(kt))
      kt->attrs |= RAY_ATTR_DICT;
    return kt;
  }
  if (keys->type == RAY_TABLE || vals->type == RAY_TABLE) {
    ray_release(keys);
    ray_release(vals);
    return q_des_err("q: unsupported table dictionary");
  }
  return ray_dict_new(keys, vals); /* consumes both refs */
}

static int q_add_size(int64_t *size, int64_t part) {
  if (part < 0 || *size > INT64_MAX - part)
    return -1;
  *size += part;
  return 0;
}

static int q_is_keyed_table(ray_t *obj) {
  if (obj == NULL || obj->type != RAY_LIST || !(obj->attrs & RAY_ATTR_DICT) ||
      obj->len != 2)
    return 0;
  ray_t **items = (ray_t **)ray_data(obj);
  return items[0] != NULL && items[1] != NULL && items[0]->type == RAY_TABLE &&
         items[1]->type == RAY_TABLE;
}

static const char *q_wire_kind_name(int wire) {
  switch (wire) {
  case Q_KZ:
    return "datetime";
  case Q_KM:
    return "month";
  case Q_KU:
    return "minute";
  case Q_KV:
    return "second";
  default:
    return "unknown";
  }
}

static int q_wire_kind_ray_type(int wire) {
  switch (wire) {
  case Q_KZ:
    return RAY_TIMESTAMP;
  case Q_KM:
    return RAY_DATE;
  case Q_KU:
  case Q_KV:
    return RAY_TIME;
  default:
    return 0;
  }
}

static void q_kind_value_error(const char *column, int64_t row, int wire,
                               const char *reason) {
  if (column != NULL)
    q_encode_error("q: encode %s row %lld as %s: %s", column,
                   (long long)row, q_wire_kind_name(wire), reason);
  else if (row >= 0)
    q_encode_error("q: encode row %lld as %s: %s", (long long)row,
                   q_wire_kind_name(wire), reason);
  else
    q_encode_error("q: encode as %s: %s", q_wire_kind_name(wire), reason);
}

static int q_timestamp_to_datetime(int64_t ns, double *out) {
  if (ns == NULL_I64) {
    *out = NAN;
    return 1;
  }
  if (ns % 1000000LL != 0)
    return 0;
  double days = ((double)(ns / 1000000LL)) / 86400000.0;
  if (q_kz_days_to_nanos(days) != ns)
    return 0;
  *out = days;
  return 1;
}

static int q_date_to_month(int32_t days, int32_t *out) {
  if (days == NULL_I32) {
    *out = NULL_I32;
    return 1;
  }
  /* Howard Hinnant's civil_from_days inverse. `days` uses the 2000 epoch;
   * 10957 shifts it to days since 1970 before the algorithm's 719468 bias. */
  int64_t z = (int64_t)days + 10957 + 719468;
  int64_t era = (z >= 0 ? z : z - 146096) / 146097;
  unsigned doe = (unsigned)(z - era * 146097); /* [0, 146096] */
  unsigned yoe =
      (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
  int64_t y = (int64_t)yoe + era * 400;
  unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  unsigned mp = (5 * doy + 2) / 153;
  unsigned day = doy - (153 * mp + 2) / 5 + 1;
  int month = (int)mp + (mp < 10 ? 3 : -9);
  y += month <= 2;
  int64_t month_count = (y - 2000) * 12 + month - 1;
  if (day != 1 || month_count <= INT32_MIN || month_count >= INT32_MAX)
    return 0;
  *out = (int32_t)month_count;
  return 1;
}

static int q_time_to_scaled(int32_t ms, int wire, int32_t *out) {
  if (ms == NULL_I32) {
    *out = NULL_I32;
    return 1;
  }
  int32_t scale = wire == Q_KU ? 60000 : 1000;
  if (ms < 0 || ms >= 86400000 || ms % scale != 0)
    return 0;
  *out = ms / scale;
  return 1;
}

static int q_kind_value_valid(ray_t *obj, int wire, const char *column) {
  int expected = q_wire_kind_ray_type(wire);
  int actual = obj ? (obj->type < 0 ? -obj->type : obj->type) : 0;
  if (expected == 0 || actual != expected) {
    if (column != NULL)
      q_encode_error("q: encode %s as %s: incompatible engine type", column,
                     q_wire_kind_name(wire));
    else
      q_encode_error("q: encode as %s: incompatible engine type",
                     q_wire_kind_name(wire));
    return 0;
  }
  int atom = obj->type < 0;
  int64_t n = atom ? 1 : obj->len;
  if (n < 0 || (!atom && n > UINT32_MAX)) {
    q_kind_value_error(column, -1, wire, "invalid vector length");
    return 0;
  }
  for (int64_t i = 0; i < n; i++) {
    int ok = 0;
    if (wire == Q_KZ) {
      const int64_t *v = atom ? &obj->i64 : (const int64_t *)ray_data(obj);
      double encoded;
      ok = q_timestamp_to_datetime(v[i], &encoded);
    } else {
      const int32_t *v = atom ? &obj->i32 : (const int32_t *)ray_data(obj);
      int32_t encoded;
      ok = wire == Q_KM ? q_date_to_month(v[i], &encoded)
                        : q_time_to_scaled(v[i], wire, &encoded);
    }
    if (!ok) {
      const char *reason =
          wire == Q_KZ ? "value is not exactly millisecond-representable"
          : wire == Q_KM ? "date is not the first day of a month"
          : wire == Q_KU ? "time is not a whole in-range minute"
                         : "time is not a whole in-range second";
      q_kind_value_error(column, atom ? -1 : i, wire, reason);
      return 0;
    }
  }
  return 1;
}

static int64_t q_size_kind_value(ray_t *obj, int wire, const char *column) {
  if (!q_kind_value_valid(obj, wire, column))
    return Q_SIZE_OVERFLOW;
  int width = wire == Q_KZ ? 8 : 4;
  return obj->type < 0 ? 1 + width : 1 + 1 + 4 + obj->len * width;
}

static int64_t q_ser_kind_value(uint8_t *buf, ray_t *obj, int wire) {
  uint8_t *start = buf;
  int atom = obj->type < 0;
  *buf++ = (uint8_t)(atom ? -wire : wire);
  int64_t n = atom ? 1 : obj->len;
  if (!atom) {
    *buf++ = 0;
    uint32_t len32 = (uint32_t)n;
    memcpy(buf, &len32, 4);
    buf += 4;
  }
  for (int64_t i = 0; i < n; i++) {
    if (wire == Q_KZ) {
      const int64_t *v = atom ? &obj->i64 : (const int64_t *)ray_data(obj);
      double encoded;
      if (!q_timestamp_to_datetime(v[i], &encoded))
        return -1;
      memcpy(buf, &encoded, 8);
      buf += 8;
    } else {
      const int32_t *v = atom ? &obj->i32 : (const int32_t *)ray_data(obj);
      int32_t encoded;
      int ok = wire == Q_KM ? q_date_to_month(v[i], &encoded)
                            : q_time_to_scaled(v[i], wire, &encoded);
      if (!ok)
        return -1;
      memcpy(buf, &encoded, 4);
      buf += 4;
    }
  }
  return buf - start;
}

static int q_kind_from_name(ray_t *name);

static int q_schema_wire_at(ray_t *vals, int64_t i) {
  if (vals->type == RAY_SYM)
    return q_kind_from_name(q_sym_vec_str(vals, i));
  if (vals->type == RAY_LIST) {
    ray_t **items = (ray_t **)ray_data(vals);
    return q_kind_from_sym(items[i]);
  }
  return 0;
}

static int q_schema_valid(ray_t *schema) {
  if (schema == NULL || schema->type != RAY_DICT) {
    q_encode_error("q: wire-kind schema must be a symbol dict");
    return 0;
  }
  ray_t *keys = ray_dict_keys(schema);
  ray_t *vals = ray_dict_vals(schema);
  if (keys == NULL || vals == NULL || keys->type != RAY_SYM ||
      (vals->type != RAY_SYM && vals->type != RAY_LIST) ||
      keys->len != vals->len) {
    q_encode_error("q: wire-kind schema must map symbol columns to symbol kinds");
    return 0;
  }
  for (int64_t i = 0; i < vals->len; i++) {
    if (q_schema_wire_at(vals, i) == 0) {
      q_encode_error("q: wire-kind schema contains an unsupported kind");
      return 0;
    }
  }
  return 1;
}

static int q_name_equal(ray_t *a, ray_t *b) {
  return a != NULL && b != NULL && ray_str_len(a) == ray_str_len(b) &&
         memcmp(ray_str_ptr(a), ray_str_ptr(b), ray_str_len(a)) == 0;
}

/* A schema is reusable across heterogeneous collections of tables: each
 * individual table applies the intersection of its columns and the schema.
 * Still require every requested name to match somewhere in the wrapped value
 * so a typo cannot silently leave every matching value on its default kind. */
static int q_schema_name_present(ray_t *obj, ray_t *want, int depth) {
  if (obj == NULL || depth > Q_MAX_NESTING)
    return 0;
  if (obj->type == RAY_TABLE) {
    int64_t ncols = ray_table_ncols(obj);
    for (int64_t i = 0; i < ncols; i++) {
      ray_t *name = ray_sym_str(ray_table_col_name(obj, i));
      int equal = q_name_equal(name, want);
      if (name)
        ray_release(name);
      if (equal)
        return 1;
    }
    return 0;
  }
  if (obj->type == RAY_DICT)
    return q_schema_name_present(ray_dict_vals(obj), want, depth + 1);
  if (obj->type == RAY_LIST) {
    ray_t **items = (ray_t **)ray_data(obj);
    for (int64_t i = 0; i < obj->len; i++)
      if (q_schema_name_present(items[i], want, depth + 1))
        return 1;
  }
  return 0;
}

static int q_schema_names_match(ray_t *schema, ray_t *value) {
  ray_t *keys = ray_dict_keys(schema);
  for (int64_t i = 0; i < keys->len; i++) {
    ray_t *name = q_sym_vec_str(keys, i);
    if (q_schema_name_present(value, name, 0))
      continue;
    size_t n = name ? ray_str_len(name) : 0;
    if (n > 127)
      n = 127;
    q_encode_error("q: wire-kind schema column %.*s was not found",
                   (int)n, name ? ray_str_ptr(name) : "");
    return 0;
  }
  return 1;
}

static int q_kind_from_name(ray_t *name) {
  if (name == NULL)
    return 0;
  const char *s = ray_str_ptr(name);
  size_t n = ray_str_len(name);
  if (n == 8 && memcmp(s, "datetime", 8) == 0)
    return Q_KZ;
  if (n == 5 && memcmp(s, "month", 5) == 0)
    return Q_KM;
  if (n == 6 && memcmp(s, "minute", 6) == 0)
    return Q_KU;
  if (n == 6 && memcmp(s, "second", 6) == 0)
    return Q_KV;
  return 0;
}

static int q_schema_kind(ray_t *schema, int64_t column_id) {
  ray_t *column = ray_sym_str(column_id);
  if (column == NULL)
    return 0;
  ray_t *keys = ray_dict_keys(schema);
  ray_t *vals = ray_dict_vals(schema);
  const char *want = ray_str_ptr(column);
  size_t want_n = ray_str_len(column);
  int wire = 0;
  for (int64_t i = 0; i < keys->len; i++) {
    ray_t *key = q_sym_vec_str(keys, i);
    if (key != NULL && ray_str_len(key) == want_n &&
        memcmp(ray_str_ptr(key), want, want_n) == 0) {
      wire = q_schema_wire_at(vals, i);
      break;
    }
  }
  ray_release(column);
  return wire;
}

static void q_column_name(int64_t column_id, char *buf, size_t cap) {
  ray_t *name = ray_sym_str(column_id);
  size_t n = name ? ray_str_len(name) : 0;
  if (n >= cap)
    n = cap - 1;
  if (name && n)
    memcpy(buf, ray_str_ptr(name), n);
  buf[n] = '\0';
  if (name)
    ray_release(name);
}

static int64_t q_size_schema_value(ray_t *schema, ray_t *obj, int depth);
static int64_t q_ser_schema_value(uint8_t *buf, ray_t *schema, ray_t *obj);

static int64_t q_size_schema_table(ray_t *schema, ray_t *obj, int depth) {
  int64_t ncols = ray_table_ncols(obj);
  if (ncols < 0 || ncols > UINT32_MAX)
    return Q_SIZE_OVERFLOW;
  int64_t names = 1 + 1 + 4;
  int64_t cols = 1 + 1 + 4;
  for (int64_t i = 0; i < ncols; i++) {
    int64_t column_id = ray_table_col_name(obj, i);
    ray_t *name = ray_sym_str(column_id);
    int64_t name_size = name ? (int64_t)ray_str_len(name) + 1 : 1;
    if (name)
      ray_release(name);
    if (q_add_size(&names, name_size) < 0)
      return Q_SIZE_OVERFLOW;
    int wire = q_schema_kind(schema, column_id);
    ray_t *column = ray_table_get_col_idx(obj, i);
    int64_t column_size;
    if (wire != 0) {
      char label[128];
      q_column_name(column_id, label, sizeof label);
      column_size = q_size_kind_value(column, wire, label);
    } else {
      column_size = q_size_obj(column, depth + 1);
    }
    if (q_add_size(&cols, column_size) < 0)
      return Q_SIZE_OVERFLOW;
  }
  int64_t total = 3;
  if (q_add_size(&total, names) < 0 || q_add_size(&total, cols) < 0)
    return Q_SIZE_OVERFLOW;
  return total;
}

static int64_t q_size_schema_value(ray_t *schema, ray_t *obj, int depth) {
  if (depth > Q_MAX_NESTING)
    return Q_SIZE_OVERFLOW;
  if (obj == NULL)
    return Q_SIZE_OVERFLOW;
  if (obj->type == RAY_TABLE)
    return q_size_schema_table(schema, obj, depth);
  if (obj->type == RAY_DICT) {
    int64_t keys = q_size_obj(ray_dict_keys(obj), depth + 1);
    int64_t vals =
        q_size_schema_value(schema, ray_dict_vals(obj), depth + 1);
    if (keys < 0 || vals < 0 || keys > INT64_MAX - vals - 1)
      return Q_SIZE_OVERFLOW;
    return 1 + keys + vals;
  }
  if (obj->type == RAY_LIST) {
    if (obj->len < 0 || obj->len > UINT32_MAX)
      return Q_SIZE_OVERFLOW;
    int64_t size = 1 + 1 + 4;
    ray_t **items = (ray_t **)ray_data(obj);
    for (int64_t i = 0; i < obj->len; i++)
      if (q_add_size(&size,
                     q_size_schema_value(schema, items[i], depth + 1)) < 0)
        return Q_SIZE_OVERFLOW;
    return size;
  }
  q_encode_error("q: .q.with_kinds value must contain only tables");
  return Q_SIZE_OVERFLOW;
}

static int64_t q_ser_schema_table(uint8_t *buf, ray_t *schema, ray_t *obj) {
  uint8_t *start = buf;
  int64_t ncols = ray_table_ncols(obj);
  *buf++ = Q_XT;
  *buf++ = 0;
  *buf++ = Q_XD;
  *buf++ = Q_KS;
  *buf++ = 0;
  uint32_t kn = (uint32_t)ncols;
  memcpy(buf, &kn, 4);
  buf += 4;
  for (int64_t i = 0; i < ncols; i++) {
    ray_t *name = ray_sym_str(ray_table_col_name(obj, i));
    size_t n = name ? ray_str_len(name) : 0;
    if (name && n)
      memcpy(buf, ray_str_ptr(name), n);
    if (name)
      ray_release(name);
    buf[n] = 0;
    buf += n + 1;
  }
  *buf++ = 0;
  *buf++ = 0;
  memcpy(buf, &kn, 4);
  buf += 4;
  for (int64_t i = 0; i < ncols; i++) {
    int wire = q_schema_kind(schema, ray_table_col_name(obj, i));
    ray_t *column = ray_table_get_col_idx(obj, i);
    int64_t written = wire != 0 ? q_ser_kind_value(buf, column, wire)
                                : q_ser_obj(buf, column);
    if (written < 0)
      return -1;
    buf += written;
  }
  return buf - start;
}

static int64_t q_ser_schema_value(uint8_t *buf, ray_t *schema, ray_t *obj) {
  uint8_t *start = buf;
  if (obj->type == RAY_TABLE)
    return q_ser_schema_table(buf, schema, obj);
  if (obj->type == RAY_DICT) {
    *buf++ = Q_XD;
    int64_t written = q_ser_obj(buf, ray_dict_keys(obj));
    if (written < 0)
      return -1;
    buf += written;
    written = q_ser_schema_value(buf, schema, ray_dict_vals(obj));
    if (written < 0)
      return -1;
    return buf + written - start;
  }
  if (obj->type == RAY_LIST) {
    *buf++ = 0;
    *buf++ = 0;
    uint32_t len32 = (uint32_t)obj->len;
    memcpy(buf, &len32, 4);
    buf += 4;
    ray_t **items = (ray_t **)ray_data(obj);
    for (int64_t i = 0; i < obj->len; i++) {
      int64_t written = q_ser_schema_value(buf, schema, items[i]);
      if (written < 0)
        return -1;
      buf += written;
    }
    return buf - start;
  }
  return -1;
}

static int64_t q_size_obj(ray_t *obj, int depth) {
  if (depth > Q_MAX_NESTING)
    return Q_SIZE_OVERFLOW;
  if (obj == NULL || obj == RAY_NULL_OBJ)
    return 1 + 1; /* identity type + primitive code */

  int wrap_mode;
  ray_t *wrap_spec;
  ray_t *wrap_value;
  if (q_unwrap_kind(obj, &wrap_mode, &wrap_spec, &wrap_value)) {
    if (wrap_mode == Q_WRAP_AS_KIND)
      return q_size_kind_value(wrap_value, q_kind_from_sym(wrap_spec), NULL);
    if (!q_schema_valid(wrap_spec))
      return Q_SIZE_OVERFLOW;
    int64_t size = q_size_schema_value(wrap_spec, wrap_value, depth + 1);
    if (size < 0 || !q_schema_names_match(wrap_spec, wrap_value))
      return Q_SIZE_OVERFLOW;
    return size;
  }

  int8_t t = obj->type;

  /* Atoms */
  if (t < 0) {
    int abs_t = -t;
    switch (abs_t) {
    case RAY_BOOL:
    case RAY_U8:
      return 1 + 1;
    case RAY_I16:
      return 1 + 2;
    case RAY_I32:
    case RAY_DATE:
    case RAY_TIME:
    case RAY_F32:
      return 1 + 4;
    case RAY_I64:
    case RAY_TIMESTAMP:
#if Q_HAVE_TIMESPAN
    case RAY_TIMESPAN:
#endif
    case RAY_F64:
      return 1 + 8;
    case RAY_GUID:
      return 1 + 16;
    case RAY_SYM: {
      ray_t *s = ray_sym_str(obj->i64);
      int64_t n = s ? (int64_t)ray_str_len(s) : 0;
      if (s)
        ray_release(s);
      return 1 + n + 1; /* null-terminated */
    }
    case RAY_STR: {
      /* Single char goes as -KC atom; multi-char as KC vector. */
      int64_t n = (int64_t)ray_str_len(obj);
      if (n > UINT32_MAX)
        return Q_SIZE_OVERFLOW;
      if (n == 1)
        return 1 + 1;
      return 1 + 1 + 4 + n;
    }
    }
    return Q_SIZE_OVERFLOW;
  }

  /* Vectors / containers */
  if (t == RAY_LIST) {
    if (obj->len < 0 || obj->len > UINT32_MAX)
      return Q_SIZE_OVERFLOW;
    if (q_is_keyed_table(obj)) {
      ray_t **items = (ray_t **)ray_data(obj);
      int64_t keys = q_size_obj(items[0], depth + 1);
      int64_t vals = q_size_obj(items[1], depth + 1);
      if (keys < 0 || vals < 0 || keys > INT64_MAX - vals - 1)
        return Q_SIZE_OVERFLOW;
      return 1 + keys + vals;
    }
    int64_t size = 1 + 1 + 4;
    ray_t **elems = (ray_t **)ray_data(obj);
    for (int64_t i = 0; i < obj->len; i++) {
      if (q_add_size(&size, q_size_obj(elems[i], depth + 1)) < 0)
        return Q_SIZE_OVERFLOW;
    }
    return size;
  }
  if (t == RAY_SYM) {
    if (obj->len < 0 || obj->len > UINT32_MAX)
      return Q_SIZE_OVERFLOW;
    int64_t size = 1 + 1 + 4;
    for (int64_t i = 0; i < obj->len; i++) {
      ray_t *s = q_sym_vec_str(obj, i); /* borrowed */
      if (q_add_size(&size, s ? (int64_t)ray_str_len(s) + 1 : 1) < 0)
        return Q_SIZE_OVERFLOW;
    }
    return size;
  }
  if (t == RAY_TABLE) {
    /* Wire form: XT byte + attrs(0) + XD marker + KS-vec of names +
     * list-0 of column vectors. RAY_TABLE is opaque - extract via the
     * public accessors instead of indexing ray_data directly. */
    int64_t ncols = ray_table_ncols(obj);
    if (ncols < 0 || ncols > UINT32_MAX)
      return Q_SIZE_OVERFLOW;
    int64_t names = 1 + 1 + 4; /* KS type + attrs + count */
    for (int64_t i = 0; i < ncols; i++) {
      ray_t *s = ray_sym_str(ray_table_col_name(obj, i));
      if (q_add_size(&names, s ? (int64_t)ray_str_len(s) + 1 : 1) < 0) {
        if (s)
          ray_release(s);
        return Q_SIZE_OVERFLOW;
      }
      if (s)
        ray_release(s);
    }
    int64_t cols = 1 + 1 + 4; /* list type + attrs + count */
    for (int64_t i = 0; i < ncols; i++) {
      if (q_add_size(&cols,
                     q_size_obj(ray_table_get_col_idx(obj, i), depth + 1)) < 0)
        return Q_SIZE_OVERFLOW;
    }
    int64_t total = 3;
    if (q_add_size(&total, names) < 0 || q_add_size(&total, cols) < 0)
      return Q_SIZE_OVERFLOW;
    return total; /* XT + attrs + XD */
  }
  if (t == RAY_DICT) {
    int64_t keys = q_size_obj(ray_dict_keys(obj), depth + 1);
    int64_t vals = q_size_obj(ray_dict_vals(obj), depth + 1);
    if (keys < 0 || vals < 0 || keys > INT64_MAX - vals - 1)
      return Q_SIZE_OVERFLOW;
    return 1 + keys + vals;
  }
  if (t == RAY_ERROR) {
    char text[320];
    int64_t n = (int64_t)q_error_text(obj, text, sizeof text);
    return 1 + n + 1; /* type byte + msg + null */
  }
  if (t == RAY_NULL)
    return 1 + 1 + 4;

  if (t == RAY_STR) {
    if (obj->len < 0 || obj->len > UINT32_MAX)
      return Q_SIZE_OVERFLOW;
    int64_t size = 1 + 1 + 4; /* list type + attrs + count */
    for (int64_t i = 0; i < obj->len; i++) {
      size_t slen = 0;
      ray_str_vec_get(obj, i, &slen);
      if (q_add_size(&size, 1 + 1 + 4 + (int64_t)slen) < 0)
        return Q_SIZE_OVERFLOW;
    }
    return size;
  }

  int esz = (int)ray_scalar_elem_size(t);
  if (esz == 0 || obj->len < 0 || obj->len > UINT32_MAX ||
      obj->len > (INT64_MAX - 6) / esz)
    return Q_SIZE_OVERFLOW;
  return 1 + 1 + 4 + obj->len * esz;
}

static int64_t q_ser_obj(uint8_t *buf, ray_t *obj) {
  uint8_t *start = buf;

  if (obj == NULL || obj == RAY_NULL_OBJ) {
    *buf++ = Q_ID; /* identity / null */
    *buf++ = 0;
    return buf - start;
  }

  int wrap_mode;
  ray_t *wrap_spec;
  ray_t *wrap_value;
  if (q_unwrap_kind(obj, &wrap_mode, &wrap_spec, &wrap_value)) {
    if (wrap_mode == Q_WRAP_AS_KIND)
      return q_ser_kind_value(buf, wrap_value, q_kind_from_sym(wrap_spec));
    return q_ser_schema_value(buf, wrap_spec, wrap_value);
  }

  int8_t t = obj->type;
  if (t == RAY_LIST && q_is_keyed_table(obj)) {
    ray_t **items = (ray_t **)ray_data(obj);
    *buf++ = Q_XD;
    int64_t r = q_ser_obj(buf, items[0]);
    if (r < 0)
      return -1;
    buf += r;
    r = q_ser_obj(buf, items[1]);
    if (r < 0)
      return -1;
    return buf + r - start;
  }
  int8_t wire_type = q_type_of(t);
  if (wire_type == 0 && t != RAY_LIST)
    return -1;
  *buf++ = (uint8_t)wire_type;

  if (t < 0) {
    int abs_t = -t;
    switch (abs_t) {
    case RAY_BOOL:
    case RAY_U8:
      *buf++ = obj->u8;
      return buf - start;
    case RAY_I16:
      memcpy(buf, &obj->i16, 2);
      return buf + 2 - start;
    case RAY_I32:
    case RAY_DATE:
    case RAY_TIME:
      memcpy(buf, &obj->i32, 4);
      return buf + 4 - start;
    case RAY_F32: {
      float f = (float)obj->f64;
      memcpy(buf, &f, 4);
      return buf + 4 - start;
    }
    case RAY_I64:
    case RAY_TIMESTAMP:
#if Q_HAVE_TIMESPAN
    case RAY_TIMESPAN:
#endif
      memcpy(buf, &obj->i64, 8);
      return buf + 8 - start;
    case RAY_F64:
      memcpy(buf, &obj->f64, 8);
      return buf + 8 - start;
    case RAY_GUID:
      /* GUID *vectors* store contiguous elements at ray_data and go through the
       * generic vector path below. */
      memcpy(buf, (const char *)obj->obj + sizeof(ray_t), 16);
      return buf + 16 - start;
    case RAY_SYM: {
      ray_t *s = ray_sym_str(obj->i64);
      size_t n = s ? ray_str_len(s) : 0;
      if (s) {
        memcpy(buf, ray_str_ptr(s), n);
        ray_release(s);
      }
      buf[n] = 0;
      return buf + n + 1 - start;
    }
    case RAY_STR: {
      size_t n = ray_str_len(obj);
      if (n == 1) {
        *buf++ = (uint8_t)ray_str_ptr(obj)[0];
        return buf - start;
      }
      /* RAY_STR atom (n>1) -> KC vector */
      start[0] = (uint8_t)Q_KC;
      *buf++ = 0; /* attrs */
      uint32_t len32 = (uint32_t)n;
      memcpy(buf, &len32, 4);
      buf += 4;
      memcpy(buf, ray_str_ptr(obj), n);
      return buf + n - start;
    }
    }
    return -1;
  }

  /* Containers/vectors */
  if (t == RAY_LIST) {
    *buf++ = 0;
    uint32_t len32 = (uint32_t)obj->len;
    memcpy(buf, &len32, 4);
    buf += 4;
    ray_t **elems = (ray_t **)ray_data(obj);
    for (int64_t i = 0; i < obj->len; i++) {
      int64_t r = q_ser_obj(buf, elems[i]);
      if (r < 0)
        return -1;
      buf += r;
    }
    return buf - start;
  }
  if (t == RAY_SYM) {
    *buf++ = 0;
    uint32_t len32 = (uint32_t)obj->len;
    memcpy(buf, &len32, 4);
    buf += 4;
    for (int64_t i = 0; i < obj->len; i++) {
      ray_t *s = q_sym_vec_str(obj, i); /* borrowed */
      size_t n = s ? ray_str_len(s) : 0;
      if (s)
        memcpy(buf, ray_str_ptr(s), n);
      buf[n] = 0;
      buf += n + 1;
    }
    return buf - start;
  }
  if (t == RAY_TABLE) {
    int64_t ncols = ray_table_ncols(obj);
    *buf++ = 0;             /* attrs */
    *buf++ = (uint8_t)Q_XD; /* table is dict-of-cols on the wire */

    /* keys: KS vector of column names */
    *buf++ = (uint8_t)Q_KS;
    *buf++ = 0; /* attrs */
    uint32_t kn = (uint32_t)ncols;
    memcpy(buf, &kn, 4);
    buf += 4;
    for (int64_t i = 0; i < ncols; i++) {
      ray_t *s = ray_sym_str(ray_table_col_name(obj, i));
      size_t n = s ? ray_str_len(s) : 0;
      if (s) {
        memcpy(buf, ray_str_ptr(s), n);
        ray_release(s);
      }
      buf[n] = 0;
      buf += n + 1;
    }

    /* values: general list of column vectors */
    *buf++ = 0; /* list type */
    *buf++ = 0; /* attrs */
    memcpy(buf, &kn, 4);
    buf += 4;
    for (int64_t i = 0; i < ncols; i++) {
      int64_t r = q_ser_obj(buf, ray_table_get_col_idx(obj, i));
      if (r < 0)
        return -1;
      buf += r;
    }
    return buf - start;
  }
  if (t == RAY_DICT) {
    int64_t r = q_ser_obj(buf, ray_dict_keys(obj));
    if (r < 0)
      return -1;
    buf += r;
    r = q_ser_obj(buf, ray_dict_vals(obj));
    if (r < 0)
      return -1;
    buf += r;
    return buf - start;
  }
  if (t == RAY_ERROR) {
    char text[320];
    size_t n = q_error_text(obj, text, sizeof text);
    if (n)
      memcpy(buf, text, n);
    buf[n] = 0;
    return buf + n + 1 - start;
  }
  if (t == RAY_NULL) {
    *buf++ = 0;
    memset(buf, 0, 4);
    return buf + 4 - start;
  }

  if (t == RAY_STR) {
    start[0] = 0;
    *buf++ = 0; /* attrs */
    uint32_t len32 = (uint32_t)obj->len;
    memcpy(buf, &len32, 4);
    buf += 4;
    for (int64_t i = 0; i < obj->len; i++) {
      size_t slen = 0;
      const char *s = ray_str_vec_get(obj, i, &slen);
      *buf++ = (uint8_t)Q_KC; /* each element is a char vector */
      *buf++ = 0;             /* attrs */
      uint32_t l = (uint32_t)slen;
      memcpy(buf, &l, 4);
      buf += 4;
      if (slen)
        memcpy(buf, s, slen);
      buf += (int64_t)slen;
    }
    return buf - start;
  }

  int esz = (int)ray_scalar_elem_size(t);
  if (esz == 0)
    return -1;
  *buf++ = 0;
  uint32_t len32 = (uint32_t)obj->len;
  memcpy(buf, &len32, 4);
  buf += 4;
  size_t n = (size_t)obj->len * esz;
  memcpy(buf, ray_data(obj), n);
  return buf + n - start;
}

#define Q_NEED(n)                                                              \
  do {                                                                         \
    if (*len < (int64_t)(n))                                                   \
      return q_des_err("q: buffer underflow");                                 \
  } while (0)

/* Decode a width-byte atom and re-tag as the requested ray_type */
static ray_t *q_des_atom_i(uint8_t **buf, int64_t *len, int8_t ray_type,
                           int width) {
  Q_NEED(width);
  ray_t *o = NULL;
  switch (width) {
  case 1:
    o = ray_u8(**buf);
    break;
  case 2: {
    int16_t v;
    memcpy(&v, *buf, 2);
    o = ray_i16(v);
    break;
  }
  case 4: {
    int32_t v;
    memcpy(&v, *buf, 4);
    o = ray_i32(v);
    break;
  }
  case 8: {
    int64_t v;
    memcpy(&v, *buf, 8);
    o = ray_i64(v);
    break;
  }
  }
  if (o)
    o->type = -ray_type; /* tag with the requested ray atom type */
  *buf += width;
  *len -= width;
  return o;
}

/* Read a q vector header: 1 byte attrs + 4 bytes int32 length.
 * Advances *buf by 5 and decrements *len. Returns -1 on buffer underflow. */
static int q_read_vec_header(uint8_t **buf, int64_t *len, int32_t *out_n) {
  if (*len < 5)
    return -1;
  (*buf)++;
  *len -= 1; /* attrs */
  memcpy(out_n, *buf, 4);
  *buf += 4;
  *len -= 4;
  return 0;
}

/* Q null sentinels are byte-identical to rayforce's (NaN, INT_MIN family,
 * 16 zero bytes for GUID), so decoded payloads already carry correct null
 * values — but null-aware consumers (aggregation kernels, ray_vec_is_null)
 * are gated on the vec-level RAY_ATTR_HAS_NULLS flag, which a raw payload
 * copy never sets.  Scan for the type's sentinel and flip the gate via one
 * idempotent set_null on the first hit (it rewrites the same sentinel). */
static void q_flag_nulls(ray_t *vec) {
  if (vec == NULL || RAY_IS_ERR(vec))
    return;
  const void *p = ray_data(vec);
  int64_t null_at = -1;
  switch (vec->type) {
  case RAY_I16: {
    const int16_t *v = (const int16_t *)p;
    for (int64_t i = 0; i < vec->len; i++)
      if (v[i] == NULL_I16) {
        null_at = i;
        break;
      }
    break;
  }
  case RAY_I32:
  case RAY_DATE:
  case RAY_TIME: {
    const int32_t *v = (const int32_t *)p;
    for (int64_t i = 0; i < vec->len; i++)
      if (v[i] == NULL_I32) {
        null_at = i;
        break;
      }
    break;
  }
  case RAY_I64:
  case RAY_TIMESTAMP:
#if Q_HAVE_TIMESPAN
  case RAY_TIMESPAN:
#endif
  {
    const int64_t *v = (const int64_t *)p;
    for (int64_t i = 0; i < vec->len; i++)
      if (v[i] == NULL_I64) {
        null_at = i;
        break;
      }
    break;
  }
  case RAY_F64: {
    const double *v = (const double *)p;
    for (int64_t i = 0; i < vec->len; i++)
      if (isnan(v[i])) {
        null_at = i;
        break;
      }
    break;
  }
  case RAY_GUID: {
    static const uint8_t zero[16] = {0};
    const uint8_t *v = (const uint8_t *)p;
    for (int64_t i = 0; i < vec->len; i++)
      if (memcmp(v + i * 16, zero, 16) == 0) {
        null_at = i;
        break;
      }
    break;
  }
  default: /* BOOL/U8/SYM/STR: non-nullable in rayforce */
    return;
  }
  if (null_at >= 0)
    ray_vec_set_null(vec, null_at, true);
}

static ray_t *q_des_vec_i(uint8_t **buf, int64_t *len, int8_t ray_type,
                          int width) {
  int32_t n;
  if (q_read_vec_header(buf, len, &n) < 0)
    return q_des_err("q: buffer underflow");
  if (n < 0)
    return q_des_err("q: negative vector length");
  int64_t bytes = (int64_t)n * width;
  if (*len < bytes)
    return q_des_err("q: buffer underflow (vec body)");

  ray_t *vec = ray_vec_new(ray_type, n);
  if (vec == NULL || RAY_IS_ERR(vec)) {
    if (vec)
      ray_release(vec);
    return q_des_err("q: vector alloc failed");
  }
  memcpy(ray_data(vec), *buf, bytes);
  vec->len = n;
  *buf += bytes;
  *len -= bytes;
  q_flag_nulls(vec);
  return vec;
}

/* q temporal payloads that are NOT byte-compatible with a rayforce type and
 * need a unit conversion instead of a raw copy + re-tag:
 *
 *   KZ datetime  double days since 2000.01.01  -> TIMESTAMP (i64 ns)
 *   KU minute    i32 minutes since midnight    -> TIME (i32 ms)
 *   KV second    i32 seconds since midnight    -> TIME (i32 ms)
 *   KM month     i32 months since 2000.01      -> DATE (i32 days, 1st of month)
 *
 * A value the target cannot represent (q infinities 0W/-0W, a datetime past
 * the i64 nanosecond range, a minute/second count that overflows i32 ms)
 * decodes to the typed null rather than wrapping into a plausible-looking
 * wrong value; the null sentinel itself (0Nz/0Nu/0Nv/0Nm) maps to the null. */

/* |ms| must stay below INT64_MAX / 1e6 for the ns product to fit. */
#define Q_KZ_MAX_MS 9223372036854.0

static inline int64_t q_kz_days_to_nanos(double days) {
  if (isnan(days))
    return NULL_I64;
  double ms = days * 86400000.0;
  if (!(ms > -Q_KZ_MAX_MS && ms < Q_KZ_MAX_MS))
    return NULL_I64; /* +-0Wz, or out of TIMESTAMP range */
  return (int64_t)llround(ms) * 1000000LL;
}

/* minute/second -> ms.  `scale` is 60000 (KU) or 1000 (KV). */
static int32_t q_i32_scaled_to_ms(int32_t v, int32_t scale) {
  if (v == NULL_I32)
    return NULL_I32;
  if (v > INT32_MAX / scale || v < -(INT32_MAX / scale))
    return NULL_I32; /* +-0Wu/0Wv, or past the i32 ms range */
  return v * scale;
}

/* Days since 1970-01-01 for the first day of (y, m), m in 1..12.
 * Howard Hinnant's days_from_civil, integral in the proleptic Gregorian
 * calendar for any year. */
static inline int64_t q_days_from_civil(int64_t y, int m) {
  y -= m <= 2;
  int64_t era = (y >= 0 ? y : y - 399) / 400;
  int64_t yoe = y - era * 400;                          /* [0, 399] */
  int64_t doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5; /* day 1 of month */
  int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;  /* [0, 146096] */
  return era * 146097 + doe - 719468;
}

/* months since 2000.01 -> days since 2000.01.01 of that month's first day,
 * i.e. what q's `date$ does with a month (2024.02m -> 2024.02.01).  The
 * second argument only exists to share q_des_vec_i32_conv's callback shape. */
static int32_t q_km_months_to_days(int32_t months, int32_t unused) {
  (void)unused;
  if (months == NULL_I32)
    return NULL_I32;
  if (months == INT32_MAX || months == -INT32_MAX)
    return NULL_I32; /* +-0Wm */
  int64_t m0 = months;
  int64_t y = 2000 + (m0 >= 0 ? m0 / 12 : -((-m0 + 11) / 12));
  int mon = (int)(m0 - (y - 2000) * 12) + 1; /* 1..12 */
  int64_t days = q_days_from_civil(y, mon) - q_days_from_civil(2000, 1);
  if (days < INT32_MIN + 1 || days > INT32_MAX)
    return NULL_I32;
  return (int32_t)days;
}

/* Decode an i32 vector through a per-element conversion (KU/KV/KM). */
static ray_t *q_des_vec_i32_conv(uint8_t **buf, int64_t *len, int8_t ray_type,
                                 int32_t (*conv)(int32_t, int32_t),
                                 int32_t arg) {
  int32_t n;
  if (q_read_vec_header(buf, len, &n) < 0)
    return q_des_err("q: buffer underflow");
  if (n < 0)
    return q_des_err("q: negative vector length");
  int64_t bytes = (int64_t)n * 4;
  if (*len < bytes)
    return q_des_err("q: buffer underflow (vec body)");
  ray_t *vec = ray_vec_new(ray_type, n);
  if (vec == NULL || RAY_IS_ERR(vec)) {
    if (vec)
      ray_release(vec);
    return q_des_err("q: vector alloc failed");
  }
  int32_t *out = (int32_t *)ray_data(vec);
  for (int32_t i = 0; i < n; i++) {
    int32_t v;
    memcpy(&v, *buf + (int64_t)i * 4, 4);
    out[i] = conv(v, arg);
  }
  vec->len = n;
  *buf += bytes;
  *len -= bytes;
  q_flag_nulls(vec);
  return vec;
}

static ray_t *q_des_obj(uint8_t **buf, int64_t *len, int depth) {
  if (depth > Q_MAX_NESTING)
    return q_des_err("q: maximum nesting exceeded");
  if (*len < 1)
    return q_des_err("q: buffer underflow (type)");

  int8_t type = (int8_t)**buf;
  (*buf)++;
  (*len)--;

  switch (type) {
  /* Atoms (negative type). The deserializer reads raw bytes then re-tags. */
  case -Q_KB:
    return q_des_atom_i(buf, len, RAY_BOOL, 1);
  case -Q_KG:
    return q_des_atom_i(buf, len, RAY_U8, 1);
  case -Q_KH:
    return q_des_atom_i(buf, len, RAY_I16, 2);
  case -Q_KI:
    return q_des_atom_i(buf, len, RAY_I32, 4);
  case -Q_KJ:
    return q_des_atom_i(buf, len, RAY_I64, 8);
  case -Q_KP:
    return q_des_atom_i(buf, len, RAY_TIMESTAMP, 8);
#if Q_HAVE_TIMESPAN
  case -Q_KN:
    return q_des_atom_i(buf, len, RAY_TIMESPAN, 8);
#endif
  case -Q_KD:
    return q_des_atom_i(buf, len, RAY_DATE, 4);
  case -Q_KT:
    return q_des_atom_i(buf, len, RAY_TIME, 4);
  case -Q_KU:
  case -Q_KV:
  case -Q_KM: {
    /* Same width as the target, different unit — convert, don't re-tag. */
    Q_NEED(4);
    int32_t v;
    memcpy(&v, *buf, 4);
    *buf += 4;
    *len -= 4;
    if (type == -Q_KM)
      return ray_date(q_km_months_to_days(v, 0));
    return ray_time(q_i32_scaled_to_ms(v, type == -Q_KU ? 60000 : 1000));
  }
  case -Q_KZ: {
    Q_NEED(8);
    double d;
    memcpy(&d, *buf, 8);
    *buf += 8;
    *len -= 8;
    return ray_timestamp(q_kz_days_to_nanos(d));
  }
  case -Q_KE: {
    Q_NEED(4);
    float f;
    memcpy(&f, *buf, 4);
    *buf += 4;
    *len -= 4;
    return ray_f64((double)f);
  }
  case -Q_KF: {
    Q_NEED(8);
    double f;
    memcpy(&f, *buf, 8);
    *buf += 8;
    *len -= 8;
    return ray_f64(f);
  }
  case -Q_KC: {
    Q_NEED(1);
    char c = (char)**buf;
    *buf += 1;
    *len -= 1;
    return ray_str(&c, 1);
  }
  case -Q_KS: {
    int64_t n = 0;
    while (n < *len && (*buf)[n] != '\0')
      n++;
    if (n >= *len)
      return q_des_err("q: symbol not null-terminated");
    int64_t id = ray_sym_intern((const char *)*buf, (size_t)n);
    *buf += n + 1;
    *len -= n + 1;
    return (id < 0) ? q_des_err("q: symbol intern failed") : ray_sym(id);
  }
  case -Q_UU: {
    Q_NEED(16);
    ray_t *g = ray_guid(*buf);
    *buf += 16;
    *len -= 16;
    return g;
  }

  /* Vectors */
  case Q_KB:
    return q_des_vec_i(buf, len, RAY_BOOL, 1);
  case Q_KG:
    return q_des_vec_i(buf, len, RAY_U8, 1);
  case Q_KH:
    return q_des_vec_i(buf, len, RAY_I16, 2);
  case Q_KI:
    return q_des_vec_i(buf, len, RAY_I32, 4);
  case Q_KJ:
    return q_des_vec_i(buf, len, RAY_I64, 8);
  case Q_KP:
    return q_des_vec_i(buf, len, RAY_TIMESTAMP, 8);
#if Q_HAVE_TIMESPAN
  case Q_KN:
    return q_des_vec_i(buf, len, RAY_TIMESPAN, 8);
#endif
  case Q_KD:
    return q_des_vec_i(buf, len, RAY_DATE, 4);
  case Q_KT:
    return q_des_vec_i(buf, len, RAY_TIME, 4);
  case Q_KU:
    return q_des_vec_i32_conv(buf, len, RAY_TIME, q_i32_scaled_to_ms, 60000);
  case Q_KV:
    return q_des_vec_i32_conv(buf, len, RAY_TIME, q_i32_scaled_to_ms, 1000);
  case Q_KM:
    return q_des_vec_i32_conv(buf, len, RAY_DATE, q_km_months_to_days, 0);
  case Q_KZ: {
    int32_t n;
    if (q_read_vec_header(buf, len, &n) < 0)
      return q_des_err("q: buffer underflow");
    if (n < 0)
      return q_des_err("q: negative datetime-vec length");
    int64_t bytes = (int64_t)n * 8;
    if (*len < bytes)
      return q_des_err("q: buffer underflow (datetime-vec)");
    ray_t *vec = ray_vec_new(RAY_TIMESTAMP, n);
    if (vec == NULL || RAY_IS_ERR(vec)) {
      if (vec)
        ray_release(vec);
      return q_des_err("q: vector alloc failed");
    }
    int64_t *out = (int64_t *)ray_data(vec);
    for (int32_t i = 0; i < n; i++) {
      double d;
      memcpy(&d, *buf + i * 8, 8);
      out[i] = q_kz_days_to_nanos(d);
    }
    vec->len = n;
    *buf += bytes;
    *len -= bytes;
    q_flag_nulls(vec);
    return vec;
  }
  case Q_KE: {
    /* Real (4-byte float) vector — convert to F64 vec for v2. */
    int32_t n;
    if (q_read_vec_header(buf, len, &n) < 0)
      return q_des_err("q: buffer underflow");
    if (n < 0)
      return q_des_err("q: negative real-vec length");
    int64_t bytes = (int64_t)n * 4;
    if (*len < bytes)
      return q_des_err("q: buffer underflow (real-vec)");
    ray_t *vec = ray_vec_new(RAY_F64, n);
    if (vec == NULL || RAY_IS_ERR(vec)) {
      if (vec)
        ray_release(vec);
      return q_des_err("q: vector alloc failed");
    }
    double *out = (double *)ray_data(vec);
    for (int32_t i = 0; i < n; i++) {
      float f;
      memcpy(&f, *buf + i * 4, 4);
      out[i] = (double)f;
    }
    vec->len = n;
    *buf += bytes;
    *len -= bytes;
    q_flag_nulls(vec);
    return vec;
  }
  case Q_KF:
    return q_des_vec_i(buf, len, RAY_F64, 8);
  case Q_UU:
    return q_des_vec_i(buf, len, RAY_GUID, 16);
  case Q_KC: {
    /* KC vector → RAY_STR atom of length n */
    int32_t n;
    if (q_read_vec_header(buf, len, &n) < 0)
      return q_des_err("q: buffer underflow");
    if (n < 0)
      return q_des_err("q: negative char-vec length");
    if (*len < n)
      return q_des_err("q: buffer underflow (char-vec)");
    ray_t *s = ray_str((const char *)*buf, (size_t)n);
    *buf += n;
    *len -= n;
    return s;
  }
  case Q_KS: {
    int32_t n;
    if (q_read_vec_header(buf, len, &n) < 0)
      return q_des_err("q: buffer underflow");
    if (n < 0)
      return q_des_err("q: negative symbol-vec length");
    if ((int64_t)n > *len)
      return q_des_err("q: symbol vector exceeds remaining frame");
    ray_t *vec = ray_sym_vec_new(RAY_SYM_W64, n);
    if (vec == NULL || RAY_IS_ERR(vec)) {
      if (vec)
        ray_release(vec);
      return q_des_err("q: symbol vector alloc failed");
    }
    int64_t *ids = (int64_t *)ray_data(vec);
    for (int32_t i = 0; i < n; i++) {
      int64_t k = 0;
      while (k < *len && (*buf)[k] != '\0')
        k++;
      if (k >= *len) {
        ray_release(vec);
        return q_des_err("q: symbol not null-terminated in vec");
      }
      int64_t id = ray_sym_intern((const char *)*buf, (size_t)k);
      if (id < 0) {
        ray_release(vec);
        return q_des_err("q: symbol intern failed");
      }
      ids[i] = id;
      *buf += k + 1;
      *len -= k + 1;
    }
    vec->len = n;
    return vec;
  }

  case 0: { /* general list */
    int32_t n;
    if (q_read_vec_header(buf, len, &n) < 0)
      return q_des_err("q: buffer underflow");
    if (n < 0)
      return q_des_err("q: negative list length");
    ray_t *list = ray_list_new(0);
    for (int32_t i = 0; i < n; i++) {
      ray_t *elem = q_des_obj(buf, len, depth + 1);
      if (elem == NULL || RAY_IS_ERR(elem)) {
        ray_release(list);
        return elem ? elem : q_des_err("q: list element decode failed");
      }
      list = ray_list_append(list, elem);
      ray_release(elem); /* append retains its own ref; drop ours */
      if (list == NULL || RAY_IS_ERR(list))
        return list ? list : q_des_err("q: list append failed");
    }
    return list;
  }

  case Q_XT: { /* table = attrs(0) + dict_marker(99) + keys + values */
    Q_NEED(2);
    if ((*buf)[0] != 0 || (*buf)[1] != Q_XD)
      return q_des_err("q: malformed table marker");
    (*buf) += 2;
    *len -= 2;
    ray_t *keys = q_des_obj(buf, len, depth + 1);
    if (keys == NULL || RAY_IS_ERR(keys))
      return keys;
    ray_t *vals = q_des_obj(buf, len, depth + 1);
    if (vals == NULL || RAY_IS_ERR(vals)) {
      ray_release(keys);
      return vals;
    }
    return q_make_table(keys, vals);
  }

  case Q_XD: { /* dict = keys + values; could be a keyed table */
    ray_t *keys = q_des_obj(buf, len, depth + 1);
    if (keys == NULL || RAY_IS_ERR(keys))
      return keys;
    ray_t *vals = q_des_obj(buf, len, depth + 1);
    if (vals == NULL || RAY_IS_ERR(vals)) {
      ray_release(keys);
      return vals;
    }
    return q_make_dict(keys, vals);
  }

  case Q_ERR: {
    /* The error string is NUL-terminated on the wire. Ensure the terminator is
     * within the remaining buffer before handing it to ray_error. */
    const char *s = (const char *)*buf;
    int64_t i = 0;
    while (i < *len && s[i] != '\0')
      i++;
    if (i == *len)
      return q_des_err("q: malformed error frame");
    *buf += i + 1;
    *len -= i + 1;
    /* Put the q error text in both the code (short, shown by ray_fmt) and the
     * message (full), so bindings reading the message field get the whole
     * string even though the displayed code is length-capped. */
    return ray_error(s, "%s", s);
  }

  case Q_ID: {
    Q_NEED(1);
    uint8_t primitive = **buf;
    *buf += 1;
    *len -= 1;
    if (primitive == 0)
      return RAY_NULL_OBJ;
    return q_des_err("q: unsupported q primitive");
  }

  default:
    return q_des_err("q: unsupported wire type");
  }
}

/* Projected decode (q_decode_cols): a table's unwanted columns are walked by
 * their serialized length only; nothing is allocated or interned for them. */

/* The column names a projected decode keeps, in the caller's order. */
typedef struct {
  const char *const *names;
  int n;
} q_proj_t;

/* Byte width of one element of a fixed-width q type (atom or vector code), or
 * 0 for the rest. Timespan is here although q_des_obj rejects it: a skipped
 * column needs only its length, never its meaning. */
static int64_t q_wire_width(int8_t type) {
  switch (type < 0 ? -type : type) {
  case Q_KB:
  case Q_KG:
  case Q_KC:
    return 1;
  case Q_KH:
    return 2;
  case Q_KI:
  case Q_KE:
  case Q_KM:
  case Q_KD:
  case Q_KU:
  case Q_KV:
  case Q_KT:
    return 4;
  case Q_KJ:
  case Q_KF:
  case Q_KP:
  case Q_KZ:
  case Q_KN:
    return 8;
  case Q_UU:
    return 16;
  default:
    return 0;
  }
}

/* Advance past n NUL-terminated strings (symbols, or an error text). Symbols
 * are short, so instead of a memchr per symbol this counts the NULs of eight
 * bytes at a time: z has the top bit of each zero byte set, and the multiply
 * sums those bits into the top byte. */
static const char *q_skip_cstrs(uint8_t **buf, int64_t *len, int64_t n) {
  const uint64_t low7 = 0x7F7F7F7F7F7F7F7FULL;
  const uint8_t *p = *buf, *end = *buf + *len;
  while (n > 0 && end - p >= 8) {
    uint64_t v;
    memcpy(&v, p, 8);
    uint64_t z = ~(((v & low7) + low7) | v | low7);
    int64_t zeros = (int64_t)(((z >> 7) * 0x0101010101010101ULL) >> 56);
    if (zeros >= n)
      break; /* the last terminator is in this word */
    n -= zeros;
    p += 8;
  }
  while (n > 0 && p < end)
    if (*p++ == 0)
      n--;
  if (n > 0)
    return "q: symbol not null-terminated";
  *len -= p - *buf;
  *buf = (uint8_t *)p;
  return NULL;
}

/* Advance past one serialized object without building it. Returns NULL, or
 * the ray_error code saying why the object is malformed. Bounds are checked
 * as q_des_obj checks them; a type with no wire length is unsupported. */
static const char *q_skip_obj(uint8_t **buf, int64_t *len, int depth) {
  if (depth > Q_MAX_NESTING)
    return "q: maximum nesting exceeded";
  if (*len < 1)
    return "q: buffer underflow (type)";

  int8_t type = (int8_t)(*buf)[0];
  (*buf)++;
  (*len)--;

  int32_t n;
  switch (type) {
  case -Q_KS:
  case Q_ERR:
    return q_skip_cstrs(buf, len, 1);

  case Q_KS:
    if (q_read_vec_header(buf, len, &n) < 0)
      return "q: buffer underflow";
    if (n < 0)
      return "q: negative symbol-vec length";
    if ((int64_t)n > *len)
      return "q: symbol vector exceeds remaining frame";
    return q_skip_cstrs(buf, len, n);

  case 0: /* general list */
    if (q_read_vec_header(buf, len, &n) < 0)
      return "q: buffer underflow";
    if (n < 0)
      return "q: negative list length";
    for (int32_t i = 0; i < n; i++) {
      /* A string column is a list of char vectors: step over those here. */
      int32_t chars;
      if (*len >= 6 && (*buf)[0] == Q_KC) {
        memcpy(&chars, *buf + 2, 4);
        if (chars >= 0 && *len - 6 >= chars) {
          *buf += 6 + (int64_t)chars;
          *len -= 6 + (int64_t)chars;
          continue;
        }
      }
      const char *e = q_skip_obj(buf, len, depth + 1);
      if (e != NULL)
        return e;
    }
    return NULL;

  case Q_XT: { /* attrs(0) + dict_marker(99) + keys + values */
    if (*len < 2)
      return "q: buffer underflow";
    if ((*buf)[0] != 0 || (*buf)[1] != Q_XD)
      return "q: malformed table marker";
    *buf += 2;
    *len -= 2;
    const char *e = q_skip_obj(buf, len, depth + 1);
    return e != NULL ? e : q_skip_obj(buf, len, depth + 1);
  }

  case Q_XD: {
    const char *e = q_skip_obj(buf, len, depth + 1);
    return e != NULL ? e : q_skip_obj(buf, len, depth + 1);
  }

  case Q_ID:
    if (*len < 1)
      return "q: buffer underflow";
    *buf += 1;
    *len -= 1;
    return NULL;

  default: {
    int64_t width = q_wire_width(type);
    if (width == 0)
      return "q: unsupported wire type";
    int64_t bytes = width;
    if (type > 0) {
      if (q_read_vec_header(buf, len, &n) < 0)
        return "q: buffer underflow";
      if (n < 0)
        return "q: negative vector length";
      bytes = (int64_t)n * width;
    }
    if (*len < bytes)
      return "q: buffer underflow (vec body)";
    *buf += bytes;
    *len -= bytes;
    return NULL;
  }
  }
}

/* Whether `want` is the n-byte column name at p (which holds no NUL). */
static int q_name_is(const char *want, const uint8_t *p, size_t n) {
  return strncmp(want, (const char *)p, n) == 0 && want[n] == '\0';
}

static int q_table_has_col(ray_t *tbl, const char *name) {
  int64_t id = ray_sym_find(name, strlen(name));
  if (id < 0)
    return 0;
  for (int64_t i = 0; i < ray_table_ncols(tbl); i++)
    if (ray_table_col_name(tbl, i) == id)
      return 1;
  return 0;
}

/* Decode the table at the cursor (its 98 type byte) keeping only the columns
 * proj names, in proj's order. key_tbl is a keyed table's decoded key side: a
 * name that is one of its columns needs no value column. */
static ray_t *q_des_table_cols(uint8_t **buf, int64_t *len, int depth,
                               const q_proj_t *proj, ray_t *key_tbl) {
  Q_NEED(4);
  if ((*buf)[1] != 0 || (*buf)[2] != Q_XD)
    return q_des_err("q: malformed table marker");
  if ((*buf)[3] != Q_KS)
    return q_des_err("q: malformed table — expected (sym-vec, list)");
  *buf += 4;
  *len -= 4;
  int32_t n;
  if (q_read_vec_header(buf, len, &n) < 0)
    return q_des_err("q: buffer underflow");
  if (n < 0)
    return q_des_err("q: negative symbol-vec length");
  if ((int64_t)n > *len)
    return q_des_err("q: symbol vector exceeds remaining frame");

  /* slot[i]: the proj index table column i fills, or -1 to skip it.
   * ids[j] / cols[j]: proj name j's interned id and decoded column. */
  int *slot = (int *)malloc(sizeof(int) * (size_t)(n > 0 ? n : 1));
  int64_t *ids = (int64_t *)malloc(sizeof(int64_t) * (size_t)proj->n);
  ray_t **cols = (ray_t **)calloc((size_t)proj->n, sizeof(ray_t *));
  ray_t *res = NULL;
  int32_t nvals;
  int kept = 0;
  if (slot == NULL || ids == NULL || cols == NULL) {
    res = q_des_err("q: out of memory");
    goto done;
  }
  for (int j = 0; j < proj->n; j++)
    ids[j] = -1;

  /* Names are matched by their bytes; only the kept ones are interned. */
  for (int32_t i = 0; i < n; i++) {
    const uint8_t *name = *buf;
    const uint8_t *end = memchr(name, 0, (size_t)*len);
    if (end == NULL) {
      res = q_des_err("q: symbol not null-terminated in vec");
      goto done;
    }
    size_t k = (size_t)(end - name);
    slot[i] = -1;
    for (int j = 0; j < proj->n; j++) {
      if (ids[j] >= 0 || !q_name_is(proj->names[j], name, k))
        continue;
      ids[j] = ray_sym_intern((const char *)name, k);
      if (ids[j] < 0) {
        res = q_des_err("q: symbol intern failed");
        goto done;
      }
      slot[i] = j;
      break;
    }
    *buf += k + 1;
    *len -= (int64_t)k + 1;
  }

  /* Every name must be found before any column is decoded. */
  for (int j = 0; j < proj->n; j++) {
    if (ids[j] >= 0 ||
        (key_tbl != NULL && q_table_has_col(key_tbl, proj->names[j])))
      continue;
    res = ray_error("q: column not in table", "q: column `%s` not in table",
                    proj->names[j]);
    goto done;
  }

  if (*len < 1 || (*buf)[0] != 0) {
    res = q_des_err("q: malformed table — expected (sym-vec, list)");
    goto done;
  }
  *buf += 1;
  *len -= 1;
  if (q_read_vec_header(buf, len, &nvals) < 0) {
    res = q_des_err("q: buffer underflow");
    goto done;
  }
  if (nvals != n) {
    res = q_des_err("q: malformed table — expected (sym-vec, list)");
    goto done;
  }
  for (int32_t i = 0; i < n; i++) {
    if (slot[i] < 0) {
      const char *e = q_skip_obj(buf, len, depth + 2);
      if (e != NULL) {
        res = q_des_err(e);
        goto done;
      }
      continue;
    }
    ray_t *col = q_des_obj(buf, len, depth + 2);
    if (col == NULL || RAY_IS_ERR(col)) {
      res = col ? col : q_des_err("q: list element decode failed");
      goto done;
    }
    cols[slot[i]] = col;
    ray_t *e = q_table_text_col(&cols[slot[i]]);
    if (e != NULL) {
      res = e;
      goto done;
    }
  }

  /* Close up the names the key side answered, keeping proj's order. */
  for (int j = 0; j < proj->n; j++) {
    if (cols[j] == NULL)
      continue;
    ids[kept] = ids[j];
    cols[kept] = cols[j];
    if (kept != j)
      cols[j] = NULL;
    kept++;
  }
  res = q_build_table(ids, cols, kept);

done:
  if (cols != NULL)
    for (int j = 0; j < proj->n; j++)
      if (cols[j] != NULL)
        ray_release(cols[j]);
  free(slot);
  free(ids);
  free(cols);
  return res;
}

/* q_des_obj for a whole message, but a table — or a keyed table's value side
 * — keeps only the columns proj names. */
static ray_t *q_des_cols(uint8_t **buf, int64_t *len, const q_proj_t *proj) {
  if (*len < 1)
    return q_des_err("q: buffer underflow (type)");
  if ((*buf)[0] == Q_XT)
    return q_des_table_cols(buf, len, 0, proj, NULL);
  if ((*buf)[0] != Q_XD)
    return q_des_obj(buf, len, 0);
  (*buf)++;
  (*len)--;
  ray_t *keys = q_des_obj(buf, len, 1);
  if (keys == NULL || RAY_IS_ERR(keys))
    return keys;
  ray_t *vals = (keys->type == RAY_TABLE && *len > 0 && (*buf)[0] == Q_XT)
                    ? q_des_table_cols(buf, len, 1, proj, keys)
                    : q_des_obj(buf, len, 1);
  if (vals == NULL || RAY_IS_ERR(vals)) {
    ray_release(keys);
    return vals;
  }
  return q_make_dict(keys, vals);
}

/* Decompression. The declared size is bounded by max_body, since it is
 * allocated before a byte of the stream is read. */
static int q_decompress(const uint8_t *src, int64_t src_len, int64_t max_body,
                        uint8_t **out_buf, int64_t *out_len) {
  if (src_len < 4)
    return -1;

  uint32_t header_size;
  memcpy(&header_size, src, 4);
  int64_t out_size = (int64_t)header_size - (int64_t)sizeof(q_header_t);
  if (out_size <= 0 || out_size > max_body)
    return -1;

  uint32_t buffer[256] = {0};
  uint8_t *result = (uint8_t *)malloc((size_t)out_size);
  if (result == NULL)
    return -1;

  int64_t i = 0, n = 0, f = 0, s = 0, p = 0, d = 4;
  while (s < out_size) {
    if (i == 0) {
      if (d >= src_len) {
        free(result);
        return -1;
      }
      f = src[d++];
      i = 1;
    }
    if (f & i) {
      if (d >= src_len) {
        free(result);
        return -1;
      }
      int64_t r = buffer[src[d++]];
      if (d >= src_len) {
        free(result);
        return -1;
      }
      n = src[d++];
      /* A back-reference expands to 2 literal + n copied bytes at result[s].
       * Reject frames that point before a complete prior byte-pair exists or
       * that would expand past the declared uncompressed size. */
      if (r + 1 >= s || s + 2 + n > out_size) {
        free(result);
        return -1;
      }
      result[s++] = result[r++];
      result[s++] = result[r++];
      for (int64_t m = 0; m < n; m++)
        result[s + m] = result[r + m];
    } else {
      if (d >= src_len) {
        free(result);
        return -1;
      }
      result[s++] = src[d++];
    }
    while (p < s - 1) {
      int64_t pp = p++;
      buffer[result[pp] ^ result[p]] = (uint32_t)pp;
    }
    if (f & i) {
      s += n;
      p = s;
    }
    i *= 2;
    if (i == 256)
      i = 0;
  }
  *out_buf = result;
  *out_len = out_size;
  return 0;
}

/* Public API */
int q_connect(const char *host, int port, const char *user,
              const char *password, int timeout_ms) {
  return q_connect_opts(host, port, user, password, timeout_ms,
                        Q_KEEPALIVE_AUTO);
}

int q_connect_opts(const char *host, int port, const char *user,
                   const char *password, int timeout_ms, int keepalive_ms) {
  q_gai_error = 0;
  if (host == NULL || host[0] == '\0' || port < 1 || port > 65535) {
    errno = EINVAL;
    return Q_ERR_SOCKET;
  }

  int timed_out = 0;
  int fd = q_open_socket(host, port, timeout_ms, &timed_out);
  if (fd < 0)
    return timed_out ? Q_ERR_TIMEOUT : Q_ERR_SOCKET;

  q_set_timeout(fd, timeout_ms);

  /* Q login: send "user:password" + capability byte (0x03) + 0x00, then
   * read one capability byte back. A server that rejects the credentials
   * closes the socket, so the read fails -> Q_ERR_HANDSHAKE. Empty
   * credentials degrade to the original no-auth handshake ({0x03, 0x00}). */
  size_t ulen = user ? strlen(user) : 0;
  size_t plen = password ? strlen(password) : 0;
  size_t creds = ulen + (plen ? 1 + plen : 0);
  uint8_t stackbuf[256];
  uint8_t *login = stackbuf;
  if (creds + 2 > sizeof stackbuf) {
    login = (uint8_t *)malloc(creds + 2);
    if (login == NULL) {
      close(fd);
      return Q_ERR_HANDSHAKE;
    }
  }
  size_t off = 0;
  if (ulen) {
    memcpy(login + off, user, ulen);
    off += ulen;
  }
  if (plen) {
    login[off++] = ':';
    memcpy(login + off, password, plen);
    off += plen;
  }
  login[off++] = 0x03; /* capability: compression + timestamp + GUID + ... */
  login[off++] = 0x00;

  int sent_ok = q_send_all(fd, login, off) >= 0;
  if (login != stackbuf)
    free(login);

  uint8_t cap;
  if (!sent_ok || q_recv_all(fd, &cap, 1) < 0) {
    close(fd);
    return Q_ERR_HANDSHAKE;
  }
  if (cap > Q_CAP_MAX) {
    close(fd);
    return Q_ERR_HANDSHAKE;
  }

  /* A peer that vanishes without closing while nothing is in flight (a
   * subscription waiting for pushes) is noticed only by keepalive. Armed on
   * the blocking socket; q_conn_attach keeps it. Best-effort, as in the
   * core's ray_ipc_connect_opts: failing to arm it leaves the link no worse
   * than before. */
  if (keepalive_ms == Q_KEEPALIVE_AUTO)
    ray_sock_set_keepalive(fd, RAY_IPC_KEEPALIVE_DEFAULT_MS, false);
  else if (keepalive_ms > 0)
    ray_sock_set_keepalive(fd, keepalive_ms, true);
  return fd;
}

int q_connect_gai_error(void) { return q_gai_error; }

int q_close(int fd) {
  if (fd < 0)
    return -1;
  return close(fd) == 0 ? 0 : -1;
}

int q_encode(ray_t *msg, uint8_t **req, int64_t *req_len, char *err,
             size_t errlen) {
  q_encode_detail[0] = '\0';
  int64_t body_size = q_size_obj(msg, 0);
  if (body_size <= 0) {
    q_set_err(err, errlen, q_encode_detail[0] ? q_encode_detail
                                              : "q: cannot serialize message");
    return -1;
  }
  int64_t total = (int64_t)sizeof(q_header_t) + body_size;
  if (total > (int64_t)UINT32_MAX) {
    q_set_err(err, errlen, "q: message too large for the wire (>4GiB)");
    return -1;
  }
  uint8_t *buf = (uint8_t *)malloc((size_t)total);
  if (buf == NULL) {
    q_set_err(err, errlen, "q: out of memory");
    return -1;
  }
  int64_t written = q_ser_obj(buf + sizeof(q_header_t), msg);
  if (written < 0 || written != body_size) {
    free(buf);
    q_set_err(err, errlen,
              q_encode_detail[0] ? q_encode_detail : "q: serialization failed");
    return -1;
  }
  q_header_t header = {
      .endianness = Q_LITTLE_ENDIAN,
      .msgtype = Q_MSG_SYNC,
      .compressed = 0,
      .reserved = 0,
      .size = (uint32_t)(written + (int64_t)sizeof(q_header_t)),
  };
  memcpy(buf, &header, sizeof header);
  *req = buf;
  *req_len = (int64_t)header.size;
  return 0;
}

int q_exchange(int fd, const uint8_t *req, int64_t req_len, uint8_t **resp,
               int64_t *resp_len, int *compressed, char *err, size_t errlen) {
  if (fd < 0) {
    q_set_err(err, errlen, "q: invalid handle");
    return -1;
  }
  if (req == NULL || req_len <= 0 || resp == NULL || resp_len == NULL ||
      compressed == NULL) {
    q_set_err(err, errlen, "q: invalid exchange arguments");
    return -1;
  }
  *resp = NULL;
  *resp_len = 0;
  *compressed = 0;
  if (q_send_all(fd, req, (size_t)req_len) < 0) {
    q_set_err(err, errlen,
              (errno == EAGAIN || errno == EWOULDBLOCK) ? "q: send timed out"
              : (errno == EBADF || errno == ENOTSOCK)   ? "q: invalid handle"
                                                        : "q: send failed");
    shutdown(fd, SHUT_RDWR);
    return -1;
  }

  q_header_t header;
  if (q_recv_all(fd, &header, sizeof header) < 0) {
    q_set_err(err, errlen,
              (errno == EAGAIN || errno == EWOULDBLOCK)
                  ? "q: recv timed out"
                  : "q: recv header failed");
    shutdown(fd, SHUT_RDWR);
    return -1;
  }
  if (header.endianness != Q_LITTLE_ENDIAN) {
    q_set_err(err, errlen, "q: big-endian peer not supported");
    shutdown(fd, SHUT_RDWR);
    return -1;
  }
  if (header.msgtype != Q_MSG_RESPONSE) {
    q_set_err(err, errlen, "q: expected response message type");
    shutdown(fd, SHUT_RDWR);
    return -1;
  }
  if (header.compressed > 1) {
    q_set_err(err, errlen, "q: invalid compressed flag");
    shutdown(fd, SHUT_RDWR);
    return -1;
  }
  int64_t body_len = (int64_t)header.size - (int64_t)sizeof header;
  if (body_len <= 0 || body_len > Q_MAX_CLIENT_BODY) {
    q_set_err(err, errlen,
              body_len <= 0 ? "q: empty response body"
                            : "q: response body too large");
    shutdown(fd, SHUT_RDWR);
    return -1;
  }
  uint8_t *body = (uint8_t *)malloc((size_t)body_len);
  if (body == NULL) {
    q_set_err(err, errlen, "q: out of memory");
    shutdown(fd, SHUT_RDWR);
    return -1;
  }
  if (q_recv_all(fd, body, (size_t)body_len) < 0) {
    free(body);
    q_set_err(err, errlen,
              (errno == EAGAIN || errno == EWOULDBLOCK)
                  ? "q: recv timed out"
                  : "q: recv body failed");
    shutdown(fd, SHUT_RDWR);
    return -1;
  }
  *resp = body;
  *resp_len = body_len;
  *compressed = header.compressed;
  return 0;
}

/* q_decode, or q_decode_cols when proj is non-NULL. */
static ray_t *q_decode_with(uint8_t *resp, int64_t resp_len, int compressed,
                            int64_t max_body, const q_proj_t *proj, char *err,
                            size_t errlen) {
  uint8_t *decoded = resp;
  int64_t decoded_len = resp_len;
  uint8_t *decompressed = NULL;
  if (compressed) {
    if (q_decompress(resp, resp_len, max_body, &decompressed, &decoded_len) <
        0) {
      q_set_err(err, errlen, "q: decompression failed");
      return NULL;
    }
    decoded = decompressed;
  }
  uint8_t *cursor = decoded;
  int64_t remaining = decoded_len;
  int q_error_frame = decoded_len > 0 && decoded[0] == 0x80;
  ray_t *result = proj ? q_des_cols(&cursor, &remaining, proj)
                       : q_des_obj(&cursor, &remaining, 0);
  if (decompressed)
    free(decompressed);
  if (result == NULL)
    q_set_err(err, errlen, "q: deserialization returned null");
  else if (remaining != 0 && (!RAY_IS_ERR(result) || q_error_frame)) {
    q_release_any(result);
    q_set_err(err, errlen, "q: trailing bytes after object");
    return NULL;
  }
  return result;
}

/* A caller outside a listener decodes what it asked for, so it gets the
 * client's limit. */
ray_t *q_decode(uint8_t *resp, int64_t resp_len, int compressed, char *err,
                size_t errlen) {
  return q_decode_with(resp, resp_len, compressed, Q_MAX_CLIENT_BODY, NULL, err,
                       errlen);
}

ray_t *q_decode_bounded(uint8_t *body, int64_t body_len, int compressed,
                        int64_t max_body, char *err, size_t errlen) {
  return q_decode_with(body, body_len, compressed, max_body, NULL, err, errlen);
}

ray_t *q_decode_cols(uint8_t *resp, int64_t resp_len, int compressed,
                     const char *const *cols, int ncols, char *err,
                     size_t errlen) {
  if (ncols < 0 || (ncols > 0 && cols == NULL)) {
    q_set_err(err, errlen, "q: invalid column list");
    return NULL;
  }
  for (int j = 0; j < ncols; j++) {
    if (cols[j] == NULL) {
      q_set_err(err, errlen, "q: null column name");
      return NULL;
    }
    for (int i = 0; i < j; i++) {
      if (strcmp(cols[i], cols[j]) != 0)
        continue;
      if (err != NULL && errlen > 0)
        snprintf(err, errlen, "q: column `%s` named twice", cols[j]);
      return NULL;
    }
  }
  q_proj_t proj = {cols, ncols};
  return q_decode_with(resp, resp_len, compressed, Q_MAX_CLIENT_BODY,
                       ncols > 0 ? &proj : NULL, err, errlen);
}

ray_t *q_send(int fd, ray_t *msg, char *err, size_t errlen) {
  uint8_t *req = NULL;
  int64_t req_len = 0;
  if (q_encode(msg, &req, &req_len, err, errlen) < 0)
    return NULL;

  uint8_t *resp = NULL;
  int64_t resp_len = 0;
  int compressed = 0;
  int rc =
      q_exchange(fd, req, req_len, &resp, &resp_len, &compressed, err, errlen);
  free(req);
  if (rc < 0)
    return NULL;

  ray_t *result = q_decode(resp, resp_len, compressed, err, errlen);
  free(resp);
  if (result == NULL)
    shutdown(fd, SHUT_RDWR);
  return result;
}
