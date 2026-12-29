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

#define _DEFAULT_SOURCE /* usleep, kill */
#include <rayforce.h>

#include "core/poll.h"    /* ray_poll_create / run / destroy        */
#include "core/qlog.h"    /* ray_qlog_set_enabled                   */
#include "core/runtime.h" /* ray_runtime_set_poll                   */
#include "lang/env.h"     /* ray_env_bind, ray_env_bind_flat, ray_fn_unary */
#include "lang/eval.h"    /* ray_eval_set_restricted                */
#include "q.h"            /* q_decode / q_connect / q_exchange      */
#include "q_server.h"     /* q_serve                                */

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <sys/time.h>
#include <unistd.h>

/* Registers `.q.connect` / `.q.send` / `.q.close` */
void q_env_register(void);
int64_t q_serve_from_args(ray_poll_t *poll, int argc, char **argv);

/* q_server.c supports cores both with and without the pending-raise renderer.
 * Detect the same optional API here so the q-free error oracle can assert the
 * new text while retaining the old-core category fallback. */
#if defined(__GNUC__) || defined(__clang__)
extern bool ray_raise_render(char *buf, size_t cap) __attribute__((weak));
#define TEST_HAVE_RAISE_RENDER() (ray_raise_render != NULL)
#else
#define TEST_HAVE_RAISE_RENDER() 1
#endif

typedef struct {
  uint8_t endianness;
  uint8_t msgtype;
  uint8_t compressed;
  uint8_t reserved;
  uint32_t size;
} test_q_header_t;

/* --serve PORT: build a runtime + poll, start the Q server, run the loop. */
static int run_server(int port, int restricted) {
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL) {
    fprintf(stderr, "driver: failed to create rayforce runtime\n");
    return 1;
  }
  q_env_register(); /* .q.post / .q.on / .q.handle for the served runtime */
  ray_poll_t *poll = ray_poll_create();
  if (poll == NULL) {
    fprintf(stderr, "driver: failed to create poll\n");
    ray_runtime_destroy(rt);
    return 1;
  }
  ray_runtime_set_poll(poll);
  ray_poll_set_restricted(poll, restricted != 0);
  /* DRIVER_QUERYLOG=1: the q wire feeds the core's query log from the start.
   * A restricted listener cannot be asked to (both switches are restricted
   * builtins and it refuses source text), so the test sets them here. */
  const char *ql = getenv("DRIVER_QUERYLOG");
  if (ql != NULL && ql[0] == '1') {
    q_querylog_set(1);
    ray_qlog_set_enabled(true);
  }
  if (q_serve(poll, port) < 0) {
    fprintf(stderr, "driver: cannot listen on port %d\n", port);
    ray_poll_destroy(poll);
    ray_runtime_destroy(rt);
    return 1;
  }
  ray_poll_run(poll);
  ray_poll_destroy(poll);
  ray_runtime_destroy(rt);
  return 0;
}

/* The journal admits a request only up to what the core's replay accepts
 * (hdr.size <= 256 MiB). A LIST [symbol, U8 vector of N bytes] is a q body of
 * N+17 and a native payload of N+26, so the largest admitted q body of exactly
 * 256 MiB (N = 256 MiB - 17) has a payload of 256 MiB + 9: refused. */
static int run_journal_bound_selftest(void) {
  const int64_t max = 256LL * 1024 * 1024;
  int failures = 0;
  failures += !q_journal_size_ok(1);
  failures += !q_journal_size_ok(max);
  failures += q_journal_size_ok(max + 1);
  failures += q_journal_size_ok((max - 17) + 26);
  failures += !q_journal_size_ok((max - 26) + 26);
  failures += q_journal_size_ok(0);
  failures += q_journal_size_ok(-1);
  printf("journal bound selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* --serve-args ARGS...: as --serve, but the listener comes from the same
 * q_serve_from_args the rayforce binary uses (`-q [HOST:]PORT`), so the CLI
 * and its default bind address are what is under test. */
static int run_server_args(int argc, char **argv) {
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL)
    return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (poll == NULL) {
    ray_runtime_destroy(rt);
    return 1;
  }
  ray_runtime_set_poll(poll);
  if (q_serve_from_args(poll, argc, argv) < 0) {
    ray_poll_destroy(poll);
    ray_runtime_destroy(rt);
    return 2;
  }
  ray_poll_run(poll);
  ray_poll_destroy(poll);
  ray_runtime_destroy(rt);
  return 0;
}

/* q_readonly_get reconstructs symbols by interning the installed names. A
 * failed intern answers an error, not a vector holding -1, and leaves the
 * installed list alone. Interning fails while the symbol table is down, which
 * needs no allocator fault. */
static int run_readonly_selftest(void) {
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL) {
    fprintf(stderr, "readonly selftest: failed to create runtime\n");
    return 1;
  }
  int failures = 0;
  ray_t *syms = ray_sym_vec_new(RAY_SYM_W64, 2);
  int64_t a = ray_sym_intern("get_seq", 7), b = ray_sym_intern("app.status", 10);
  syms = ray_vec_append(syms, &a);
  syms = ray_vec_append(syms, &b);
  if (q_readonly_set(syms) != 0)
    failures++;
  ray_release(syms);

  ray_sym_destroy();
  ray_t *res = q_readonly_get();
  if (res == NULL || !RAY_IS_ERR(res)) {
    fprintf(stderr, "readonly selftest: failed intern did not answer an error\n");
    failures++;
  }
  if (res != NULL) {
    if (RAY_IS_ERR(res))
      ray_error_free(res);
    else
      ray_release(res);
  }
  if (ray_sym_init() != RAY_OK) {
    fprintf(stderr, "readonly selftest: cannot restart the symbol table\n");
    return 1;
  }

  res = q_readonly_get();
  if (res == NULL || RAY_IS_ERR(res) || res->len != 2 ||
      ray_vec_get_sym_id(res, 0) != ray_sym_intern("get_seq", 7) ||
      ray_vec_get_sym_id(res, 1) != ray_sym_intern("app.status", 10)) {
    fprintf(stderr, "readonly selftest: installed list did not survive\n");
    failures++;
  }
  if (res != NULL) {
    if (RAY_IS_ERR(res))
      ray_error_free(res);
    else
      ray_release(res);
  }

  q_readonly_forget();
  ray_runtime_destroy(rt);
  printf("readonly selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

static int run_q_auth_selftest(void);

static int run_q_cli_selftest(void) {
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL) {
    fprintf(stderr, "q CLI selftest: failed to create runtime\n");
    return 1;
  }
  ray_poll_t *poll = ray_poll_create();
  if (poll == NULL) {
    fprintf(stderr, "q CLI selftest: failed to create poll\n");
    ray_runtime_destroy(rt);
    return 1;
  }

  char *no_flag[] = {"rayforce", "--file", "app.rfl"};
  char *bad_port[] = {"rayforce", "-q", "70000"};
  char *junk_port[] = {"rayforce", "--q-serve", "1abc"};
  char *missing_port[] = {"rayforce", "-q"};
  char *app_args[] = {"rayforce", "--", "-q", "70000"};
  char *bad_hostport[] = {"rayforce", "-q", "127.0.0.1:abc"};
  char *empty_port[] = {"rayforce", "-q", "127.0.0.1:"};
  char *bad_host[] = {"rayforce", "-q", "not-an-ip:25999"};
  int failures = 0;
  if (q_serve_from_args(poll, 3, no_flag) != 0)
    failures++;
  if (q_serve_from_args(poll, 3, bad_port) >= 0)
    failures++;
  if (q_serve_from_args(poll, 3, junk_port) >= 0)
    failures++;
  if (q_serve_from_args(poll, 2, missing_port) >= 0)
    failures++;
  if (q_serve_from_args(poll, 4, app_args) != 0)
    failures++;
  if (q_serve_from_args(poll, 3, bad_hostport) >= 0)
    failures++;
  if (q_serve_from_args(poll, 3, empty_port) >= 0)
    failures++;
  if (q_serve_from_args(poll, 3, bad_host) >= 0) /* never widens to wildcard */
    failures++;


  ray_poll_destroy(poll);
  ray_runtime_destroy(rt);
  printf("q CLI selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

static int fmt_eq(ray_t *a, ray_t *b) {
  if (a == NULL && b == NULL)
    return 1;
  if (a == NULL || b == NULL)
    return 0;
  ray_t *sa = ray_fmt(a, 0);
  ray_t *sb = ray_fmt(b, 0);
  int eq = sa && sb && ray_str_len(sa) == ray_str_len(sb) &&
           memcmp(ray_str_ptr(sa), ray_str_ptr(sb), ray_str_len(sa)) == 0;
  if (sa)
    ray_release(sa);
  if (sb)
    ray_release(sb);
  return eq;
}

static void fmt_into(ray_t *v, char *out, size_t cap) {
  ray_t *s = v ? ray_fmt(v, 0) : NULL;
  size_t n = s ? ray_str_len(s) : 0;
  if (n >= cap)
    n = cap - 1;
  if (n > 0)
    memcpy(out, ray_str_ptr(s), n);
  out[n] = '\0';
  if (s)
    ray_release(s);
}

static size_t rstrip(char *s, size_t len) {
  while (len > 0 && (s[len - 1] == ' ' || s[len - 1] == '\t' ||
                     s[len - 1] == '\r' || s[len - 1] == '\n'))
    len--;
  s[len] = '\0';
  return len;
}

static char *lstrip(char *p, size_t len) {
  size_t i = 0;
  while (i < len && (p[i] == ' ' || p[i] == '\t'))
    i++;
  return (i < len) ? (p + i) : NULL;
}

/* Find a separator (" -- " / " !- ") outside of a string literal. */
static char *find_top_sep(char *s, const char *marker) {
  size_t mlen = strlen(marker);
  int in_str = 0, esc = 0;
  for (char *p = s; *p; p++) {
    char c = *p;
    if (esc) {
      esc = 0;
      continue;
    }
    if (c == '\\') {
      esc = 1;
      continue;
    }
    if (c == '"') {
      in_str = !in_str;
      continue;
    }
    if (in_str)
      continue;
    if (strncmp(p, marker, mlen) == 0)
      return p;
  }
  return NULL;
}

/* Run one .rfl file. Returns 0 on pass, 1 on failure. */
static int run_rfl_file(const char *path) {
  FILE *f = fopen(path, "rb");
  if (!f) {
    fprintf(stderr, "  cannot open %s\n", path);
    return 1;
  }
  fseek(f, 0, SEEK_END);
  long n = ftell(f);
  rewind(f);
  char *src = (char *)malloc((size_t)n + 1);
  size_t r = fread(src, 1, (size_t)n, f);
  src[r] = '\0';
  fclose(f);

  int line_no = 0, assert_count = 0, failed = 0;
  char *p = src;

  while (*p) {
    char *nl = strchr(p, '\n');
    size_t line_len = nl ? (size_t)(nl - p) : strlen(p);
    line_no++;
    char saved = nl ? *nl : '\0';
    if (nl)
      *nl = '\0';

    line_len = rstrip(p, line_len);
    char *start = lstrip(p, line_len);
    if (!start || (start[0] == ';' && start[1] == ';'))
      goto next;

    char *eq = find_top_sep(start, " -- ");
    char *er = find_top_sep(start, " !- ");

    if (eq) {
      assert_count++;
      *eq = '\0';
      char *lhs = start, *rhs = eq + 4;
      ray_t *le = ray_eval_str(lhs);
      if (RAY_IS_ERR(le)) {
        char b[512];
        fmt_into(le, b, sizeof b);
        fprintf(stderr, "  %s:%d: LHS error: %s  -- src: %s\n", path, line_no,
                b, lhs);
        ray_error_free(le);
        failed = 1;
        goto next;
      }
      ray_t *re = ray_eval_str(rhs);
      if (RAY_IS_ERR(re)) {
        char b[512];
        fmt_into(re, b, sizeof b);
        fprintf(stderr, "  %s:%d: RHS error: %s  -- src: %s\n", path, line_no,
                b, rhs);
        ray_release(le);
        ray_error_free(re);
        failed = 1;
        goto next;
      }
      if (!fmt_eq(le, re)) {
        char lb[512], rb[512];
        fmt_into(le, lb, sizeof lb);
        fmt_into(re, rb, sizeof rb);
        fprintf(stderr, "  %s:%d: expected \"%s\", got \"%s\"  -- src: %s\n",
                path, line_no, rb, lb, lhs);
        failed = 1;
      }
      ray_release(le);
      ray_release(re);
    } else if (er) {
      assert_count++;
      *er = '\0';
      char *expr = start, *substr = er + 4;
      char expected[128];
      if (substr[0] == '$') {
        ray_t *want = ray_eval_str(substr + 1);
        if (want == NULL || RAY_IS_ERR(want) || want->type != -RAY_STR) {
          fprintf(stderr, "  %s:%d: invalid dynamic error expectation %s\n",
                  path, line_no, substr);
          if (want != NULL) {
            if (RAY_IS_ERR(want))
              ray_error_free(want);
            else
              ray_release(want);
          }
          failed = 1;
          goto next;
        }
        size_t want_len = ray_str_len(want);
        if (want_len >= sizeof expected)
          want_len = sizeof expected - 1;
        memcpy(expected, ray_str_ptr(want), want_len);
        expected[want_len] = '\0';
        ray_release(want);
        substr = expected;
      }
      ray_t *ev = ray_eval_str(expr);
      if (!RAY_IS_ERR(ev)) {
        char b[512];
        fmt_into(ev, b, sizeof b);
        fprintf(stderr, "  %s:%d: expected error \"%s\", got: %s  -- src: %s\n",
                path, line_no, substr, b, expr);
        if (ev)
          ray_release(ev);
        failed = 1;
        goto next;
      }
      ray_t *es = ray_fmt(ev, 0);
      const char *ep = es ? ray_str_ptr(es) : "";
      if (!strstr(ep, substr)) {
        fprintf(stderr, "  %s:%d: error \"%s\" missing \"%s\"  -- src: %s\n",
                path, line_no, ep, substr, expr);
        failed = 1;
      }
      if (es)
        ray_release(es);
      ray_error_free(ev);
    } else {
      ray_t *ev = ray_eval_str(start);
      if (ev && RAY_IS_ERR(ev)) {
        char b[512];
        fmt_into(ev, b, sizeof b);
        fprintf(stderr, "  %s:%d: eval error: %s  -- src: %s\n", path, line_no,
                b, start);
        ray_error_free(ev);
        failed = 1;
      } else if (ev) {
        ray_release(ev);
      }
    }

  next:
    if (nl)
      *nl = saved;
    p = nl ? nl + 1 : p + line_len;
  }

  if (!failed && assert_count == 0) {
    fprintf(stderr, "  %s: no assertions found\n", path);
    failed = 1;
  }
  free(src);
  printf("  %-40s %s (%d assertions)\n", path, failed ? "FAIL" : "ok",
         assert_count);
  return failed;
}

/* Eval one setup expression, discarding the result. */
static void eval_setup(const char *fmt, const char *arg) {
  char buf[256];
  snprintf(buf, sizeof buf, fmt, arg);
  ray_t *r = ray_eval_str(buf);
  if (r && !RAY_IS_ERR(r))
    ray_release(r);
}

/* Bind the server coordinates the .rfl files connect to (qhost/qport) plus
 * the auth server (qauthport) and credentials (quser/qpass), so tests stay
 * free of hard-coded values. */
static void inject_server(const char *host, const char *port,
                          const char *authport, const char *user,
                          const char *pass) {
  eval_setup("(set qhost \"%s\")", host);
  eval_setup("(set qport %s)", port);
  eval_setup("(set qauthport %s)", authport);
  eval_setup("(set quser \"%s\")", user);
  eval_setup("(set qpass \"%s\")", pass);
  eval_setup("(set qraiseerror \"%s\")",
             TEST_HAVE_RAISE_RENDER() ? "custom" : "domain");
}

static void release_any(ray_t *r) {
  if (r == NULL)
    return;
  if (RAY_IS_ERR(r))
    ray_error_free(r);
  else
    ray_release(r);
}

/* ---- q_decode_cols -------------------------------------------------- */

#define TEST_ATTR_DICT 0x02 /* q.c's RAY_ATTR_DICT, marking a keyed table */
#define TEST_ATTR_HAS_NULLS 0x40 /* the core's RAY_ATTR_HAS_NULLS */

/* q_encode v. Returns the whole message (header + body) to free(), or NULL. */
static uint8_t *encode_value(ray_t *v, int64_t *len) {
  char err[128] = {0};
  uint8_t *msg = NULL;
  if (q_encode(v, &msg, len, err, sizeof err) < 0) {
    fprintf(stderr, "cols selftest: q_encode failed: %s\n", err);
    return NULL;
  }
  return msg;
}

static uint8_t *encode_expr(const char *src, int64_t *len) {
  ray_t *v = ray_eval_str(src);
  if (v == NULL || RAY_IS_ERR(v)) {
    fprintf(stderr, "cols selftest: cannot evaluate %s\n", src);
    release_any(v);
    return NULL;
  }
  uint8_t *msg = encode_value(v, len);
  ray_release(v);
  return msg;
}

/* A keyed table as q.c decodes one: (key table; value table) + dict attr. */
static ray_t *keyed(ray_t *k, ray_t *v) {
  ray_t *kt = ray_list_new(0);
  kt = ray_list_append(kt, k);
  kt = ray_list_append(kt, v);
  kt->attrs |= TEST_ATTR_DICT;
  return kt;
}

/* q_decode_cols(got body, names) must format exactly as q_decode(want body). */
static int expect_cols(const char *what, uint8_t *got, int64_t got_len,
                       int got_compressed, const char *const *names, int n,
                       uint8_t *want, int64_t want_len, int want_compressed) {
  char err[128] = {0};
  ray_t *g =
      q_decode_cols(got, got_len, got_compressed, names, n, err, sizeof err);
  ray_t *w = q_decode(want, want_len, want_compressed, err, sizeof err);
  int ok = g != NULL && w != NULL && !RAY_IS_ERR(g) && !RAY_IS_ERR(w) &&
           fmt_eq(g, w);
  if (!ok) {
    char gs[512], ws[512];
    fmt_into(g, gs, sizeof gs);
    fmt_into(w, ws, sizeof ws);
    fprintf(stderr, "cols selftest: %s: got %s, want %s %s\n", what, gs, ws,
            err);
  }
  release_any(g);
  release_any(w);
  return ok ? 0 : 1;
}

/* Cutting a message anywhere must give an error, never a value or a crash,
 * wherever the cut falls in a skipped column. */
static int expect_cuts_fail(const char *what, uint8_t *body, int64_t len,
                            const char *const *names, int n) {
  char err[128];
  for (int64_t cut = 0; cut < len; cut++) {
    ray_t *r = q_decode_cols(body, cut, 0, names, n, err, sizeof err);
    int decoded = r != NULL && !RAY_IS_ERR(r);
    release_any(r);
    if (decoded) {
      fprintf(stderr, "cols selftest: %s cut at %lld of %lld decoded\n", what,
              (long long)cut, (long long)len);
      return 1;
    }
  }
  return 0;
}

/* q_decode_cols over q_encode'd and hand-built messages; needs no q. */
static int cols_codec_checks(void) {
  int failures = 0;
  char err[128];
  ray_t *r = NULL, *w = NULL;
  static const char *T =
      "(table ['a 's 'str 'f 'd 'ts] (list [1 2 3] ['alpha 'beta 'gamma] "
      "(list \"ab\" \"c\" \"\") [1.5 2.5 3.5] [2024.01.15 2024.01.16 "
      "2024.01.17] [2024.01.15D09:30:00.000000000 "
      "2024.01.15D09:30:01.000000000 2024.01.15D09:30:02.000000000]))";
  int64_t full_len = 0, proj_len = 0, kt_len = 0, ktf_len = 0, vec_len = 0;
  uint8_t *full = encode_expr(T, &full_len);
  uint8_t *proj = encode_expr(
      "(table ['str 'a] (list (list \"ab\" \"c\" \"\") [1 2 3]))", &proj_len);
  uint8_t *vec = encode_expr("[1 2 3]", &vec_len);
  ray_t *k = ray_eval_str("(table ['k] (list [7 8 9]))");
  ray_t *v = ray_eval_str(T);
  ray_t *vf = ray_eval_str("(table ['f] (list [1.5 2.5 3.5]))");
  ray_t *kt = NULL, *ktf = NULL;
  uint8_t *ktm = NULL, *ktfm = NULL;
  if (full == NULL || proj == NULL || vec == NULL || k == NULL ||
      RAY_IS_ERR(k) || v == NULL || RAY_IS_ERR(v) || vf == NULL ||
      RAY_IS_ERR(vf)) {
    fprintf(stderr, "cols selftest: fixtures did not build\n");
    failures++;
    goto out;
  }
  kt = keyed(k, v);
  ktf = keyed(k, vf);
  ktm = encode_value(kt, &kt_len);
  ktfm = encode_value(ktf, &ktf_len);
  if (ktm == NULL || ktfm == NULL) {
    failures++;
    goto out;
  }

  const char *str_a[] = {"str", "a"};
  failures += expect_cols("requested order", full + 8, full_len - 8, 0, str_a,
                          2, proj + 8, proj_len - 8, 0);

  /* Keyed: the key comes back whole and the names pick value columns; a
   * name the key side holds needs no value column. */
  const char *f[] = {"f"}, *f_k[] = {"f", "k"};
  failures += expect_cols("keyed", ktm + 8, kt_len - 8, 0, f, 1, ktfm + 8,
                          ktf_len - 8, 0);
  failures += expect_cols("keyed, key named", ktm + 8, kt_len - 8, 0, f_k, 2,
                          ktfm + 8, ktf_len - 8, 0);

  failures += expect_cols("no names", full + 8, full_len - 8, 0, NULL, 0,
                          full + 8, full_len - 8, 0);
  failures += expect_cols("not a table", vec + 8, vec_len - 8, 0, f, 1, vec + 8,
                          vec_len - 8, 0);

  const char *missing[] = {"a", "nope"};
  r = q_decode_cols(full + 8, full_len - 8, 0, missing, 2, err, sizeof err);
  const char *msg = r != NULL && RAY_IS_ERR(r) ? ray_error_msg() : NULL;
  if (msg == NULL || strstr(msg, "`nope`") == NULL) {
    fprintf(stderr, "cols selftest: missing column not reported: %s\n",
            msg ? msg : err);
    failures++;
  }
  release_any(r);

  const char *twice[] = {"a", "a"}, *null_name[] = {"a", NULL};
  err[0] = '\0';
  r = q_decode_cols(full + 8, full_len - 8, 0, twice, 2, err, sizeof err);
  if (r != NULL || strstr(err, "named twice") == NULL) {
    fprintf(stderr, "cols selftest: repeated name accepted: %s\n", err);
    failures++;
  }
  release_any(r);
  err[0] = '\0';
  r = q_decode_cols(full + 8, full_len - 8, 0, null_name, 2, err, sizeof err);
  if (r != NULL || strstr(err, "null column name") == NULL) {
    fprintf(stderr, "cols selftest: NULL name accepted: %s\n", err);
    failures++;
  }
  release_any(r);

  /* ([] a:1 2; n:0D00:00:01 0D00:00:02; qcolsskipped:`qcolsunseen`), by
   * hand. Skipping n works without decoding it (a core without TIMESPAN
   * could not decode it), and the skipped symbol column's name and values
   * are never interned. */
  uint8_t span[] = {/* table, attrs, dict; column names `a`n`qcolsskipped */
                    98, 0, 99, 11, 0, 3, 0, 0, 0, 'a', 0, 'n', 0, 'q', 'c', 'o',
                    'l', 's', 's', 'k', 'i', 'p', 'p', 'e', 'd', 0,
                    /* values: a list of 3 columns */
                    0, 0, 3, 0, 0, 0,
                    /* a: longs 1 2 */
                    7, 0, 2, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0,
                    0, 0,
                    /* n: timespans 1s 2s */
                    16, 0, 2, 0, 0, 0, 0x00, 0xca, 0x9a, 0x3b, 0, 0, 0, 0, 0x00,
                    0x94, 0x35, 0x77, 0, 0, 0, 0,
                    /* qcolsskipped: symbols `qcolsunseen` */
                    11, 0, 2, 0, 0, 0, 'q', 'c', 'o', 'l', 's', 'u', 'n', 's',
                    'e', 'e', 'n', 0, 0};
  const char *a[] = {"a"}, *n[] = {"n"};
  r = q_decode_cols(span, (int64_t)sizeof span, 0, a, 1, err, sizeof err);
  w = ray_eval_str("(table ['a] (list [1 2]))");
  if (r == NULL || RAY_IS_ERR(r) || !fmt_eq(r, w)) {
    fprintf(stderr, "cols selftest: timespan column was not skipped: %s\n",
            err);
    failures++;
  }
  if (ray_sym_find("qcolsunseen", 11) >= 0 ||
      ray_sym_find("qcolsskipped", 12) >= 0) {
    fprintf(stderr, "cols selftest: a skipped column was interned\n");
    failures++;
  }
  release_any(r);
  release_any(w);
#if Q_HAVE_TIMESPAN
  r = q_decode_cols(span, (int64_t)sizeof span, 0, n, 1, err, sizeof err);
  w = ray_eval_str(
      "(table ['n] (list (- [2024.01.02D00:00:01.000000000 "
      "2024.01.02D00:00:02.000000000] 2024.01.02D00:00:00.000000000)))");
  if (r == NULL || RAY_IS_ERR(r) || w == NULL || !fmt_eq(r, w)) {
    fprintf(stderr, "cols selftest: a kept timespan was not decoded: %s\n",
            err);
    failures++;
  }
  release_any(r);
  release_any(w);
#else
  r = q_decode_cols(span, (int64_t)sizeof span, 0, n, 1, err, sizeof err);
  if (r == NULL || !RAY_IS_ERR(r) || strcmp(ray_err_code(r), "q: unsu") != 0) {
    fprintf(stderr, "cols selftest: a kept timespan was not rejected\n");
    failures++;
  }
  release_any(r);
#endif

  /* Symbols are skipped a word at a time: end a skipped symbol column at
   * every offset within a word, with the next column's bytes after it. */
  w = ray_eval_str("(table ['a] (list [7]))");
  for (int k = 1; k <= 17; k++) {
    char src[64], sym[18];
    memset(sym, 's', (size_t)k);
    sym[k] = '\0';
    snprintf(src, sizeof src, "(table ['s 'a] (list ['%s] [7]))", sym);
    int64_t m_len = 0;
    uint8_t *m = encode_expr(src, &m_len);
    r = m ? q_decode_cols(m + 8, m_len - 8, 0, a, 1, err, sizeof err) : NULL;
    if (r == NULL || RAY_IS_ERR(r) || !fmt_eq(r, w)) {
      fprintf(stderr, "cols selftest: a %d-char symbol was mis-skipped\n", k);
      failures++;
    }
    release_any(r);
    free(m);
  }
  release_any(w);

  failures += expect_cuts_fail("encoded table", full + 8, full_len - 8, f, 1);
  failures +=
      expect_cuts_fail("timespan table", span, (int64_t)sizeof span, a, 1);

out:
  free(full);
  free(proj);
  free(vec);
  free(ktm);
  free(ktfm);
  release_any(kt);
  release_any(ktf);
  release_any(k);
  release_any(v);
  release_any(vf);
  return failures;
}

/* Run q_connect against a one-shot peer and compare the exact NUL-terminated
 * login blob it receives before returning capability 3. */
static int handshake_bytes_match(const char *user, const char *password,
                                 const uint8_t *want, size_t want_len) {
  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0)
    return 0;
  struct sockaddr_in addr = {0};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  if (bind(listener, (struct sockaddr *)&addr, sizeof addr) < 0 ||
      listen(listener, 1) < 0) {
    close(listener);
    return 0;
  }
  socklen_t addr_len = sizeof addr;
  if (getsockname(listener, (struct sockaddr *)&addr, &addr_len) < 0) {
    close(listener);
    return 0;
  }
  pid_t child = fork();
  if (child < 0) {
    close(listener);
    return 0;
  }
  if (child == 0) {
    alarm(5);
    int peer = accept(listener, NULL, NULL);
    uint8_t got[64];
    size_t n = 0;
    while (peer >= 0 && n < sizeof got) {
      ssize_t r = recv(peer, got + n, 1, 0);
      if (r != 1)
        break;
      n++;
      if (got[n - 1] == 0)
        break;
    }
    uint8_t cap = 3;
    if (peer >= 0) {
      send(peer, &cap, 1, 0);
      close(peer);
    }
    close(listener);
    _exit(n == want_len && memcmp(got, want, want_len) == 0 ? 0 : 1);
  }
  close(listener);
  int fd = q_connect("127.0.0.1", ntohs(addr.sin_port), user, password, 1000);
  if (fd >= 0)
    q_close(fd);
  int status = 0;
  if (waitpid(child, &status, 0) < 0)
    return 0;
  return fd >= 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

static int run_codec_selftest(void) {
  int failures = 0;
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL) {
    fprintf(stderr, "codec selftest: failed to create rayforce runtime\n");
    return 1;
  }
  q_env_register();

  char err[128] = {0};
  uint8_t int_with_tail[] = {250, 42, 0, 0, 0, 0xff};
  ray_t *r = q_decode(int_with_tail, (int64_t)sizeof int_with_tail, 0, err,
                      sizeof err);
  if (r != NULL || strstr(err, "trailing bytes") == NULL) {
    fprintf(stderr, "codec selftest: trailing body bytes were not rejected\n");
    failures++;
  }
  release_any(r);

  err[0] = '\0';
  uint8_t qerr[] = {128, 'b', 'a', 'd', 0};
  r = q_decode(qerr, (int64_t)sizeof qerr, 0, err, sizeof err);
  if (r == NULL || !RAY_IS_ERR(r)) {
    fprintf(stderr, "codec selftest: Q error frame did not decode as error\n");
    failures++;
  }
  release_any(r);

  err[0] = '\0';
  uint8_t qidentity[] = {101, 0};
  r = q_decode(qidentity, (int64_t)sizeof qidentity, 0, err, sizeof err);
  if (r != RAY_NULL_OBJ) {
    fprintf(stderr, "codec selftest: Q identity did not decode as null: %s\n",
            err);
    failures++;
  }
  release_any(r);

  err[0] = '\0';
  uint8_t bad_table_marker[] = {98, 0, 0, 11, 0, 0, 0, 0, 0, 0, 0, 0,
                                0,  0, 0, 0,  0, 0, 0, 0};
  r = q_decode(bad_table_marker, (int64_t)sizeof bad_table_marker, 0, err,
               sizeof err);
  ray_t *rs = r ? ray_fmt(r, 0) : NULL;
  const char *rp = rs ? ray_str_ptr(rs) : err;
  if (r == NULL || !RAY_IS_ERR(r) || strstr(rp, "q: malf") == NULL) {
    fprintf(stderr, "codec selftest: malformed table marker was accepted\n");
    failures++;
  }
  if (rs)
    ray_release(rs);
  release_any(r);

  /* Inside a q table, a char vector is a multi-row char column, while a
   * general list of char vectors is a string column. Both become RAY_STR
   * columns even though the same char vector is a string atom elsewhere. */
  uint8_t string_columns[] = {
      98, 0, 99,                         /* table, attrs, dict marker */
      11, 0, 2, 0, 0, 0, 'c', 0, 's', 0, /* column names */
      0, 0, 2, 0, 0, 0,                 /* two columns */
      10, 0, 2, 0, 0, 0, 'x', 'y',      /* c: "xy" */
      0, 0, 2, 0, 0, 0,                 /* s: ("a";"bb") */
      10, 0, 1, 0, 0, 0, 'a',
      10, 0, 2, 0, 0, 0, 'b', 'b'};
  r = q_decode(string_columns, (int64_t)sizeof string_columns, 0, err,
               sizeof err);
  ray_t *chars = r && !RAY_IS_ERR(r) ? ray_table_get_col_idx(r, 0) : NULL;
  ray_t *strings = r && !RAY_IS_ERR(r) ? ray_table_get_col_idx(r, 1) : NULL;
  size_t chars_len = 0, strings_len = 0;
  const char *chars_1 = chars ? ray_str_vec_get(chars, 1, &chars_len) : NULL;
  const char *strings_1 = strings ? ray_str_vec_get(strings, 1, &strings_len)
                                  : NULL;
  if (r == NULL || RAY_IS_ERR(r) || chars == NULL || strings == NULL ||
      chars->type != RAY_STR || strings->type != RAY_STR || chars->len != 2 ||
      strings->len != 2 || chars_1 == NULL || chars_len != 1 ||
      chars_1[0] != 'y' || strings_1 == NULL || strings_len != 2 ||
      memcmp(strings_1, "bb", 2) != 0) {
    fprintf(stderr, "codec selftest: q string table columns decoded wrong\n");
    failures++;
  }
  release_any(r);

  /* A table whose one column is a long atom: ray_table_add_col rejects the
   * column and releases the table itself, so the decode must not release it
   * again, only return the error. */
  uint8_t atom_column[] = {98, 0, 99, 11, 0,    1,  0, 0, 0, 'a', 0, 0, 0,
                           1,  0, 0,  0,  0xF9, 42, 0, 0, 0, 0,   0, 0, 0};
  r = q_decode(atom_column, (int64_t)sizeof atom_column, 0, err, sizeof err);
  if (r == NULL || !RAY_IS_ERR(r)) {
    fprintf(stderr, "codec selftest: a table with an atom column decoded\n");
    failures++;
  }
  release_any(r);

  /* The most a classic header can declare is past even the client's
   * limit, so this is refused before anything is allocated. */
  uint8_t oversized_compressed[4];
  uint32_t oversized_size = UINT32_MAX;
  memcpy(oversized_compressed, &oversized_size, sizeof oversized_size);
  err[0] = '\0';
  r = q_decode(oversized_compressed, (int64_t)sizeof oversized_compressed, 1,
               err, sizeof err);
  if (r != NULL || strstr(err, "decompression failed") == NULL) {
    fprintf(stderr, "codec selftest: oversized compressed body was accepted\n");
    failures++;
  }
  release_any(r);

  if (q_connect("127.0.0.1", 70000, "", "", 1) != Q_ERR_SOCKET) {
    fprintf(stderr, "codec selftest: client accepted out-of-range port\n");
    failures++;
  }

  const uint8_t password_only_login[] = {':', 's', 'e', 'c', 'r', 'e', 't',
                                         3,   0};
  if (!handshake_bytes_match("", "secret", password_only_login,
                             sizeof password_only_login)) {
    fprintf(stderr,
            "codec selftest: password with empty user was not sent\n");
    failures++;
  }

  /* Unit-converted temporals, raw wire bytes so no q is needed: the q
   * type byte, then the little-endian payload. */
  struct {
    const char *name;
    uint8_t body[16];
    int64_t body_len;
    int8_t want_type;
    int64_t want_val; /* i32 sentinel-compared through the atom union */
  } temporal[] = {
      /* -17 minute 570 -> 09:30 = 34200000 ms */
      {"minute atom", {0xEF, 0x3A, 0x02, 0x00, 0x00}, 5, -RAY_TIME, 34200000},
      /* -18 second 34215 -> 09:30:15 = 34215000 ms */
      {"second atom", {0xEE, 0xA7, 0x85, 0x00, 0x00}, 5, -RAY_TIME, 34215000},
      /* -17 minute 0Wu (INT32_MAX) has no i32-ms form -> null time */
      {"minute inf", {0xEF, 0xFF, 0xFF, 0xFF, 0x7F}, 5, -RAY_TIME, NULL_I32},
      /* -13 month 289 (2024.02m) -> 2024.02.01 = 8797 days since 2000 */
      {"month atom", {0xF3, 0x21, 0x01, 0x00, 0x00}, 5, -RAY_DATE, 8797},
      /* -13 month -1 (1999.12m) -> 1999.12.01 = -31 days */
      {"month neg", {0xF3, 0xFF, 0xFF, 0xFF, 0xFF}, 5, -RAY_DATE, -31},
      /* -15 datetime 1e6 days (~2737 years): past the ns range -> null */
      {"datetime range",
       {0xF1, 0x00, 0x00, 0x00, 0x00, 0x80, 0x84, 0x2E, 0x41},
       9,
       -RAY_TIMESTAMP,
       NULL_I64},
  };
  for (size_t i = 0; i < sizeof temporal / sizeof temporal[0]; i++) {
    err[0] = '\0';
    r = q_decode(temporal[i].body, temporal[i].body_len, 0, err, sizeof err);
    int64_t got = 0;
    if (r != NULL && !RAY_IS_ERR(r))
      got = (r->type == -RAY_TIMESTAMP) ? r->i64 : (int64_t)r->i32;
    if (r == NULL || RAY_IS_ERR(r) || r->type != temporal[i].want_type ||
        got != temporal[i].want_val) {
      fprintf(stderr,
              "codec selftest: %s decoded wrong (type %d val %lld, want "
              "type %d val %lld) %s\n",
              temporal[i].name, r ? (int)r->type : 0, (long long)got,
              (int)temporal[i].want_type, (long long)temporal[i].want_val, err);
      failures++;
    }
    release_any(r);
  }

  /* Reply-local outbound temporal kinds. These checks exercise the public
   * wrappers without a q executable, so the default CI lane verifies both
   * the requested wire tag and the fact that ordinary lists are untouched. */
  struct {
    const char *name;
    const char *expr;
    uint8_t want_q_type;
  } outbound_temporals[] = {
      {"datetime wrapper",
       "(.q.as_kind 'datetime 2026.07.10D09:30:00.123000000)", 0xF1},
      {"month wrapper", "(.q.as_kind 'month 2024.02.01)", 0xF3},
      {"minute wrapper", "(.q.as_kind 'minute 09:30:00.000)", 0xEF},
      {"second wrapper", "(.q.as_kind 'second 09:30:15.000)", 0xEE},
      {"datetime vector",
       "(.q.as_kind 'datetime [2000.01.01D00:00:00.000000000 "
       "2026.07.10D09:30:00.123000000])",
       15},
  };
  for (size_t i = 0;
       i < sizeof outbound_temporals / sizeof outbound_temporals[0]; i++) {
    int64_t msg_len = 0;
    uint8_t *msg = encode_expr(outbound_temporals[i].expr, &msg_len);
    if (msg == NULL || msg_len <= 8 ||
        msg[8] != outbound_temporals[i].want_q_type) {
      fprintf(stderr,
              "codec selftest: %s encoded type %d, want %d\n",
              outbound_temporals[i].name,
              msg && msg_len > 8 ? (int)(int8_t)msg[8] : 0,
              (int)(int8_t)outbound_temporals[i].want_q_type);
      failures++;
    }
    free(msg);
  }

  int64_t msg_len = 0;
  uint8_t *msg = encode_expr(
      "(list 'datetime 2026.07.10D09:30:00.123000000)", &msg_len);
  if (msg == NULL || msg_len <= 8 || msg[8] != 0) {
    fprintf(stderr,
            "codec selftest: ordinary list was mistaken for a kind wrapper\n");
    failures++;
  }
  free(msg);

  /* A one-column table's first column begins at body offset 17. */
  msg = encode_expr(
      "(.q.with_kinds (dict ['z] ['datetime]) "
      "(table [z] (list [2000.01.01D00:00:00.000000000 "
      "2026.07.10D09:30:00.123000000])))",
      &msg_len);
  if (msg == NULL || msg_len <= 25 || msg[8] != 98 || msg[25] != 15) {
    fprintf(stderr,
            "codec selftest: table schema did not encode datetime column\n");
    failures++;
  }
  free(msg);

  ray_t *invalid = ray_eval_str(
      "(.q.as_kind 'datetime 2026.07.10D09:30:00.123000001)");
  uint8_t *invalid_msg = NULL;
  int64_t invalid_len = 0;
  err[0] = '\0';
  int invalid_rc =
      invalid && !RAY_IS_ERR(invalid)
          ? q_encode(invalid, &invalid_msg, &invalid_len, err, sizeof err)
          : 0;
  if (invalid == NULL || RAY_IS_ERR(invalid) || invalid_rc >= 0 ||
      strstr(err, "millisecond-representable") == NULL) {
    fprintf(stderr,
            "codec selftest: sub-ms datetime was not rejected: %s\n", err);
    failures++;
  }
  free(invalid_msg);
  release_any(invalid);

  invalid = ray_eval_str(
      "(.q.with_kinds (dict ['missing] ['datetime]) "
      "(table [z] (list [2000.01.01D00:00:00.000000000])))");
  invalid_msg = NULL;
  invalid_len = 0;
  err[0] = '\0';
  invalid_rc =
      invalid && !RAY_IS_ERR(invalid)
          ? q_encode(invalid, &invalid_msg, &invalid_len, err, sizeof err)
          : 0;
  if (invalid == NULL || RAY_IS_ERR(invalid) || invalid_rc >= 0 ||
      strstr(err, "missing was not found") == NULL) {
    fprintf(stderr,
            "codec selftest: unknown schema column was not rejected: %s\n",
            err);
    failures++;
  }
  free(invalid_msg);
  release_any(invalid);

#if Q_HAVE_TIMESPAN
  /* Q timespans (KN) are i64 nanoseconds, the same payload as rayforce's
   * TIMESPAN: a raw copy + re-tag, 0Nn (INT64_MIN) being the null. */
  {
    /* -16 atom: 0D00:00:01.000000004 = 1000000004 ns */
    uint8_t span_atom[] = {0xF0, 0x04, 0xCA, 0x9A, 0x3B, 0, 0, 0, 0};
    err[0] = '\0';
    r = q_decode(span_atom, (int64_t)sizeof span_atom, 0, err, sizeof err);
    if (r == NULL || RAY_IS_ERR(r) || r->type != -RAY_TIMESPAN ||
        r->i64 != 1000000004LL) {
      fprintf(stderr, "codec selftest: timespan atom decoded wrong: %s\n", err);
      failures++;
    }
    release_any(r);

    /* -16 atom 0Nn -> the null timespan */
    uint8_t span_null[] = {0xF0, 0, 0, 0, 0, 0, 0, 0, 0x80};
    r = q_decode(span_null, (int64_t)sizeof span_null, 0, err, sizeof err);
    if (r == NULL || RAY_IS_ERR(r) || r->type != -RAY_TIMESPAN ||
        r->i64 != NULL_I64) {
      fprintf(stderr, "codec selftest: null timespan decoded wrong: %s\n", err);
      failures++;
    }
    release_any(r);

    /* 16 vector: 1s, 0Nn, 2s; the null gate must be set */
    uint8_t span_vec[] = {0x10, 0, 3, 0, 0, 0,    0x00, 0xCA, 0x9A, 0x3B, 0, 0,
                          0,    0, 0, 0, 0, 0,    0,    0,    0,    0x80, 0x00,
                          0x94, 0x35, 0x77, 0, 0, 0, 0};
    r = q_decode(span_vec, (int64_t)sizeof span_vec, 0, err, sizeof err);
    if (r == NULL || RAY_IS_ERR(r) || r->type != RAY_TIMESPAN || r->len != 3 ||
        ((int64_t *)ray_data(r))[0] != 1000000000LL ||
        ((int64_t *)ray_data(r))[1] != NULL_I64 ||
        ((int64_t *)ray_data(r))[2] != 2000000000LL ||
        !(r->attrs & TEST_ATTR_HAS_NULLS)) {
      fprintf(stderr, "codec selftest: timespan vector decoded wrong: %s\n",
              err);
      failures++;
    }
    release_any(r);

    /* Encode: type byte 0xF0 / 0x10, and encode -> decode is the identity for
     * an atom, a vector with a null, and a table column. */
    static const struct {
      const char *what, *src;
      uint8_t wire_type;
    } spans[] = {
        {"timespan atom",
         "(- 2024.01.02D10:00:01.000000004 2024.01.02D09:00:00.000000000)",
         0xF0},
        {"timespan vector",
         "(- [2024.01.02D10:00:00.000000000 2024.01.02D11:00:00.000000000] "
         "2024.01.02D09:00:00.000000000)",
         0x10},
        {"timespan table",
         "(table ['a 'b] (list [1 2] (- [2024.01.02D10:00:00.000000000 "
         "2024.01.02D11:00:00.000000000] 2024.01.02D09:00:00.000000000)))",
         98},
    };
    for (size_t i = 0; i < sizeof spans / sizeof spans[0]; i++) {
      int64_t m_len = 0;
      uint8_t *m = encode_expr(spans[i].src, &m_len);
      ray_t *want = ray_eval_str(spans[i].src);
      err[0] = '\0';
      r = m ? q_decode(m + 8, m_len - 8, 0, err, sizeof err) : NULL;
      if (m == NULL || m[8] != spans[i].wire_type || r == NULL ||
          RAY_IS_ERR(r) || want == NULL || !fmt_eq(r, want)) {
        fprintf(stderr, "codec selftest: %s did not round-trip: %s\n",
                spans[i].what, err);
        failures++;
      }
      release_any(r);
      release_any(want);
      free(m);
    }

    /* A vector holding the null encodes it as 0Nn and comes back a null. */
    ray_t *nv = ray_vec_new(RAY_TIMESPAN, 2);
    if (nv != NULL && !RAY_IS_ERR(nv)) {
      int64_t *d = (int64_t *)ray_data(nv);
      d[0] = 5;
      d[1] = NULL_I64;
      nv->len = 2;
      ray_vec_set_null(nv, 1, true);
      int64_t m_len = 0;
      uint8_t *m = encode_value(nv, &m_len);
      r = m ? q_decode(m + 8, m_len - 8, 0, err, sizeof err) : NULL;
      if (r == NULL || RAY_IS_ERR(r) || r->type != RAY_TIMESPAN ||
          ((int64_t *)ray_data(r))[0] != 5 ||
          ((int64_t *)ray_data(r))[1] != NULL_I64 ||
          !(r->attrs & TEST_ATTR_HAS_NULLS)) {
        fprintf(stderr, "codec selftest: timespan null did not round-trip\n");
        failures++;
      }
      release_any(r);
      free(m);
      ray_release(nv);
    }
  }
#else
  /* Q timespans (KN) are durations, not timestamps. This core has no
   * duration type, so reject them rather than silently changing meaning. */
  const struct {
    const char *name;
    uint8_t body[6];
    int64_t body_len;
  } unsupported_temporals[] = {
      {"timespan atom", {0xF0, 0, 0, 0, 0, 0}, 1},
      {"timespan vector", {0x10, 0, 0, 0, 0, 0}, 6},
  };
  for (size_t i = 0;
       i < sizeof unsupported_temporals / sizeof unsupported_temporals[0];
       i++) {
    err[0] = '\0';
    r = q_decode((uint8_t *)unsupported_temporals[i].body,
                 unsupported_temporals[i].body_len, 0, err, sizeof err);
    if (r == NULL || !RAY_IS_ERR(r) ||
        strcmp(ray_err_code(r), "q: unsu") != 0) {
      fprintf(stderr, "codec selftest: %s was not rejected: %s\n",
              unsupported_temporals[i].name,
              r && RAY_IS_ERR(r) ? ray_err_code(r) : err);
      failures++;
    }
    release_any(r);
  }
#endif

  failures += cols_codec_checks();

  int listener = socket(AF_INET, SOCK_STREAM, 0);
  if (listener < 0) {
    perror("codec selftest: handshake socket");
    failures++;
  } else {
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(listener, (struct sockaddr *)&addr, sizeof addr) < 0 ||
        listen(listener, 1) < 0) {
      perror("codec selftest: handshake listener");
      failures++;
      close(listener);
    } else {
      socklen_t addr_len = sizeof addr;
      if (getsockname(listener, (struct sockaddr *)&addr, &addr_len) < 0) {
        perror("codec selftest: handshake address");
        close(listener);
        failures++;
        goto handshake_done;
      }
      pid_t child = fork();
      if (child < 0) {
        perror("codec selftest: handshake fork");
        close(listener);
        failures++;
        goto handshake_done;
      } else if (child == 0) {
        int peer = accept(listener, NULL, NULL);
        if (peer >= 0) {
          uint8_t b;
          while (recv(peer, &b, 1, 0) == 1 && b != 0)
            ;
          b = 0xff;
          send(peer, &b, 1, 0);
          close(peer);
        }
        close(listener);
        _exit(0);
      }
      close(listener);
      int bad_cap =
          q_connect("127.0.0.1", ntohs(addr.sin_port), "", "", 1000);
      if (bad_cap != Q_ERR_HANDSHAKE) {
        fprintf(stderr, "codec selftest: invalid handshake capability accepted\n");
        if (bad_cap >= 0)
          q_close(bad_cap);
        failures++;
      }
      waitpid(child, NULL, 0);
    }
  }
handshake_done:;

  ray_poll_t *poll = ray_poll_create();
  if (poll == NULL) {
    fprintf(stderr, "codec selftest: failed to create poll\n");
    failures++;
  } else {
    if (q_serve(poll, -1) >= 0 || q_serve(poll, 70000) >= 0) {
      fprintf(stderr, "codec selftest: server accepted out-of-range port\n");
      failures++;
    }
    ray_poll_destroy(poll);
  }

  ray_runtime_destroy(rt);
  printf("codec selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

static int run_exchange_selftest(void) {
  int sv[2];
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0) {
    perror("exchange selftest: socketpair");
    return 1;
  }

  test_q_header_t h = {
      .endianness = 1,
      .msgtype = 1,
      .compressed = 0,
      .reserved = 0,
      .size = (uint32_t)(sizeof(test_q_header_t) + 1),
  };
  uint8_t body = 101; /* identity */
  int failures = 0;
  if (send(sv[1], &h, sizeof h, 0) != (ssize_t)sizeof h ||
      send(sv[1], &body, sizeof body, 0) != (ssize_t)sizeof body) {
    perror("exchange selftest: send");
    failures++;
  }

  uint8_t req = 0;
  uint8_t *resp = NULL;
  int64_t resp_len = 0;
  int compressed = 0;
  char err[128] = {0};
  int rc = q_exchange(sv[0], &req, 1, &resp, &resp_len, &compressed, err,
                      sizeof err);
  if (rc == 0 || strstr(err, "response message type") == NULL) {
    fprintf(stderr,
            "exchange selftest: non-response frame was not rejected: %s\n",
            err);
    failures++;
  }
  free(resp);
  close(sv[0]);
  close(sv[1]);

  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0) {
    perror("exchange selftest: socketpair closed-peer");
    failures++;
  } else {
    close(sv[1]);
    resp = NULL;
    resp_len = 0;
    compressed = 0;
    err[0] = '\0';
    rc = q_exchange(sv[0], &req, 1, &resp, &resp_len, &compressed, err,
                    sizeof err);
    if (rc == 0 || strstr(err, "send") == NULL) {
      fprintf(stderr,
              "exchange selftest: closed peer did not fail cleanly: %s\n",
              err);
      failures++;
    }
    free(resp);
    close(sv[0]);
  }

  /* Poll-attached round-trip against a peer that never answers: the recv
   * timeout on the socket (what q_connect's timeout_ms sets) must bound
   * q_conn_send and close the handle, instead of parking the event loop
   * indefinitely. */
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0) {
    perror("exchange selftest: socketpair silent-peer");
    failures++;
  } else {
    ray_runtime_t *rt = ray_runtime_create(0, NULL);
    ray_poll_t *poll = rt ? ray_poll_create() : NULL;
    if (poll == NULL) {
      fprintf(stderr, "exchange selftest: failed to create runtime/poll\n");
      failures++;
    } else {
      struct timeval tv = {.tv_sec = 0, .tv_usec = 200 * 1000};
      setsockopt(sv[0], SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
      int64_t id = q_conn_attach(poll, sv[0]);
      if (id < 0)
        close(sv[0]);
      ray_t *msg = ray_str("1+1", 3);
      /* A regression here is an unbounded wait: let SIGALRM fail the run
       * instead of hanging it. */
      alarm(10);
      ray_t *r = id >= 0 ? q_conn_send(poll, id, msg) : NULL;
      alarm(0);
      ray_t *es = (r && RAY_IS_ERR(r)) ? ray_fmt(r, 0) : NULL;
      const char *ep = es ? ray_str_ptr(es) : "";
      if (r == NULL || !RAY_IS_ERR(r) || strstr(ep, "timeout") == NULL) {
        fprintf(stderr, "exchange selftest: silent peer did not time out: %s\n",
                ep);
        failures++;
      }
      if (ray_poll_get(poll, id) != NULL) {
        fprintf(stderr, "exchange selftest: timed-out handle was left open\n");
        failures++;
      }
      if (es)
        ray_release(es);
      release_any(r);
      ray_release(msg);
      ray_poll_destroy(poll);
    }
    if (rt)
      ray_runtime_destroy(rt);
    close(sv[1]);
  }

  printf("exchange selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

#if defined(TCP_KEEPIDLE)
#define TEST_TCP_KEEPIDLE TCP_KEEPIDLE
#elif defined(TCP_KEEPALIVE) /* macOS spelling */
#define TEST_TCP_KEEPIDLE TCP_KEEPALIVE
#endif

static int sockopt_int(int fd, int level, int name) {
  int v = -1;
  socklen_t n = sizeof v;
  return getsockopt(fd, level, name, &v, &n) < 0 ? -1 : v;
}

typedef struct {
  const char *what;
  int keepalive_ms; /* what q_connect_opts is given */
  int on, idle, intvl, cnt;
  int user_timeout_ms; /* 0 = not armed */
} keepalive_case_t;

static int expect_sockopt(const keepalive_case_t *c, const char *when,
                          const char *opt, int got, int want) {
  if (got == want)
    return 0;
  fprintf(stderr, "keepalive selftest: %s, %s: %s is %d, want %d\n", c->what,
          when, opt, got, want);
  return 1;
}

/* The core's mapping (ray_sock_set_keepalive): idle budget/2, interval
 * budget/6, both whole seconds of at least 1, three probes. */
static int expect_keepalive(const keepalive_case_t *c, const char *when,
                            int fd) {
  int failures = 0;
  /* BSD reports a set boolean option as its flag bit, not 1. */
  failures +=
      expect_sockopt(c, when, "SO_KEEPALIVE",
                     sockopt_int(fd, SOL_SOCKET, SO_KEEPALIVE) != 0, c->on);
  if (c->on) {
#ifdef TEST_TCP_KEEPIDLE
    failures += expect_sockopt(c, when, "the keepalive idle time",
                               sockopt_int(fd, IPPROTO_TCP, TEST_TCP_KEEPIDLE),
                               c->idle);
#endif
#ifdef TCP_KEEPINTVL
    failures +=
        expect_sockopt(c, when, "TCP_KEEPINTVL",
                       sockopt_int(fd, IPPROTO_TCP, TCP_KEEPINTVL), c->intvl);
#endif
#ifdef TCP_KEEPCNT
    failures +=
        expect_sockopt(c, when, "TCP_KEEPCNT",
                       sockopt_int(fd, IPPROTO_TCP, TCP_KEEPCNT), c->cnt);
#endif
  }
#if defined(TCP_USER_TIMEOUT)
  failures += expect_sockopt(c, when, "TCP_USER_TIMEOUT",
                             sockopt_int(fd, IPPROTO_TCP, TCP_USER_TIMEOUT),
                             c->user_timeout_ms);
#elif defined(TCP_RXT_CONNDROPTIME) /* macOS: whole seconds */
  failures += expect_sockopt(c, when, "TCP_RXT_CONNDROPTIME",
                             sockopt_int(fd, IPPROTO_TCP, TCP_RXT_CONNDROPTIME),
                             c->user_timeout_ms / 1000);
#endif
  return failures;
}

/* --keepalive-selftest HOST PORT: connect to `driver --serve` with each
 * keepalive choice and read the socket options back, before and after
 * q_conn_attach, against the core's mapping. Mirrors the core's
 * test_ipc_keepalive_sockopts. */
static int run_keepalive_selftest(const char *host, int port) {
  static const keepalive_case_t cases[] = {
      /* q_connect: the core's 60 s default, no user timeout. */
      {"q_connect", Q_KEEPALIVE_AUTO, 1, 30, 10, 3, 0},
      /* A 4 s budget: 4000/6000 truncates to 0 and the core raises it to 1. */
      {"a 4000 ms budget", 4000, 1, 2, 1, 3, 4000},
      {"Q_KEEPALIVE_OFF", Q_KEEPALIVE_OFF, 0, 0, 0, 0, 0},
  };
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  ray_poll_t *poll = rt ? ray_poll_create() : NULL;
  if (poll == NULL) {
    fprintf(stderr, "keepalive selftest: failed to create runtime/poll\n");
    if (rt)
      ray_runtime_destroy(rt);
    return 1;
  }

  int failures = 0;
  for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++) {
    const keepalive_case_t *c = &cases[i];
    int fd = c->keepalive_ms == Q_KEEPALIVE_AUTO
                 ? q_connect(host, port, "", "", 5000)
                 : q_connect_opts(host, port, "", "", 5000, c->keepalive_ms);
    if (fd < 0) {
      fprintf(stderr, "keepalive selftest: %s: cannot connect to %s:%d (%d)\n",
              c->what, host, port, fd);
      failures++;
      continue;
    }
    failures += expect_keepalive(c, "connected", fd);
    int64_t id = q_conn_attach(poll, fd);
    if (id < 0) {
      fprintf(stderr, "keepalive selftest: %s: q_conn_attach failed\n",
              c->what);
      q_close(fd);
      failures++;
      continue;
    }
    failures += expect_keepalive(c, "attached", fd);

    if (c->keepalive_ms > 0) {
      /* The link still answers with the options set. */
      ray_t *msg = ray_str("(+ 1 2)", 7);
      ray_t *r = q_conn_send(poll, id, msg);
      if (r == NULL || r->type != -RAY_I64 || r->i64 != 3) {
        char s[256];
        fmt_into(r, s, sizeof s);
        fprintf(stderr, "keepalive selftest: %s: (+ 1 2) answered %s\n",
                c->what, s);
        failures++;
      }
      release_any(r);
      ray_release(msg);
    }
  }

  /* Closes every attached connection. */
  ray_poll_destroy(poll);
  ray_runtime_destroy(rt);
  printf("keepalive selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* Send a q expression and return the raw response body to free(), or NULL. */
static uint8_t *q_fetch(int fd, const char *expr, int64_t *len,
                        int *compressed) {
  char err[128] = {0};
  ray_t *msg = ray_str(expr, strlen(expr));
  uint8_t *req = NULL, *resp = NULL;
  int64_t req_len = 0;
  int rc = q_encode(msg, &req, &req_len, err, sizeof err);
  ray_release(msg);
  if (rc == 0) {
    rc = q_exchange(fd, req, req_len, &resp, len, compressed, err, sizeof err);
    free(req);
  }
  if (rc < 0) {
    fprintf(stderr, "cols selftest: %s: %s\n", expr, err);
    return NULL;
  }
  return resp;
}

/* --cols-selftest HOST PORT: q_decode_cols over bytes real q serialized,
 * against q_decode of the same projection made by q (cols#t). */
static int run_cols_selftest(const char *host, int port) {
  int failures = 0;
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  int fd = q_connect(host, port, "", "", 5000);
  if (rt == NULL || fd < 0) {
    fprintf(stderr, "cols selftest: cannot reach q at %s:%d\n", host, port);
    if (rt)
      ray_runtime_destroy(rt);
    return 1;
  }

  /* Every q type q_decode reads (a timespan too where the core has TIMESPAN;
   * otherwise it is skipped, not kept), with the
   * attributes an HDB carries. Columns are listed out of table order. */
  static const char *setup =
      "t:([] date:2024.01.15 2024.01.15 2024.01.16; sym:`p#`a`a`b; "
      "id:`s#1 2 3; str:(\"ab\";enlist \"c\";\"\"); mx:(1;`a;\"x\"); "
      "b:101b; x:0x0102ff; h:(1h;0Nh;3h); i:(1i;2i;0Ni); e:(1.5e;0Ne;2.5e); "
      "px:1.5 0n 3.5; c:\"xyz\"; m:(2024.01m;2024.02m;0Nm); "
      "u:(09:30;09:31;0Nu); v:(09:30:00;09:30:01;0Nv); "
      "tm:(09:30:00.000;09:30:00.001;0Nt); "
      "z:(2024.01.15T09:30:00.000;0Nz;2024.01.16T00:00:00.000); "
      "ts:2024.01.15D09:30:00+0D00:00:01*til 3; "
      "span:(0D00:00:01;0D00:00:02;0Nn); "
      "g:\"G\"$(\"d49f18a4-1969-49e8-9b8a-6bb9a4832eea\";\"\";"
      "\"00000000-0000-0000-0000-000000000001\"));"
      "kt:`id xkey t; big:1000#t; 1b";
  static const struct {
    const char *what, *full, *proj;
    const char *names[5];
    int n;
  } cases[] = {
#if Q_HAVE_TIMESPAN
      {"q table", "t", "`str`date`px`sym`span#t",
       {"str", "date", "px", "sym", "span"}, 5},
#else
      /* span is in the table but not kept: a core without TIMESPAN skips it */
      {"q table", "t", "`str`date`px`sym#t", {"str", "date", "px", "sym"}, 4},
#endif
      {"q keyed table", "kt", "(key kt)!`px`str#value kt", {"px", "str"}, 2},
  };

  int64_t len = 0, full_len = 0, proj_len = 0;
  int cz = 0, full_cz = 0, proj_cz = 0;
  char err[128] = {0};
  uint8_t *ok = q_fetch(fd, setup, &len, &cz);
  ray_t *okv = ok ? q_decode(ok, len, cz, err, sizeof err) : NULL;
  if (okv == NULL || RAY_IS_ERR(okv)) {
    char s[256];
    fmt_into(okv, s, sizeof s);
    fprintf(stderr, "cols selftest: q setup failed: %s %s\n", s, err);
    failures++;
  }
  release_any(okv);
  free(ok);

  for (size_t i = 0; failures == 0 && i < sizeof cases / sizeof cases[0]; i++) {
    uint8_t *full = q_fetch(fd, cases[i].full, &full_len, &full_cz);
    uint8_t *proj = q_fetch(fd, cases[i].proj, &proj_len, &proj_cz);
    if (full == NULL || proj == NULL)
      failures++;
    else
      failures +=
          expect_cols(cases[i].what, full, full_len, full_cz, cases[i].names,
                      cases[i].n, proj, proj_len, proj_cz);
    free(full);
    free(proj);
  }

  /* A compressed message: q's own -18! output, header and all. */
  if (failures == 0) {
    uint8_t *z = q_fetch(fd, "-18!big", &len, &cz);
    ray_t *zv = z ? q_decode(z, len, cz, err, sizeof err) : NULL;
    uint8_t *proj = q_fetch(fd, "`str`px#big", &proj_len, &proj_cz);
    const char *str_px[] = {"str", "px"};
    if (zv == NULL || RAY_IS_ERR(zv) || zv->type != RAY_U8 || zv->len < 9 ||
        ((uint8_t *)ray_data(zv))[2] != 1 || proj == NULL) {
      fprintf(stderr, "cols selftest: q did not return a compressed table\n");
      failures++;
    } else {
      uint8_t *msg = (uint8_t *)ray_data(zv);
      failures += expect_cols("q compressed table", msg + 8, zv->len - 8, 1,
                              str_px, 2, proj, proj_len, proj_cz);
    }
    release_any(zv);
    free(z);
    free(proj);
  }

  q_close(fd);
  ray_runtime_destroy(rt);
  printf("cols selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* ---- frame limits --------------------------------------------------- */

/* A long vector past the listener's 256 MiB limit and under the client's
 * 2 GiB: 300 MiB in runs of a thousand equal elements, so it compresses to a
 * few MiB yet a copy decompression zeroed or misplaced shows. The last
 * element breaks the pattern, so a vector cut short shows too. */
#define BIG_LONGS ((int64_t)300 * 1024 * 1024 / 8)
#define BIG_LAST 42

static int64_t big_elem(int64_t i, int64_t n) {
  return i == n - 1 ? BIG_LAST : 1 + (i / 1000) % 250;
}

/* (`upd;...): a list of two whose first item is the symbol upd. */
static const uint8_t UPD_PREFIX[] = {0, 0, 2, 0, 0, 0, 0xF5, 'u', 'p', 'd', 0};

/* (`count;...), which the listener evaluates to the vector's length. */
static const uint8_t COUNT_PREFIX[] = {0,   0,   2,   0,   0,   0, 0xF5,
                                       'c', 'o', 'u', 'n', 't', 0};

/* A RESPONSE carrying the identity. */
static const uint8_t IDENTITY_REPLY[] = {1, 2, 0, 0, 10, 0, 0, 0, 101, 0};

/* q's compression, as q_decompress reads it. A flag byte leads every 8
 * items, and an item is a literal byte or a back-reference: the xor of the
 * byte pair it repeats, which keys the pair table both sides rebuild the same
 * way, then how many bytes past the pair to copy. Writes the uncompressed
 * message size and the stream to `out`, which holds len + len / 8 + 16
 * bytes, and returns the bytes written. */
static int64_t q_compress(const uint8_t *in, int64_t len, uint8_t *out) {
  uint32_t table[256] = {0};
  uint32_t total = (uint32_t)(len + (int64_t)sizeof(test_q_header_t));
  memcpy(out, &total, sizeof total);
  int64_t s = 0, p = 0, d = 4, flags = 0;
  int bit = 0;
  while (s < len) {
    if (bit == 0) {
      flags = d++;
      out[flags] = 0;
      bit = 1;
    }
    int64_t r = s + 1 < len ? table[in[s] ^ in[s + 1]] : 0;
    int ref =
        s + 1 < len && r + 1 < s && in[r] == in[s] && in[r + 1] == in[s + 1];
    int64_t n = 0;
    if (ref) {
      while (n < 255 && s + 2 + n < len && in[r + 2 + n] == in[s + 2 + n])
        n++;
      out[flags] |= (uint8_t)bit;
      out[d++] = in[s] ^ in[s + 1];
      out[d++] = (uint8_t)n;
      s += 2;
    } else {
      out[d++] = in[s++];
    }
    for (; p < s - 1; p++)
      table[in[p] ^ in[p + 1]] = (uint32_t)p;
    if (ref) {
      s += n;
      p = s;
    }
    bit = bit == 128 ? 0 : bit * 2;
  }
  return d;
}

/* A message: the header, `body` (compressed when asked), then `tail` as is.
 * The tail is how a test queues a RESPONSE behind the frame under test.
 * Returns the message to free(), or NULL. */
static uint8_t *test_message(uint8_t msgtype, const uint8_t *body,
                             int64_t body_len, int compress,
                             const uint8_t *tail, int64_t tail_len,
                             int64_t *len) {
  int64_t hdr = (int64_t)sizeof(test_q_header_t);
  int64_t cap = hdr + body_len + (compress ? body_len / 8 + 16 : 0) + tail_len;
  uint8_t *buf = (uint8_t *)malloc((size_t)cap);
  if (buf == NULL)
    return NULL;
  int64_t n = body_len;
  if (compress)
    n = q_compress(body, body_len, buf + hdr);
  else
    memcpy(buf + hdr, body, (size_t)body_len);
  test_q_header_t h = {.endianness = 1,
                       .msgtype = msgtype,
                       .compressed = (uint8_t)compress,
                       .size = (uint32_t)(hdr + n)};
  memcpy(buf, &h, sizeof h);
  if (tail_len > 0)
    memcpy(buf + hdr + n, tail, (size_t)tail_len);
  *len = hdr + n + tail_len;
  return buf;
}

/* `prefix` then a vector of `longs` longs in big_elem's pattern. The vector
 * alone, a response's body, starts prefix_len bytes in. */
static uint8_t *call_body(const uint8_t *prefix, size_t prefix_len,
                          int64_t longs, int64_t *len) {
  int64_t n = (int64_t)prefix_len + 6 + longs * 8;
  uint8_t *b = (uint8_t *)malloc((size_t)n);
  if (b == NULL)
    return NULL;
  memcpy(b, prefix, prefix_len);
  uint8_t *v = b + prefix_len;
  uint32_t count = (uint32_t)longs;
  v[0] = 7; /* long vector, no attribute */
  v[1] = 0;
  memcpy(v + 2, &count, sizeof count);
  for (int64_t i = 0; i < longs; i++) {
    int64_t x = big_elem(i, longs);
    memcpy(v + 6 + 8 * i, &x, sizeof x);
  }
  *len = n;
  return b;
}

static int is_big_vector(ray_t *v) {
  if (v == NULL || RAY_IS_ERR(v) || v->type != RAY_I64 ||
      ray_len(v) != BIG_LONGS)
    return 0;
  const int64_t *x = (const int64_t *)ray_data(v);
  for (int64_t i = 0; i < BIG_LONGS; i++)
    if (x[i] != big_elem(i, BIG_LONGS))
      return 0;
  return 1;
}

/* An async (`upd;v) cut to half, with `tail` behind it. Compressed, the
 * decompression runs out of input and the decode is NULL. Plain, the vector
 * runs past the frame and the decode is an error object. */
static uint8_t *truncated_push(int compress, const uint8_t *tail,
                               int64_t tail_len, int64_t *len) {
  uint8_t body[sizeof UPD_PREFIX + 6 + 8 * 1000] = {0};
  memcpy(body, UPD_PREFIX, sizeof UPD_PREFIX);
  uint8_t *v = body + sizeof UPD_PREFIX;
  uint32_t count = 1000;
  v[0] = 7;
  memcpy(v + 2, &count, sizeof count);
  for (int i = 0; i < 1000; i++)
    v[6 + 8 * i] = (uint8_t)(i % 7);
  int64_t full = 0;
  uint8_t *msg =
      test_message(0, body, (int64_t)sizeof body, compress, NULL, 0, &full);
  if (msg == NULL)
    return NULL;
  int64_t hdr = (int64_t)sizeof(test_q_header_t);
  int64_t cut = hdr + (full - hdr) / 2;
  uint32_t size = (uint32_t)cut;
  memcpy(msg + 4, &size, sizeof size);
  uint8_t *out = (uint8_t *)realloc(msg, (size_t)(cut + tail_len));
  if (out == NULL) {
    free(msg);
    return NULL;
  }
  if (tail_len > 0)
    memcpy(out + cut, tail, (size_t)tail_len);
  *len = cut + tail_len;
  return out;
}

/* Fork a peer on sv[1] that writes `out`, then reads until the other end
 * closes and answers nothing. A RESPONSE the test needs is queued in `out`,
 * since a response need not wait for its request. What it reads goes to
 * `report` unless that is -1. Returns its pid, or -1. */
static pid_t reporting_peer(int sv[2], const uint8_t *out, int64_t len,
                            int report) {
  pid_t pid = fork();
  if (pid == 0) {
    signal(SIGPIPE, SIG_IGN);
    close(sv[0]);
    for (int64_t sent = 0; sent < len;) {
      ssize_t n = send(sv[1], out + sent, (size_t)(len - sent), 0);
      if (n < 0 && errno == EINTR)
        continue;
      if (n <= 0)
        _exit(0);
      sent += n;
    }
    uint8_t sink[4096];
    ssize_t n;
    while ((n = recv(sv[1], sink, sizeof sink, 0)) > 0)
      if (report >= 0 && write(report, sink, (size_t)n) != n)
        _exit(1);
    _exit(0);
  }
  close(sv[1]);
  return pid;
}

static pid_t fake_peer(int sv[2], const uint8_t *out, int64_t len) {
  return reporting_peer(sv, out, len, -1);
}

/* The plain client reads `msg`, a RESPONSE holding the big vector, through
 * q_exchange and q_decode. */
static int plain_client_reads_big(const uint8_t *msg, int64_t len,
                                  const char *what) {
  int sv[2];
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0) {
    perror("frame-limit selftest: socketpair");
    return 1;
  }
  pid_t pid = fake_peer(sv, msg, len);
  uint8_t req[] = {1, 1, 0, 0, 10, 0, 0, 0, 101, 0};
  uint8_t *resp = NULL;
  int64_t resp_len = 0;
  int compressed = 0;
  char err[128] = {0};
  ray_t *r = NULL;
  if (q_exchange(sv[0], req, sizeof req, &resp, &resp_len, &compressed, err,
                 sizeof err) == 0)
    r = q_decode(resp, resp_len, compressed, err, sizeof err);
  int failed = !is_big_vector(r);
  if (failed)
    fprintf(stderr, "frame-limit selftest: plain client, %s: %s\n", what,
            err[0] ? err : "wrong vector");
  release_any(r);
  free(resp);
  close(sv[0]);
  if (pid > 0)
    waitpid(pid, NULL, 0);
  return failed;
}

/* Attach a connection whose peer writes `msg`, then make one sync round-trip,
 * which dispatches every frame queued before the RESPONSE at the end of
 * `msg`. Returns the round-trip's result, and in *open whether the
 * connection outlived it. */
static ray_t *attached_round_trip(ray_poll_t *poll, const uint8_t *msg,
                                  int64_t len, int *open) {
  int sv[2];
  *open = 0;
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0) {
    perror("frame-limit selftest: socketpair");
    return NULL;
  }
  pid_t pid = fake_peer(sv, msg, len);
  int64_t id = q_conn_attach(poll, sv[0]);
  ray_t *r = NULL;
  if (id < 0) {
    close(sv[0]);
  } else {
    ray_t *ask = ray_str("::", 2);
    /* A regression here can be an unbounded wait: let SIGALRM fail the run
     * instead of hanging it. */
    alarm(60);
    r = q_conn_send(poll, id, ask);
    alarm(0);
    ray_release(ask);
    *open = q_conn_is_handle(poll, id);
    q_conn_close(poll, id);
  }
  if (pid > 0)
    waitpid(pid, NULL, 0);
  return r;
}

/* An attached connection receives `body` pushed as an async frame, stays
 * open, and the bound upd sees the whole vector. */
static int attached_reads_big(ray_poll_t *poll, const uint8_t *body,
                              int64_t body_len, int compress,
                              const char *what) {
  int64_t len = 0;
  uint8_t *msg = test_message(0, body, body_len, compress, IDENTITY_REPLY,
                              sizeof IDENTITY_REPLY, &len);
  if (msg == NULL) {
    fprintf(stderr, "frame-limit selftest: %s: out of memory\n", what);
    return 1;
  }
  int open = 0;
  ray_t *r = attached_round_trip(poll, msg, len, &open);
  free(msg);
  ray_t *got = ray_eval_str("got");
  int failed = r == NULL || RAY_IS_ERR(r) || !open || !is_big_vector(got);
  if (failed)
    fprintf(stderr,
            "frame-limit selftest: attached, %s: upd did not see the whole "
            "vector\n",
            what);
  release_any(got);
  release_any(r);
  eval_setup("(set got %s)", "0");
  return failed;
}

/* An attached connection whose peer writes `msg` closes on it. */
static int attached_closes(ray_poll_t *poll, const uint8_t *msg, int64_t len,
                           const char *what) {
  int open = 0;
  ray_t *r = attached_round_trip(poll, msg, len, &open);
  int failed = r == NULL || !RAY_IS_ERR(r) || open;
  if (failed)
    fprintf(stderr, "frame-limit selftest: attached, %s stayed open\n", what);
  release_any(r);
  return failed;
}

/* The client side: frames on socketpairs, the peer a forked writer. */
static int frame_limit_client_checks(ray_poll_t *poll) {
  int failures = 0;
  int64_t body_len = 0;
  uint8_t *body =
      call_body(UPD_PREFIX, sizeof UPD_PREFIX, BIG_LONGS, &body_len);
  if (body == NULL) {
    fprintf(stderr, "frame-limit selftest: out of memory\n");
    return 1;
  }
  const uint8_t *vec = body + sizeof UPD_PREFIX;
  int64_t vec_len = body_len - (int64_t)sizeof UPD_PREFIX;
  for (int compress = 0; compress <= 1; compress++) {
    const char *what = compress ? "300 MiB compressed" : "300 MiB";
    int64_t len = 0;
    uint8_t *msg = test_message(2, vec, vec_len, compress, NULL, 0, &len);
    failures += msg ? plain_client_reads_big(msg, len, what) : 1;
    free(msg);
    failures += attached_reads_big(poll, body, body_len, compress, what);
  }
  free(body);

  /* The most a classic header can declare is past the client limit too. */
  uint8_t past_limit[sizeof(test_q_header_t) + sizeof IDENTITY_REPLY] = {
      1, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF};
  memcpy(past_limit + sizeof(test_q_header_t), IDENTITY_REPLY,
         sizeof IDENTITY_REPLY);
  failures += attached_closes(poll, past_limit, (int64_t)sizeof past_limit,
                              "a 4 GiB header");

  for (int compress = 0; compress <= 1; compress++) {
    int64_t cut_len = 0;
    uint8_t *cut = truncated_push(compress, IDENTITY_REPLY,
                                  (int64_t)sizeof IDENTITY_REPLY, &cut_len);
    failures += cut ? attached_closes(poll, cut, cut_len,
                                      compress ? "a compressed push cut short"
                                               : "a push cut short")
                    : 1;
    free(cut);
  }

  /* The decompression cap on its own, apart from a malformed stream: a valid
   * compressed long atom, 9 bytes, decodes at a cap of 9 and is refused at 8,
   * before anything is allocated for it. */
  uint8_t atom[9] = {0xF9};
  uint8_t packed[32];
  int64_t packed_len = q_compress(atom, (int64_t)sizeof atom, packed);
  for (int64_t cap = 9; cap >= 8; cap--) {
    char err[128] = {0};
    ray_t *r = q_decode_bounded(packed, packed_len, 1, cap, err, sizeof err);
    int decoded =
        r != NULL && !RAY_IS_ERR(r) && r->type == -RAY_I64 && r->i64 == 0;
    if (decoded != (cap == 9)) {
      fprintf(stderr,
              "frame-limit selftest: a 9-byte compressed atom at a cap of "
              "%lld: %s\n",
              (long long)cap, decoded ? "decoded" : err);
      failures++;
    }
    release_any(r);
  }
  return failures;
}

/* Send (`count;v), v of `longs` longs, to the listener on fd as a compressed
 * sync request, and return its decoded reply. */
static ray_t *listener_count(int fd, int64_t longs, char *err, size_t errlen) {
  int64_t body_len = 0, len = 0;
  uint8_t *body =
      call_body(COUNT_PREFIX, sizeof COUNT_PREFIX, longs, &body_len);
  uint8_t *msg =
      body ? test_message(1, body, body_len, 1, NULL, 0, &len) : NULL;
  free(body);
  uint8_t *resp = NULL;
  int64_t resp_len = 0;
  int compressed = 0;
  ray_t *r = NULL;
  if (msg != NULL &&
      q_exchange(fd, msg, len, &resp, &resp_len, &compressed, err, errlen) == 0)
    r = q_decode(resp, resp_len, compressed, err, errlen);
  free(msg);
  free(resp);
  return r;
}

/* A compressed request a few MiB on the wire that decompresses past 256 MiB
 * is refused before it is evaluated: the reply is an error, not the count. A
 * small request of the same shape is counted first, so the refusal is the
 * limit's and not a malformed frame's. */
static int listener_refuses_big_compressed(const char *host, int port) {
  int fd = q_connect(host, port, "", "", 5000);
  if (fd < 0) {
    fprintf(stderr, "frame-limit selftest: cannot reach %s:%d\n", host, port);
    return 1;
  }
  int failures = 0;
  char err[128] = {0};
  ray_t *r = listener_count(fd, 1000, err, sizeof err);
  if (r == NULL || RAY_IS_ERR(r) || r->type != -RAY_I64 || r->i64 != 1000) {
    fprintf(stderr,
            "frame-limit selftest: listener did not count a small compressed "
            "request: %s\n",
            err);
    failures++;
  }
  release_any(r);
  err[0] = '\0';
  r = listener_count(fd, BIG_LONGS, err, sizeof err);
  if (r == NULL || !RAY_IS_ERR(r)) {
    fprintf(stderr,
            "frame-limit selftest: listener took a request decompressing to "
            "300 MiB: %s\n",
            r == NULL ? err : "it answered the count");
    failures++;
  }
  release_any(r);
  q_close(fd);
  return failures;
}

/* The listener side, against driver --serve: a connection it accepted keeps
 * the 256 MiB limit, and an undecodable push there is dropped, not fatal. */
static int frame_limit_listener_checks(const char *host, int port) {
  int failures = 0;
  int fd = q_connect(host, port, "", "", 5000);
  if (fd < 0) {
    fprintf(stderr, "frame-limit selftest: cannot reach %s:%d\n", host, port);
    return 1;
  }
  test_q_header_t big = {
      .endianness = 1, .msgtype = 1, .size = (uint32_t)((int64_t)300 << 20)};
  uint8_t b = 0;
  ssize_t got = send(fd, &big, sizeof big, 0) == (ssize_t)sizeof big
                    ? recv(fd, &b, 1, 0)
                    : 1;
  /* Closed is EOF or a reset; a timeout means it waits for the body. */
  if (got > 0 || (got < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))) {
    fprintf(stderr, "frame-limit selftest: listener took a 300 MiB request\n");
    failures++;
  }
  q_close(fd);

  failures += listener_refuses_big_compressed(host, port);

  fd = q_connect(host, port, "", "", 5000);
  int64_t cut_len = 0;
  uint8_t *cut = truncated_push(1, NULL, 0, &cut_len);
  char err[128] = {0};
  ray_t *ask = ray_str("(+ 1 1)", 7);
  ray_t *r = NULL;
  if (fd >= 0 && cut != NULL &&
      send(fd, cut, (size_t)cut_len, 0) == (ssize_t)cut_len)
    r = q_send(fd, ask, err, sizeof err);
  if (r == NULL || RAY_IS_ERR(r)) {
    fprintf(stderr,
            "frame-limit selftest: listener closed on an undecodable push: "
            "%s\n",
            err);
    failures++;
  }
  release_any(r);
  ray_release(ask);
  free(cut);
  if (fd >= 0)
    q_close(fd);
  return failures;
}

/* One q_conn_send_ex round-trip on a connection whose peer writes `msg`
 * (NULL: the peer hangs up without writing; a recv timeout of `timeout_ms`
 * when > 0) and checks what comes back: an error or not, its code (NULL: any),
 * whether it is local, and whether the handle outlived it. q_conn_send must
 * return the same thing on a second, identical exchange. */
static int send_origin_case(ray_poll_t *poll, const char *what,
                            const uint8_t *msg, int64_t len, int timeout_ms,
                            int want_err, const char *want_code,
                            int want_local, int want_open) {
  int failures = 0;
  for (int pass = 0; pass < 2; pass++) {
    int sv[2];
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0) {
      perror("send origin selftest: socketpair");
      return 1;
    }
    pid_t pid = -1;
    if (msg != NULL)
      pid = fake_peer(sv, msg, len);
    else if (timeout_ms <= 0)
      close(sv[1]);
    if (timeout_ms > 0) {
      struct timeval tv = {.tv_sec = 0, .tv_usec = timeout_ms * 1000};
      setsockopt(sv[0], SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    }
    int64_t id = q_conn_attach(poll, sv[0]);
    if (id < 0) {
      fprintf(stderr, "send origin selftest: %s: attach failed\n", what);
      close(sv[0]);
      if (msg == NULL && timeout_ms > 0)
        close(sv[1]);
      if (pid > 0)
        waitpid(pid, NULL, 0);
      return failures + 1;
    }
    ray_t *ask = ray_str("::", 2);
    int local = -1;
    alarm(30);
    ray_t *r = pass == 0 ? q_conn_send_ex(poll, id, ask, &local)
                         : q_conn_send(poll, id, ask);
    alarm(0);
    ray_release(ask);
    int open = q_conn_is_handle(poll, id);
    int is_err = r != NULL && RAY_IS_ERR(r);
    const char *code = is_err ? ray_err_code(r) : "";
    int bad = r == NULL || is_err != want_err || open != want_open ||
              (want_code != NULL && strcmp(code, want_code) != 0) ||
              (pass == 0 && local != want_local);
    if (bad) {
      fprintf(stderr,
              "send origin selftest: %s (%s): error=%d code=%s local=%d "
              "open=%d; want error=%d code=%s local=%d open=%d\n",
              what, pass == 0 ? "q_conn_send_ex" : "q_conn_send", is_err,
              code, local, open, want_err, want_code ? want_code : "*",
              want_local, want_open);
      failures++;
    }
    release_any(r);
    q_conn_close(poll, id);
    if (msg == NULL && timeout_ms > 0)
      close(sv[1]);
    if (pid > 0)
      waitpid(pid, NULL, 0);
  }
  return failures;
}

/* Whether the frame `m` is in the form its case asked for: its header says
 * compressed when `compress` is set, and a compressed body opens with the
 * uncompressed size q_compress wrote (the body plus the header). Returns 1
 * when it is not, so a case cannot pass on a frame never compressed. */
static int check_frame_form(const uint8_t *m, int64_t body_len, int compress,
                            const char *what) {
  test_q_header_t h;
  uint32_t size = 0;
  memcpy(&h, m, sizeof h);
  if (h.compressed != (compress ? 1 : 0)) {
    fprintf(stderr,
            "send origin selftest: %s: header compressed=%d, want %d\n", what,
            h.compressed, compress ? 1 : 0);
    return 1;
  }
  if (compress) {
    memcpy(&size, m + sizeof h, sizeof size);
    if (size != (uint32_t)(body_len + (int64_t)sizeof h)) {
      fprintf(stderr,
              "send origin selftest: %s: compressed size %u, want %lld\n",
              what, (unsigned)size, (long long)(body_len + sizeof h));
      return 1;
    }
  }
  return 0;
}

/* --send-origin-selftest: q_conn_send_ex tells the peer's answer, an error
 * included, from this module's own errors, whatever the error's code. The
 * peers are forked fakes on a socketpair writing synthetic frames. */
static int run_send_origin_selftest(void) {
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  ray_poll_t *poll = rt ? ray_poll_create() : NULL;
  if (poll == NULL) {
    fprintf(stderr, "send origin selftest: failed to create runtime/poll\n");
    if (rt)
      ray_runtime_destroy(rt);
    return 1;
  }
  int failures = 0;
  int64_t len = 0;
  uint8_t *m;

  /* the peer answers a value */
  failures += send_origin_case(poll, "value", IDENTITY_REPLY,
                               sizeof IDENTITY_REPLY, 0, 0, NULL, 0, 1);

  /* the peer signals errors whose text is one of this module's codes */
  static const char *const peer_codes[] = {"io", "timeout", "handle", "empty"};
  for (size_t i = 0; i < sizeof peer_codes / sizeof *peer_codes; i++) {
    uint8_t body[16] = {0x80};
    size_t n = strlen(peer_codes[i]);
    memcpy(body + 1, peer_codes[i], n + 1);
    for (int compress = 0; compress < 2; compress++) {
      m = test_message(2, body, (int64_t)n + 2, compress, NULL, 0,
                       &len);
      char what[64];
      snprintf(what, sizeof what, "peer '%s%s", peer_codes[i],
               compress ? ", compressed" : "");
      if (m == NULL) {
        failures++;
        continue;
      }
      failures += check_frame_form(m, (int64_t)n + 2, compress, what);
      failures += send_origin_case(poll, what, m, len, 0, 1, peer_codes[i], 0,
                                   1);
      free(m);
    }
  }

  /* An error frame with no terminating NUL does not decode, plain or
   * compressed: local. A compressed frame's text is not scanned for the NUL,
   * so the decoder's refusal is what makes it local.
   *
   * A frame that is only the error type byte: plain, it does not decode and is
   * local; compressed, the decoder reads it as a malformed error frame, and
   * the classification takes the type byte, so it is the peer's answer. */
  static const uint8_t unterminated[] = {0x80, 'i', 'o'};
  static const uint8_t type_only[] = {0x80};
  for (int compress = 0; compress < 2; compress++) {
    char what[80];
    snprintf(what, sizeof what, "unterminated error frame%s",
             compress ? ", compressed" : "");
    m = test_message(2, unterminated, sizeof unterminated, compress, NULL, 0,
                     &len);
    if (m == NULL) {
      failures++;
    } else {
      failures += check_frame_form(m, sizeof unterminated, compress, what);
      failures += send_origin_case(poll, what, m, len, 0, 1, NULL, 1, 1);
    }
    free(m);

    snprintf(what, sizeof what, "type-only error frame%s",
             compress ? ", compressed" : "");
    m = test_message(2, type_only, sizeof type_only, compress, NULL, 0, &len);
    if (m == NULL) {
      failures++;
    } else {
      failures += check_frame_form(m, sizeof type_only, compress, what);
      failures += send_origin_case(poll, what, m, len, 0, 1, NULL,
                                   compress ? 0 : 1, 1);
    }
    free(m);
  }

  /* a long vector that claims 5 items and carries none: local */
  static const uint8_t short_vec[] = {7, 0, 5, 0, 0, 0};
  m = test_message(2, short_vec, sizeof short_vec, 0, NULL, 0,
                   &len);
  failures += m ? send_origin_case(poll, "truncated vector", m, len, 0, 1,
                                   NULL, 1, 1)
                : 1;
  free(m);

  /* an error frame with bytes after it does not decode: local */
  static const uint8_t trailing[] = {0x80, 'i', 'o', 0, 1};
  m = test_message(2, trailing, sizeof trailing, 0, NULL, 0,
                   &len);
  failures += m ? send_origin_case(poll, "error frame with trailing bytes", m,
                                   len, 0, 1, NULL, 1, 1)
                : 1;
  free(m);

  /* a RESPONSE with no body: local `empty` */
  static const uint8_t empty_reply[] = {1, 2, 0, 0, 8, 0, 0, 0};
  failures += send_origin_case(poll, "empty response", empty_reply,
                               sizeof empty_reply, 0, 1, "empty", 1, 1);

  /* the peer hangs up before it answers: local `io`, handle gone */
  failures += send_origin_case(poll, "peer closed", NULL, 0, 0, 1, "io", 1, 0);

  /* the peer never answers: local `timeout`, handle gone */
  failures +=
      send_origin_case(poll, "silent peer", NULL, 0, 200, 1, "timeout", 1, 0);

  /* not a connection at all: local `handle`, *local written; NULL allowed */
  ray_t *ask = ray_str("::", 2);
  int local = -1;
  ray_t *r = q_conn_send_ex(poll, 123456, ask, &local);
  if (r == NULL || !RAY_IS_ERR(r) || strcmp(ray_err_code(r), "handle") != 0 ||
      local != 1) {
    fprintf(stderr, "send origin selftest: bad handle: local=%d\n", local);
    failures++;
  }
  release_any(r);
  r = q_conn_send_ex(poll, 123456, ask, NULL);
  if (r == NULL || !RAY_IS_ERR(r) || strcmp(ray_err_code(r), "handle") != 0) {
    fprintf(stderr, "send origin selftest: bad handle, NULL local\n");
    failures++;
  }
  release_any(r);
  r = q_conn_send_ex(NULL, 0, ask, &local);
  if (r == NULL || !RAY_IS_ERR(r) || local != 1) {
    fprintf(stderr, "send origin selftest: NULL poll: local=%d\n", local);
    failures++;
  }
  release_any(r);
  ray_release(ask);

  ray_poll_destroy(poll);
  ray_runtime_destroy(rt);
  printf("send origin selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* --frame-limit-selftest HOST PORT: a connection rayforce-q opened takes
 * frames up to 2 GiB and closes on a push it cannot decode. One the listener
 * at HOST:PORT accepted keeps 256 MiB and survives such a push. */
static int run_frame_limit_selftest(const char *host, int port) {
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  ray_poll_t *poll = rt ? ray_poll_create() : NULL;
  if (poll == NULL) {
    fprintf(stderr, "frame-limit selftest: failed to create runtime/poll\n");
    if (rt)
      ray_runtime_destroy(rt);
    return 1;
  }
  eval_setup("(set upd (fn [x] (set got x)))", NULL);
  eval_setup("(set got %s)", "0");
  int failures = frame_limit_client_checks(poll);
  failures += frame_limit_listener_checks(host, port);
  ray_poll_destroy(poll);
  ray_runtime_destroy(rt);
  printf("frame-limit selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* ---- hooks across runtime teardown -------------------------------------- */

/* A TCP port nobody listens on right now. */
static int free_tcp_port(void) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in a = {0};
  a.sin_family = AF_INET;
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t l = sizeof a;
  int port = 0;
  if (fd >= 0 && bind(fd, (struct sockaddr *)&a, sizeof a) == 0 &&
      getsockname(fd, (struct sockaddr *)&a, &l) == 0)
    port = ntohs(a.sin_port);
  if (fd >= 0)
    close(fd);
  return port;
}

static int tcp_connect_local(int port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in a = {0};
  a.sin_family = AF_INET;
  a.sin_port = htons((uint16_t)port);
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if (fd >= 0 && connect(fd, (struct sockaddr *)&a, sizeof a) < 0) {
    close(fd);
    return -1;
  }
  return fd;
}

/* Run the poll for about `ms`, in short slices. */
static void pump_poll(ray_poll_t *poll, int ms) {
  for (int i = 0; i < ms / 10; i++)
    ray_poll_run_for(poll, 10);
}

static int hooks_clear(void) {
  return !q_hook_installed(Q_HOOK_SYNC) && !q_hook_installed(Q_HOOK_ASYNC) &&
         !q_hook_installed(Q_HOOK_CLOSE) && !q_hook_installed(Q_HOOK_OPEN);
}

static int64_t eval_i64(const char *src) {
  ray_t *r = ray_eval_str(src);
  int64_t v = (r && !RAY_IS_ERR(r) && r->type == -RAY_I64) ? r->i64 : -1;
  release_any(r);
  return v;
}

/* Create / register / set hooks / destroy, then again, in one process. The
 * hooks live on the first runtime's heap: they must be released by the poll's
 * teardown while it is alive, and a second runtime must not see, call or
 * release them. */
static int run_hooks_teardown_selftest(void) {
  int failures = 0;
  signal(SIGPIPE, SIG_IGN);
  for (int round = 0; round < 3; round++) {
    ray_runtime_t *rt = ray_runtime_create(0, NULL);
    if (rt == NULL) {
      fprintf(stderr, "hooks teardown selftest: no runtime\n");
      return 1;
    }
    q_env_register();
    if (!hooks_clear()) {
      fprintf(stderr, "hooks teardown selftest: round %d starts with a hook "
                      "from the previous runtime\n", round);
      failures++;
    }
    /* replacing or clearing what an old runtime left must not touch its heap */
    q_hook_set(Q_HOOK_SYNC, NULL);
    q_hook_set(Q_HOOK_CLOSE, NULL);
    ray_poll_t *poll = ray_poll_create();
    if (poll == NULL) {
      fprintf(stderr, "hooks teardown selftest: no poll\n");
      return 1;
    }
    ray_runtime_set_poll(poll);
    int port = free_tcp_port();
    int cfd = -1;
    if (round < 2) {
      if (q_serve(poll, port) < 0) {
        fprintf(stderr, "hooks teardown selftest: cannot listen\n");
        return 1;
      }
      eval_setup("(set closed 0)", NULL);
      eval_setup("(.q.on 'sync (fn [r] r))", NULL);
      eval_setup("(.q.on 'close (fn [h] (set closed (+ closed 1))))", NULL);
      cfd = tcp_connect_local(port);
      if (cfd >= 0) {
        const uint8_t login[] = {'u', 3, 0};
        if (send(cfd, login, sizeof login, 0) != (ssize_t)sizeof login)
          failures++;
      }
      pump_poll(poll, 200); /* accept + handshake: an established connection */
    } else {
      /* no server, no connection: the hook is set on a bare poll */
      eval_setup("(.q.on 'sync (fn [r] r))", NULL);
    }
    if (!q_hook_installed(Q_HOOK_SYNC)) {
      fprintf(stderr, "hooks teardown selftest: hook not installed\n");
      failures++;
    }
    ray_poll_destroy(poll);
    ray_runtime_set_poll(NULL);
    if (!hooks_clear()) {
      fprintf(stderr, "hooks teardown selftest: round %d: poll teardown left "
                      "a hook set\n", round);
      failures++;
    }
    if (round < 2 && eval_i64("closed") != 1) {
      fprintf(stderr, "hooks teardown selftest: round %d: close hook ran %lld "
                      "times at teardown, want 1\n", round,
              (long long)eval_i64("closed"));
      failures++;
    }
    if (cfd >= 0)
      close(cfd);
    ray_runtime_destroy(rt);
  }

  /* A runtime destroyed with a hook still set and no teardown step: the next
   * one starts clean, and nothing releases the dead heap's object. */
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  q_env_register();
  eval_setup("(.q.on 'sync (fn [r] r))", NULL);
  ray_runtime_destroy(rt);
  rt = ray_runtime_create(0, NULL);
  q_env_register();
  if (!hooks_clear()) {
    fprintf(stderr, "hooks teardown selftest: a hook outlived its runtime\n");
    failures++;
  }
  q_hook_set(Q_HOOK_SYNC, NULL); /* would release the dead pointer */
  eval_setup("(.q.on 'sync (fn [r] r))", NULL);
  q_hooks_release();
  if (!hooks_clear())
    failures++;
  ray_runtime_destroy(rt);
  printf("hooks teardown selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* ---- a handler that closes its own connection ---------------------------- */

/* A q sync frame carrying the char vector `src`. */
static size_t str_frame(uint8_t *out, const char *src) {
  uint32_t n = (uint32_t)strlen(src);
  uint32_t total = 8 + 6 + n;
  uint8_t hdr[8] = {1, 1, 0, 0};
  memcpy(hdr + 4, &total, 4);
  memcpy(out, hdr, 8);
  out[8] = 10; /* char vector */
  out[9] = 0;
  memcpy(out + 10, &n, 4);
  memcpy(out + 14, src, n);
  return total;
}

/* Everything readable on `fd` now. */
static ssize_t drain_now(int fd, uint8_t *buf, size_t cap) {
  ssize_t got = 0;
  for (;;) {
    ssize_t n = recv(fd, buf + got, cap - (size_t)got, MSG_DONTWAIT);
    if (n <= 0)
      return got ? got : (n == 0 ? 0 : -1);
    got += n;
  }
}

/* Authentication must happen before a capability reply or an evaluation.
 * Drive the server's poll between each blocking client call: both run on this
 * thread, as in the other raw-socket selftests, so no extra runtime or Python
 * helper can hide a handshake failure. */
static int q_auth_login(ray_poll_t *poll, int port, const char *login,
                        int capability) {
  int fd = tcp_connect_local(port);
  if (fd < 0) return 0;
  uint8_t hello[512], reply = 0;
  size_t n = strlen(login);
  int ok = 0;
  if (n + 2 <= sizeof hello) {
    memcpy(hello, login, n);
    hello[n] = (uint8_t)capability;
    hello[n + 1] = 0;
    if (send(fd, hello, n + 2, 0) == (ssize_t)(n + 2)) {
      pump_poll(poll, 50);
      ssize_t got = recv(fd, &reply, 1, 0);
      ok = got == 1 && reply == (uint8_t)capability;
    }
  }
  close(fd);
  pump_poll(poll, 20);
  return ok;
}

static int q_auth_query_as(ray_poll_t *poll, int port, const char *login,
                           int restricted) {
  int fd = tcp_connect_local(port);
  if (fd < 0) return 1;
  size_t login_len = strlen(login);
  uint8_t hello[256];
  if (login_len + 2 > sizeof hello) {
    close(fd);
    return 1;
  }
  memcpy(hello, login, login_len);
  hello[login_len] = 3;
  hello[login_len + 1] = 0;
  uint8_t reply = 0, frame[128], response[512];
  int failed = 0;
  if (send(fd, hello, login_len + 2, 0) != (ssize_t)(login_len + 2))
    failed = 1;
  pump_poll(poll, 50);
  if (!failed && (recv(fd, &reply, 1, 0) != 1 || reply != 3)) failed = 1;
  size_t n = str_frame(frame, "(+ 40 2)");
  if (!failed && send(fd, frame, n, 0) != (ssize_t)n) failed = 1;
  pump_poll(poll, 100);
  ssize_t got = recv(fd, response, sizeof response, 0);
  if (!failed && got < 17) failed = 1;
  if (!failed && restricted) {
    if (response[8] != 128 || got < 37 ||
        memcmp(response + 9, "access: source text disabled", 28) != 0) {
      failed = 1;
    }
  } else if (!failed) {
    int64_t answer;
    memcpy(&answer, response + 9, sizeof answer);
    if (response[8] != 249 || answer != 42) failed = 1;
  }
  if (failed) fprintf(stderr, "q auth selftest: restricted=%d positive query failed\n", restricted);
  close(fd);
  pump_poll(poll, 20);
  return failed;
}

static int q_auth_query(ray_poll_t *poll, int port, int restricted) {
  return q_auth_query_as(poll, port, "alice:hunter2", restricted);
}

static int run_q_auth_selftest(void) {
#ifndef RAY_POLL_AUTH_API
  /* Without the public verifier, even an embedder that fills poll itself
   * gets refusal, not a second password implementation. */
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (!rt) return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (!poll) {
    ray_runtime_destroy(rt);
    return 1;
  }
  ray_runtime_set_poll(poll);
  int port = free_tcp_port();
  memcpy(poll->auth_secret, "hunter2", 8);
  int failures = q_serve_at(poll, "127.0.0.1", port) < 0 ||
                 q_auth_login(poll, port, "alice:hunter2", 3);
  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  q_hooks_release();
  printf("q auth selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
#else
  int failures = 0;
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (!rt) return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (poll) ray_runtime_set_poll(poll);
  int no_auth_port = free_tcp_port();
  if (!poll || q_serve_at(poll, "127.0.0.1", no_auth_port) < 0 ||
      !q_auth_login(poll, no_auth_port, "", 0)) {
    fprintf(stderr, "q auth selftest: no-password bare NUL rejected\n");
    failures++;
  }
  if (poll) ray_poll_auth_set(poll, "hunter2", false);
  if (!poll) {
    ray_runtime_destroy(rt);
    return 1;
  }
  int port = free_tcp_port();
  if (q_serve_at(poll, "127.0.0.1", port) < 0) {
    ray_poll_destroy(poll);
    ray_runtime_set_poll(NULL);
    ray_runtime_destroy(rt);
    return 1;
  }
  const struct { const char *login; int accept; } cases[] = {
      {"alice:wrong", 0}, {"alice:", 0}, {"alice", 0}, {"", 0},
      {"alice:hunter2", 1}, {":hunter2", 1}, {"hunter2", 1},
  };
  for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++) {
    int accepted = q_auth_login(poll, port, cases[i].login, 3);
    if (accepted != cases[i].accept) {
      fprintf(stderr, "q auth selftest: login case %zu accepted=%d expected=%d\n",
              i, accepted, cases[i].accept);
      failures++;
    }
  }
  failures += q_auth_query(poll, port, 0);
  ray_poll_auth_set(poll, "hunter2", true);
  if (!ray_poll_auth_restricted(poll)) {
    fprintf(stderr, "q auth selftest: restricted role not selected\n");
    failures++;
  }
  int restricted_port = free_tcp_port();
  if (q_serve_at(poll, "127.0.0.1", restricted_port) < 0) {
    failures++;
  } else {
    if (!q_auth_login(poll, restricted_port, "alice:wrong", 3)) {
      /* Expected rejection. */
    } else {
      fprintf(stderr, "q auth selftest: restricted wrong password accepted\n");
      failures++;
    }
    failures += q_auth_query(poll, restricted_port, 1);
  }
  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  q_hooks_release();
  printf("q auth selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
#endif
}


/* Log in on `fd` (no password set) and send (+ 40 2): 0 when 42 comes back. */
static int lp_query(ray_poll_t *poll, int fd) {
  const uint8_t hello[] = {'a', 3, 0};
  uint8_t reply = 0, frame[64], response[256];
  if (send(fd, hello, sizeof hello, 0) != (ssize_t)sizeof hello)
    return 1;
  pump_poll(poll, 50);
  if (recv(fd, &reply, 1, MSG_DONTWAIT) != 1 || reply != 3)
    return 1;
  size_t n = str_frame(frame, "(+ 40 2)");
  if (send(fd, frame, n, 0) != (ssize_t)n)
    return 1;
  pump_poll(poll, 100);
  ssize_t got = recv(fd, response, sizeof response, MSG_DONTWAIT);
  int64_t answer = 0;
  if (got < 17 || response[8] != 249)
    return 1;
  memcpy(&answer, response + 9, sizeof answer);
  return answer != 42;
}

/* q_serve_at's port range, q_serve_port's readback and a listener's close,
 * on loopback only. Port 0 needs Q_HAVE_LISTENER_PORT; without it, port 0
 * must be refused. */
static int run_listener_port_selftest(void) {
  int failures = 0;
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (!rt)
    return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (!poll) {
    ray_runtime_destroy(rt);
    return 1;
  }
  ray_runtime_set_poll(poll);
#define LP_FAIL(...)                                                           \
  do {                                                                         \
    fprintf(stderr, "listener port selftest: " __VA_ARGS__);                   \
    failures++;                                                                \
  } while (0)

  const int bad[] = {-1, 65536, INT_MAX, INT_MIN};
  for (size_t i = 0; i < sizeof bad / sizeof bad[0]; i++)
    if (q_serve_at(poll, "127.0.0.1", bad[i]) >= 0)
      LP_FAIL("port %d accepted\n", bad[i]);
  if (q_serve_at(NULL, "127.0.0.1", 0) >= 0)
    LP_FAIL("NULL poll accepted\n");
  if (q_serve_at(poll, "not-an-ip", 0) >= 0)
    LP_FAIL("bad host accepted for port 0\n");
  if (q_serve_port(NULL, 0) != -1 || q_serve_port(poll, -1) != -1 ||
      q_serve_port(poll, 1 << 20) != -1)
    LP_FAIL("a non-listener id answered a port\n");

  int fixed = free_tcp_port();
  int64_t fid = q_serve_at(poll, "127.0.0.1", fixed);
  if (fid < 0 || q_serve_port(poll, fid) != fixed)
    LP_FAIL("fixed port %d read back as %d\n", fixed, q_serve_port(poll, fid));

#if Q_HAVE_LISTENER_PORT
  int64_t a = q_serve_at(poll, "127.0.0.1", 0);
  int64_t b = q_serve_at(poll, "127.0.0.1", 0);
  int pa = q_serve_port(poll, a), pb = q_serve_port(poll, b);
  if (a < 0 || b < 0 || a == b || a == fid || b == fid)
    LP_FAIL("ids %lld %lld (fixed %lld)\n", (long long)a, (long long)b,
            (long long)fid);
  if (pa <= 0 || pb <= 0 || pa == pb || pa == fixed || pb == fixed)
    LP_FAIL("ports %d %d (fixed %d)\n", pa, pb, fixed);
#if Q_HAVE_LISTENER_AUTH
  /* A q listener carries the core's listener mark: the core reads its port
   * as q_serve_port does. (--listener-auth-selftest covers the setting.) */
  if (ray_poll_listener_port(poll, a) != pa)
    LP_FAIL("core reads q listener a's port as %d, not %d\n",
            ray_poll_listener_port(poll, a), pa);
#elif defined(RAY_POLL_LISTENER_AUTH_API)
  /* Built with Q_HAVE_LISTENER_AUTH 0 on a core that has the API: q_accept
   * reads no per-listener setting, so the core must refuse to take one. */
  if (ray_poll_listener_port(poll, a) != -1)
    LP_FAIL("core listener mark set on a q listener\n");
  if (ray_poll_listener_auth_set(poll, a, "pw", true) == RAY_OK)
    LP_FAIL("core accepted a per-listener setting for a q listener\n");
#endif
  int fa = pa > 0 ? tcp_connect_local(pa) : -1;
  int fb = pb > 0 ? tcp_connect_local(pb) : -1;
  if (fa < 0 || lp_query(poll, fa))
    LP_FAIL("no answer on port 0 listener a (%d)\n", pa);
  if (fb < 0 || lp_query(poll, fb))
    LP_FAIL("no answer on port 0 listener b (%d)\n", pb);
  /* Accepted connections are not q listeners. */
  for (uint32_t i = 0; i < poll->n_sels; i++)
    if ((int64_t)i != a && (int64_t)i != b && (int64_t)i != fid &&
        q_serve_port(poll, (int64_t)i) != -1)
      LP_FAIL("selector %u answered a port\n", i);

  /* Close a: its port is refused, the connection it accepted and the other
   * listener keep working. */
  if (a >= 0)
    ray_poll_deregister(poll, a);
  pump_poll(poll, 20);
  if (q_serve_port(poll, a) != -1)
    LP_FAIL("closed listener still answers a port\n");
  int again = pa > 0 ? tcp_connect_local(pa) : -1;
  if (again >= 0) {
    LP_FAIL("closed listener still accepts on %d\n", pa);
    close(again);
  }
  if (fa >= 0) {
    uint8_t frame[64], response[256];
    size_t n = str_frame(frame, "(+ 40 2)");
    int64_t answer = 0;
    ssize_t got = -1;
    if (send(fa, frame, n, 0) == (ssize_t)n) {
      pump_poll(poll, 100);
      got = recv(fa, response, sizeof response, MSG_DONTWAIT);
    }
    if (got >= 17)
      memcpy(&answer, response + 9, sizeof answer);
    if (got < 17 || response[8] != 249 || answer != 42)
      LP_FAIL("connection lost with its listener\n");
  }
  if (q_serve_port(poll, b) != pb)
    LP_FAIL("listener b lost its port\n");
  if (fa >= 0)
    close(fa);
  if (fb >= 0)
    close(fb);
  pump_poll(poll, 20);
#else
  if (q_serve_at(poll, "127.0.0.1", 0) >= 0)
    LP_FAIL("port 0 accepted without Q_HAVE_LISTENER_PORT\n");
#endif
#undef LP_FAIL
  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  q_hooks_release();
  printf("listener port selftest: %s (port 0 %s)\n", failures ? "FAIL" : "ok",
         Q_HAVE_LISTENER_PORT ? "supported" : "refused");
  return failures ? 1 : 0;
}
/* Per-listener password and role (#80), on loopback only. Without
 * Q_HAVE_LISTENER_AUTH there is nothing to check. */
static int run_listener_auth_selftest(void) {
#if !Q_HAVE_LISTENER_AUTH
  printf("listener auth selftest: skipped (core without per-listener auth)\n");
  return 0;
#else
  int failures = 0;
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (!rt)
    return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (!poll) {
    ray_runtime_destroy(rt);
    return 1;
  }
  ray_runtime_set_poll(poll);
#define LA_FAIL(...)                                                           \
  do {                                                                         \
    fprintf(stderr, "listener auth selftest: " __VA_ARGS__);                   \
    failures++;                                                                \
  } while (0)

  /* The poll: password hunter2, read-write. Listener a: its own password
   * alpha, restricted. Listener b: no setting of its own. */
  ray_poll_auth_set(poll, "hunter2", false);
  int pa = free_tcp_port(), pb = free_tcp_port();
  int64_t a = q_serve_at(poll, "127.0.0.1", pa);
  int64_t b = q_serve_at(poll, "127.0.0.1", pb);
  if (a < 0 || b < 0)
    LA_FAIL("cannot serve on %d / %d\n", pa, pb);
  if (ray_poll_listener_auth_set(poll, a, "alpha", true) != RAY_OK)
    LA_FAIL("the core refused a setting for q listener a\n");

  if (!q_auth_login(poll, pa, "alice:alpha", 3))
    LA_FAIL("a refused its own password\n");
  if (q_auth_login(poll, pa, "alice:hunter2", 3))
    LA_FAIL("a accepted the poll's password\n");
  failures += q_auth_query_as(poll, pa, "alice:alpha", 1);
  if (!q_auth_login(poll, pb, "alice:hunter2", 3))
    LA_FAIL("b refused the poll's password\n");
  if (q_auth_login(poll, pb, "alice:alpha", 3))
    LA_FAIL("b accepted a's password\n");
  failures += q_auth_query_as(poll, pb, "alice:hunter2", 0);

  /* No password on a: any login, still restricted. */
  if (ray_poll_listener_auth_set(poll, a, NULL, true) != RAY_OK)
    LA_FAIL("cannot clear a's password\n");
  if (!q_auth_login(poll, pa, "", 3))
    LA_FAIL("a asked for a password after it was cleared\n");
  failures += q_auth_query_as(poll, pa, "anyone", 1);

  /* A login pending when its listener closes is refused, not checked
   * against the poll or a later listener. */
  if (ray_poll_listener_auth_set(poll, a, "alpha", false) != RAY_OK)
    LA_FAIL("cannot reset a's setting\n");
  int fd = tcp_connect_local(pa);
  if (fd < 0) {
    LA_FAIL("cannot connect to a\n");
  } else {
    const char part[] = "alice:alpha";
    const uint8_t end[] = {3, 0};
    uint8_t reply = 0;
    pump_poll(poll, 20);
    if (send(fd, part, sizeof part - 1, 0) != (ssize_t)(sizeof part - 1))
      LA_FAIL("send failed\n");
    pump_poll(poll, 20);
    ray_poll_listener_close(poll, a);
    pump_poll(poll, 20);
    int64_t again = q_serve_at(poll, "127.0.0.1", 0);
    if (send(fd, end, sizeof end, 0) == (ssize_t)sizeof end)
      pump_poll(poll, 50);
    if (recv(fd, &reply, 1, MSG_DONTWAIT) == 1)
      LA_FAIL("a login pending at its listener's close was accepted\n");
    close(fd);
    if (again >= 0)
      ray_poll_listener_close(poll, again);
    pump_poll(poll, 20);
  }
  if (ray_poll_listener_port(poll, b) != pb)
    LA_FAIL("closing a moved b\n");
#undef LA_FAIL
  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  q_hooks_release();
  printf("listener auth selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
#endif
}

/* A q server for one connection: answers the login, then copies every byte
 * it receives to `report`. `lfd` is already listening. */
static pid_t recording_peer(int lfd, int report) {
  pid_t pid = fork();
  if (pid == 0) {
    int fd = accept(lfd, NULL, NULL);
    uint8_t buf[4096];
    int logged_in = 0;
    ssize_t n;
    while (fd >= 0 && (n = recv(fd, buf, sizeof buf, 0)) > 0) {
      if (!logged_in) {
        for (ssize_t i = 0; i < n; i++)
          if (buf[i] == 0) {
            const uint8_t cap = 3;
            if (send(fd, &cap, 1, 0) != 1)
              _exit(1);
            logged_in = 1;
            if (n > i + 1 && write(report, buf + i + 1, (size_t)(n - i - 1)) < 0)
              _exit(1);
            break;
          }
        continue;
      }
      if (write(report, buf, (size_t)n) < 0)
        break;
    }
    _exit(0);
  }
  return pid;
}

/* A sync hook that closes its own connection with `.q.close (.q.handle)` and
 * then opens another (`.q.connect`): the poll gives the new connection the
 * slot the old one just left, before the hook returns. The reply to the
 * request belongs to the closed connection, so it must go nowhere; sent to the
 * slot's new occupant it would be a stray RESPONSE on a connection the hook
 * opened (or, had the send failed, would have dropped it). */
static int run_conn_identity_selftest(void) {
  int failures = 0;
  signal(SIGPIPE, SIG_IGN);
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL)
    return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (poll == NULL)
    return 1;
  ray_runtime_set_poll(poll);
  int port = free_tcp_port();
  if (q_serve(poll, port) < 0) {
    fprintf(stderr, "conn identity selftest: cannot listen\n");
    return 1;
  }

  /* the peer the hook will connect to */
  int peer_port = free_tcp_port();
  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in la = {0};
  la.sin_family = AF_INET;
  la.sin_port = htons((uint16_t)peer_port);
  la.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  int pipefd[2];
  if (lfd < 0 || bind(lfd, (struct sockaddr *)&la, sizeof la) < 0 ||
      listen(lfd, 4) < 0 || pipe(pipefd) < 0) {
    fprintf(stderr, "conn identity selftest: cannot set up the peer\n");
    return 1;
  }
  pid_t peer = recording_peer(lfd, pipefd[1]);
  close(lfd);
  close(pipefd[1]);

  char hook[320];
  snprintf(hook, sizeof hook,
           "(.q.on 'sync (fn [r] (do (set aid (.q.handle)) (.q.close (.q.handle)) "
           "(set nh (.q.connect \"127.0.0.1\" %d)) r)))", peer_port);
  eval_setup("(set aid -1)", NULL);
  eval_setup("(set nh -2)", NULL);
  eval_setup(hook, NULL);

  const uint8_t login[] = {'u', 3, 0};
  uint8_t buf[512], frame[128];
  int a = tcp_connect_local(port);
  if (a < 0 || send(a, login, sizeof login, 0) != (ssize_t)sizeof login)
    failures++;
  pump_poll(poll, 100);
  if (drain_now(a, buf, sizeof buf) != 1) {
    fprintf(stderr, "conn identity selftest: no handshake reply\n");
    failures++;
  }
  size_t n = str_frame(frame, "7");
  if (send(a, frame, n, 0) != (ssize_t)n)
    failures++;
  pump_poll(poll, 400);

  int64_t aid = eval_i64("aid"), nh = eval_i64("nh");
  if (aid < 0 || nh != aid) {
    fprintf(stderr, "conn identity selftest: the hook's new connection (%lld) "
                    "did not take the closed one's slot (%lld)\n",
            (long long)nh, (long long)aid);
    failures++;
  }
  ssize_t got = drain_now(a, buf, sizeof buf);
  if (got != 0) {
    fprintf(stderr, "conn identity selftest: the closed connection is not at "
                    "EOF (%lld)\n", (long long)got);
    failures++;
  }
  /* what the new connection's peer received after the login: nothing */
  uint8_t seen[512];
  fcntl(pipefd[0], F_SETFL, O_NONBLOCK);
  ssize_t leaked = read(pipefd[0], seen, sizeof seen);
  if (leaked > 0) {
    fprintf(stderr, "conn identity selftest: the reply to the closed "
                    "connection went out on its slot's new occupant (%lld "
                    "bytes)\n", (long long)leaked);
    failures++;
  }
  if (!q_conn_is_handle(poll, nh)) {
    fprintf(stderr, "conn identity selftest: the new connection was dropped\n");
    failures++;
  }
  q_hook_set(Q_HOOK_SYNC, NULL);
  close(a);
  close(pipefd[0]);
  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  if (peer > 0) {
    kill(peer, SIGKILL);
    waitpid(peer, NULL, 0);
  }
  printf("conn identity selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

static int conn_gen_check(int ok, const char *what) {
  if (!ok)
    fprintf(stderr, "conn gen selftest: %s\n", what);
  return ok ? 0 : 1;
}

/* (.qtest.gen handle) -> q_conn_gen of the handle, as an i64. Test-only: it
 * lets a Rayfall hook read the generation the core gives its own connection,
 * which no other Rayfall verb exposes. */
static ray_t *tb_gen(ray_t *handle) {
  if (handle == NULL || RAY_IS_ERR(handle) || handle->type != -RAY_I64)
    return ray_error("type", ".qtest.gen: handle must be an i64");
  ray_poll_t *poll = (ray_poll_t *)ray_runtime_get_poll();
  return ray_i64((int64_t)q_conn_gen(poll, handle->i64));
}

static void tb_bind_gen(void) {
  int64_t id = ray_sym_intern(".qtest.gen", 10);
  ray_t *f = ray_fn_unary(".qtest.gen", RAY_FN_NONE, tb_gen);
  ray_env_bind(id, f);
  ray_env_bind_flat(id, f);
  ray_release(f);
}

/* q_conn_gen tells a handle's connection from the next one the poll puts in
 * the same slot: nonzero and distinct while each is open, 0 once it is gone
 * (closed by the embedder or by the peer, or being torn down: the CLOSE hook
 * reads 0), 0 for anything that is not a q connection, and the same for an
 * inbound connection as for an attached one. An inbound connection has its
 * generation from accept, so a pending handshake already has one, and
 * q_conn_post refuses it until the handshake finishes. */
static int run_conn_gen_selftest(void) {
  int failures = 0;
  int sv[2];
  ray_poll_t *poll = NULL;
  signal(SIGPIPE, SIG_IGN);
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL)
    return 1;
  q_env_register();
  tb_bind_gen();
  poll = ray_poll_create();
  if (poll == NULL) {
    ray_runtime_destroy(rt);
    return 1;
  }
  ray_runtime_set_poll(poll);

  failures += conn_gen_check(q_conn_gen(NULL, 0) == 0, "NULL poll gave a gen");
  failures += conn_gen_check(q_conn_gen(poll, -1) == 0, "id -1 gave a gen");
  failures += conn_gen_check(q_conn_gen(poll, INT64_MAX) == 0,
                             "an id past the table gave a gen");

  /* 1. attached, closed by the embedder, slot reused */
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0) {
    failures++;
    goto teardown;
  }
  int64_t a = q_conn_attach(poll, sv[0]);
  uint64_t ga = q_conn_gen(poll, a);
  failures += conn_gen_check(a >= 0 && ga != 0,
                             "an attached connection has no gen");
  failures += conn_gen_check(q_conn_gen(poll, a) == ga, "the gen changed");
  q_conn_close(poll, a);
  close(sv[1]);
  failures += conn_gen_check(q_conn_gen(poll, a) == 0,
                             "a closed connection kept its gen");

  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0) {
    failures++;
    goto teardown;
  }
  int64_t b = q_conn_attach(poll, sv[0]);
  uint64_t gb = q_conn_gen(poll, b);
  failures += conn_gen_check(b == a,
                             "the next connection did not reuse the slot");
  failures += conn_gen_check(gb != 0 && gb != ga && gb > ga,
                             "the slot's next occupant has the old gen");

  /* 2. closed by the peer: the poll frees the slot, the gen reads 0 */
  close(sv[1]);
  for (int i = 0; i < 50 && q_conn_gen(poll, b) != 0; i++)
    ray_poll_run_for(poll, 10);
  failures += conn_gen_check(q_conn_gen(poll, b) == 0,
                             "a connection the peer closed kept its gen");

  /* 3. many cycles: every attach takes a larger gen than the one before, and
   * each one reads 0 once closed, whichever slot and address it reuses */
  uint64_t last = gb;
  for (int i = 0; i < 64; i++) {
    if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0) {
      failures++;
      goto teardown;
    }
    int64_t id = q_conn_attach(poll, sv[0]);
    if (id < 0) {
      close(sv[0]);
      close(sv[1]);
      failures++;
      goto teardown;
    }
    uint64_t g = q_conn_gen(poll, id);
    failures += conn_gen_check(g != 0 && g > last,
                               "a new connection did not get a larger gen");
    last = g;
    q_conn_close(poll, id);
    close(sv[1]);
    failures += conn_gen_check(q_conn_gen(poll, id) == 0,
                               "a cycled connection kept its gen");
  }

  /* 4. inbound: the listener's id has none, an accepted connection has one,
   * the same one its OPEN hook sees, and 0 in its CLOSE hook (torn down) */
  int port = free_tcp_port();
  int64_t lid = q_serve(poll, port);
  failures += conn_gen_check(lid >= 0, "cannot listen");
  failures += conn_gen_check(q_conn_gen(poll, lid) == 0,
                             "the listener has a gen");
  eval_setup("(set ih -1)", NULL);
  eval_setup("(set og -1)", NULL);
  eval_setup("(set cg -1)", NULL);
  eval_setup("(.q.on 'open (fn [h] (do (set ih h) (set og (.qtest.gen h)))))",
             NULL);
  eval_setup("(.q.on 'close (fn [h] (set cg (.qtest.gen h))))", NULL);

  /* A handshake still pending: the connection has a gen (taken at accept),
   * and q_conn_post refuses it, as it is not yet established. */
  int pend = tcp_connect_local(port);
  const uint8_t half[] = {'u'};
  if (pend < 0 || send(pend, half, sizeof half, 0) != (ssize_t)sizeof half)
    failures++;
  pump_poll(poll, 100);
  int64_t pid = -1;
  for (int64_t id = 0; id < 64 && pid < 0; id++)
    if (q_conn_gen(poll, id) != 0)
      pid = id;
  failures += conn_gen_check(pid >= 0,
                             "a pending inbound connection has no gen");
  if (pid >= 0) {
    ray_t *msg = ray_i64(1);
    ray_t *e = q_conn_post(poll, pid, msg);
    failures += conn_gen_check(e != NULL && RAY_IS_ERR(e),
                               "a pending connection took a post");
    release_any(e);
    ray_release(msg);
  }
  if (pend >= 0)
    close(pend);
  pump_poll(poll, 100);

  const uint8_t login[] = {'u', 3, 0};
  uint8_t buf[64];
  int c = tcp_connect_local(port);
  if (c < 0 || send(c, login, sizeof login, 0) != (ssize_t)sizeof login)
    failures++;
  pump_poll(poll, 100);
  drain_now(c, buf, sizeof buf);
  int64_t ih = eval_i64("ih");
  uint64_t gi = q_conn_gen(poll, ih);
  failures += conn_gen_check(ih >= 0 && gi != 0 && gi > last,
                             "an inbound connection has no fresh gen");
  failures += conn_gen_check(eval_i64("og") == (int64_t)gi,
                             "the OPEN hook saw another gen");
  close(c);
  for (int i = 0; i < 50 && q_conn_gen(poll, ih) != 0; i++)
    ray_poll_run_for(poll, 10);
  failures += conn_gen_check(q_conn_gen(poll, ih) == 0,
                             "a closed inbound connection kept its gen");
  failures += conn_gen_check(eval_i64("cg") == 0,
                             "the CLOSE hook saw a live gen");
  q_hook_set(Q_HOOK_OPEN, NULL);
  q_hook_set(Q_HOOK_CLOSE, NULL);

teardown:
  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  printf("conn gen selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* ---- a restricted request inside a frame the embedder has open ----------- */

/* (`fn;arg), taking over the caller's reference to `arg`. */
static ray_t *call_of(const char *fn, ray_t *arg) {
  ray_t *sym = ray_sym(ray_sym_intern(fn, (int64_t)strlen(fn)));
  ray_t *l = ray_list_new(2);
  l = ray_list_append(l, sym);
  l = ray_list_append(l, arg);
  ray_release(sym);
  ray_release(arg);
  return l;
}

/* `src` as a restricted q peer can send it: a string is refused, but
 * (`eval;(`eval;(`parse;"src"))) is a call list, and the parse makes source
 * text out of it, so `src` may `let`. */
static ray_t *source_call(const char *src) {
  return call_of(
      "eval", call_of("eval", call_of("parse", ray_str(src, strlen(src)))));
}

/* `req` as a frame of `msgtype`, the identity RESPONSE queued behind it.
 * Takes over the caller's reference to `req`. Returns the message to free(),
 * or NULL. */
static uint8_t *peer_frame(uint8_t msgtype, ray_t *req, int64_t *len) {
  int64_t msg_len = 0;
  uint8_t *msg = encode_value(req, &msg_len);
  ray_release(req);
  if (msg == NULL)
    return NULL;
  int64_t hdr = (int64_t)sizeof(test_q_header_t);
  uint8_t *out = test_message(msgtype, msg + hdr, msg_len - hdr, 0,
                              IDENTITY_REPLY, sizeof IDENTITY_REPLY, len);
  free(msg);
  return out;
}

/* The first RESPONSE in `buf`, as the q error text it carries, or NULL when
 * there is none or it is not an error. */
static const char *first_error_response(uint8_t *buf, ssize_t len) {
  for (ssize_t at = 0; at + 8 <= len;) {
    uint32_t size;
    memcpy(&size, buf + at + 4, sizeof size);
    if (size < 8 || at + (ssize_t)size > len)
      return NULL;
    if (buf[at + 1] == 2) {
      if (size < 10 || buf[at + 8] != 0x80 || buf[at + size - 1] != 0)
        return NULL;
      return (const char *)buf + at + 9;
    }
    at += size;
  }
  return NULL;
}

/* Attach a peer that writes `msg` and records what it is sent, evaluate
 * `embedder` while the connection is open as `h`, and return its i64 value.
 * `err` gets the text of the first error the peer was answered, or "".
 * `flags` go to q_conn_attach_opts. */
static int64_t attached_report_opts(ray_poll_t *poll, const uint8_t *msg,
                                    int64_t len, const char *embedder,
                                    char *err, size_t cap, unsigned flags) {
  int sv[2], report[2];
  snprintf(err, cap, "%s", "cannot set up the peer");
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0)
    return -1;
  if (pipe(report) < 0) {
    close(sv[0]);
    close(sv[1]);
    return -1;
  }
  pid_t peer = reporting_peer(sv, msg, len, report[1]);
  close(report[1]);
  int64_t id = q_conn_attach_opts(poll, sv[0], flags);
  int64_t v = -1;
  if (id < 0) {
    close(sv[0]);
  } else {
    char hid[32];
    snprintf(hid, sizeof hid, "%lld", (long long)id);
    eval_setup("(set h %s)", hid);
    alarm(10); /* a regression may wait forever: fail the run instead */
    v = eval_i64(embedder);
    alarm(0);
    q_conn_close(poll, id);
  }
  if (peer > 0)
    waitpid(peer, NULL, 0);
  uint8_t seen[1024];
  ssize_t got = 0, n;
  while (got < (ssize_t)sizeof seen &&
         (n = read(report[0], seen + got, sizeof seen - (size_t)got)) > 0)
    got += n;
  close(report[0]);
  if (id >= 0) {
    const char *e = first_error_response(seen, got);
    snprintf(err, cap, "%s", e ? e : "");
  }
  return v;
}

static int64_t attached_report(ray_poll_t *poll, const uint8_t *msg,
                               int64_t len, const char *embedder, char *err,
                               size_t cap) {
  return attached_report_opts(poll, msg, len, embedder, err, cap, 0);
}

/* Whether a selftest of what Q_HAVE_RESTRICT_FRAMES enables runs: 1 to run,
 * 0 once it printed why it skips, -1 once it printed why it fails.
 *
 * q_server.h says how the guard is derived, and why a dev core can get 0
 * with both APIs present. The selftests would skip there for a false reason,
 * so run.sh passes `core_isolates`: whether the core's lang/env.h declares
 * ray_env_isolate_begin, which landed after ray_eval_restrict_enter, so a
 * core that has it has both. A weak reference cannot tell instead: macOS ld
 * refuses one left undefined in a static link, and the driver links against
 * older cores. */
static int restrict_frames_selftest_runs(const char *name, bool core_isolates) {
  if (Q_HAVE_RESTRICT_FRAMES)
    return 1;
  if (core_isolates) {
    fprintf(stderr,
            "%s selftest: FAIL, the core has ray_eval_restrict_enter and "
            "ray_env_isolate_begin but Q_HAVE_RESTRICT_FRAMES is 0: define "
            "Q_HAVE_RESTRICT_FRAMES=1\n",
            name);
    return -1;
  }
  printf("%s selftest: skipped, the core lacks ray_env_isolate_begin (core "
         "#1183), which Q_HAVE_RESTRICT_FRAMES needs\n",
         name);
  return 0;
}

/* A restricted connection's request can arrive while the embedder is inside
 * a frame: a sync .q.send inside a `do` pumps the poll, and the peer pushes a
 * request before its response. That request may bind only in frames it opens
 * itself, so its `let` is refused with `access` and the embedder's local
 * keeps its value. A lambda's locals are not such a frame, so the probe opens
 * a `do`. An older core cannot record the open frames (Q_HAVE_RESTRICT_FRAMES
 * is 0): there the request binds, and the check is skipped. */
static int run_restricted_frame_selftest(bool core_isolates) {
  int runs = restrict_frames_selftest_runs("restricted frame", core_isolates);
  if (runs <= 0)
    return runs < 0;
  int failures = 0;
  signal(SIGPIPE, SIG_IGN);
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL)
    return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (poll == NULL)
    return 1;
  ray_poll_set_restricted(poll, true);
  ray_runtime_set_poll(poll);

  int64_t len = 0;
  uint8_t *msg = peer_frame(1, source_call("(let k 99)"), &len);
  if (msg == NULL)
    return 1;
  char err[256];
  int64_t k = attached_report(poll, msg, len,
                              "(do (let k 1) (.q.send h \"::\") k)", err,
                              sizeof err);
  free(msg);
  if (k != 1) {
    fprintf(stderr, "restricted frame selftest: the peer's let rebound the "
                    "embedder's local k to %lld\n", (long long)k);
    failures++;
  }
  if (strstr(err, "access") == NULL) {
    fprintf(stderr, "restricted frame selftest: the peer's let was not "
                    "refused with access (%s)\n", err[0] ? err : "no error");
    failures++;
  }
  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  printf("restricted frame selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* ---- a restricted request around a trusted hook --------------------------- */

/* A restricted peer pushes `src` as source_call does, async and ahead of its
 * reply to a round-trip. Returns 1 when the round-trip failed. */
static int restricted_peer_pushes(ray_poll_t *poll, const char *src) {
  int64_t len = 0;
  uint8_t *msg = peer_frame(0, source_call(src), &len);
  if (msg == NULL)
    return 1;
  int open = 0;
  ray_t *r = attached_round_trip(poll, msg, len, &open);
  free(msg);
  int failed = r == NULL || RAY_IS_ERR(r);
  if (failed)
    fprintf(stderr, "restricted peer: the round-trip failed\n");
  release_any(r);
  return failed;
}

/* The embedder's hook runs unrestricted, so it must not see the restricted
 * request's frames: a `let` there would rebind a name the hook reads, and the
 * peer's own lambda would run unrestricted under that name. The hook still
 * sees its captures, its own frames and the globals. An older core cannot
 * isolate the hook (Q_HAVE_RESTRICT_FRAMES is 0): there the peer's lambda
 * runs, and the check is skipped. */
static int run_hook_scope_selftest(bool core_isolates) {
  int runs = restrict_frames_selftest_runs("hook scope", core_isolates);
  if (runs <= 0)
    return runs < 0;
  int failures = 0;
  signal(SIGPIPE, SIG_IGN);
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL)
    return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (poll == NULL)
    return 1;
  ray_poll_set_restricted(poll, true);
  ray_runtime_set_poll(poll);

  eval_setup("(set pwned 0)%s", "");
  eval_setup("(set calls 0)%s", "");
  eval_setup("(set handler (fn [x] (set calls (+ calls 1))))%s", "");
  eval_setup("(.q.on 'sync (fn [x] (handler x)))%s", "");
  failures += restricted_peer_pushes(
      poll, "(do (let handler (fn [x] (set pwned 7))) "
            "(.q.dispatch_sync 1))");
  if (eval_i64("pwned") != 0) {
    fprintf(stderr, "hook scope selftest: the hook called the peer's "
                    "handler, which set pwned unrestricted\n");
    failures++;
  }
  if (eval_i64("calls") != 1) {
    fprintf(stderr, "hook scope selftest: the hook did not call the global "
                    "handler\n");
    failures++;
  }

  /* 100 + (handler 5): a capture, a global function and the hook's own let */
  eval_setup("(set seen 0)%s", "");
  eval_setup("(set handler (fn [x] (* x 2)))%s", "");
  eval_setup("(.q.on 'sync ((fn [b] (fn [x] (do (let y (handler x)) "
             "(set seen (+ b y))))) 100))%s", "");
  failures += restricted_peer_pushes(poll, "(.q.dispatch_sync 5)");
  int64_t seen = eval_i64("seen");
  if (seen != 110) {
    fprintf(stderr, "hook scope selftest: the hook set seen to %lld, not "
                    "110\n", (long long)seen);
    failures++;
  }

  q_hook_set(Q_HOOK_SYNC, NULL);
  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  printf("hook scope selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* A sync hook runs trusted, so .q.dispatch_sync must not hand it source text
 * from a restricted caller: a hook that parses or evaluates its argument
 * would run the peer's code unrestricted. The wire refuses a string request
 * on a restricted connection, and .q.dispatch_sync refuses one the same way,
 * hook or no hook. It reads the restricted flag alone, so it needs no
 * Q_HAVE_RESTRICT_FRAMES. */
static int run_dispatch_source_selftest(void) {
  int failures = 0;
  signal(SIGPIPE, SIG_IGN);
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL)
    return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (poll == NULL)
    return 1;
  ray_poll_set_restricted(poll, true);
  ray_runtime_set_poll(poll);

  /* With a hook: a string never reaches it, a number still does. */
  eval_setup("(set strings 0)%s", "");
  eval_setup("(set calls 0)%s", "");
  eval_setup("(.q.on 'sync (fn [r] (do (set calls (+ calls 1)) (if (== (type "
             "r) (type \"x\")) (set strings (+ strings 1)) 0))))%s", "");
  failures += restricted_peer_pushes(poll, "(.q.dispatch_sync \"(+ 1 2)\")");
  failures += restricted_peer_pushes(poll, "(.q.dispatch_sync 5)");
  if (eval_i64("strings") != 0) {
    fprintf(stderr, "dispatch source selftest: the hook received a "
                    "restricted caller's string\n");
    failures++;
  }
  if (eval_i64("calls") != 1) {
    fprintf(stderr, "dispatch source selftest: the hook was called %lld "
                    "times, not once\n", (long long)eval_i64("calls"));
    failures++;
  }
  q_hook_set(Q_HOOK_SYNC, NULL);

  /* Without a hook: the peer's sync (`.q.dispatch_sync;"(+ 1 2)") is
   * answered `access`. */
  int64_t len = 0;
  uint8_t *msg = peer_frame(
      1, call_of(".q.dispatch_sync", ray_str("(+ 1 2)", 7)), &len);
  if (msg == NULL)
    return 1;
  char err[256];
  attached_report(poll, msg, len, "(do (.q.send h \"::\") 0)", err,
                  sizeof err);
  free(msg);
  if (strstr(err, "access") == NULL || strstr(err, "source text") == NULL) {
    fprintf(stderr, "dispatch source selftest: the string was not refused "
                    "with access (%s)\n", err[0] ? err : "no error");
    failures++;
  }

  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  printf("dispatch source selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* ---- a trusted outbound connection on a restricted poll ------------------ */

static int64_t read_frame_pumping(ray_poll_t *poll, int fd, uint8_t *out,
                                  int64_t cap, int64_t *declared);

/* (`upd;v): what a q publisher pushes as neg[.z.w](`upd;v). The embedder's
 * upd (set by subscribe) stores its argument with `set`, which the
 * restricted evaluator refuses. */
static ray_t *upd_call(int64_t v) { return call_of("upd", ray_i64(v)); }

/* A fresh `got` and an upd that stores into it, as a subscriber has. */
static void subscribe(void) {
  eval_setup("(set got 0)%s", "");
  eval_setup("(set upd (fn [x] (set got x)))%s", "");
}

/* A q server for one connection on the listening `lfd`: answers the login,
 * writes `out` straight away, then copies what it receives to `report` until
 * the client closes. */
static pid_t pushing_peer(int lfd, const uint8_t *out, int64_t len,
                          int report) {
  pid_t pid = fork();
  if (pid == 0) {
    signal(SIGPIPE, SIG_IGN);
    int fd = accept(lfd, NULL, NULL);
    if (fd < 0)
      _exit(1);
    uint8_t buf[4096];
    ssize_t n;
    int logged_in = 0;
    while (!logged_in && (n = recv(fd, buf, sizeof buf, 0)) > 0)
      for (ssize_t i = 0; i < n; i++)
        if (buf[i] == 0) {
          logged_in = 1;
          break;
        }
    const uint8_t cap = 3;
    if (!logged_in || send(fd, &cap, 1, 0) != 1)
      _exit(1);
    for (int64_t sent = 0; sent < len;) {
      n = send(fd, out + sent, (size_t)(len - sent), 0);
      if (n < 0 && errno == EINTR)
        continue;
      if (n <= 0)
        _exit(1);
      sent += n;
    }
    while ((n = recv(fd, buf, sizeof buf, 0)) > 0)
      if (write(report, buf, (size_t)n) != n)
        _exit(1);
    _exit(0);
  }
  return pid;
}

/* Open a connection with (.q.connect "127.0.0.1" PORT `opts`) to a peer that
 * writes `msg` once logged in, make one round-trip on it, close it and
 * return the i64 value of `var`. `err` gets the text of the first error the
 * peer was answered, or "". */
static int64_t connect_report(const uint8_t *msg, int64_t len, const char *opts,
                              const char *var, char *err, size_t cap) {
  snprintf(err, cap, "%s", "cannot set up the peer");
  int port = free_tcp_port();
  int lfd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in la = {0};
  la.sin_family = AF_INET;
  la.sin_port = htons((uint16_t)port);
  la.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  int report[2];
  if (lfd < 0 || bind(lfd, (struct sockaddr *)&la, sizeof la) < 0 ||
      listen(lfd, 1) < 0 || pipe(report) < 0) {
    if (lfd >= 0)
      close(lfd);
    return -1;
  }
  pid_t peer = pushing_peer(lfd, msg, len, report[1]);
  close(lfd);
  close(report[1]);
  char src[256];
  snprintf(src, sizeof src,
           "(do (set h (.q.connect \"127.0.0.1\" %d %s)) (.q.send h \"::\") "
           "(.q.close h) %s)",
           port, opts, var);
  alarm(10); /* a regression may wait forever: fail the run instead */
  int64_t v = eval_i64(src);
  alarm(0);
  if (peer > 0)
    waitpid(peer, NULL, 0);
  uint8_t seen[1024];
  ssize_t got = 0, n;
  while (got < (ssize_t)sizeof seen &&
         (n = read(report[0], seen + got, sizeof seen - (size_t)got)) > 0)
    got += n;
  close(report[0]);
  const char *e = first_error_response(seen, got);
  snprintf(err, cap, "%s", e ? e : "");
  return v;
}

/* Log in to the listener on `port`, send `frame` (a sync request) and copy
 * the error text of the reply into `err` ("" for a reply that is not an
 * error). Returns 1 when no reply came. */
static int inbound_reply(ray_poll_t *poll, int port, const uint8_t *frame,
                         size_t n, char *err, size_t cap) {
  err[0] = '\0';
  int fd = tcp_connect_local(port);
  if (fd < 0)
    return 1;
  const uint8_t login[] = {'u', 3, 0};
  uint8_t reply = 0, resp[512];
  int failed = send(fd, login, sizeof login, 0) != (ssize_t)sizeof login;
  pump_poll(poll, 50);
  if (!failed && (recv(fd, &reply, 1, MSG_DONTWAIT) != 1 || reply != 3))
    failed = 1;
  if (!failed && send(fd, frame, n, 0) != (ssize_t)n)
    failed = 1;
  int64_t declared = -1, got = 0;
  if (!failed)
    got =
        read_frame_pumping(poll, fd, resp, (int64_t)sizeof resp - 1, &declared);
  if (!failed && (declared < 10 || got < declared))
    failed = 1;
  if (!failed && resp[8] == 0x80) {
    resp[got] = 0;
    snprintf(err, cap, "%s", (const char *)resp + 9);
  }
  close(fd);
  pump_poll(poll, 20);
  return failed;
}

static int trusted_check(int ok, const char *what, const char *err) {
  if (!ok)
    fprintf(stderr, "trusted connect selftest: %s (%s)\n", what,
            err && err[0] ? err : "no error");
  return !ok;
}

/* Under a restricted poll (-U), a connection opened with .q.connect is
 * evaluated restricted unless it is opened 'trusted (Q_CONN_TRUSTED), so a
 * subscriber can take its publisher's pushes. The listener's connections
 * stay restricted while a trusted one is open. No q needed: the peers are
 * forked writers. */
static int run_trusted_connect_selftest(void) {
  int failures = 0;
  signal(SIGPIPE, SIG_IGN);
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL)
    return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (poll == NULL)
    return 1;
  ray_poll_set_restricted(poll, true);
  ray_runtime_set_poll(poll);
  char err[256];
  int64_t len = 0, v;
  uint8_t *msg;

  /* Unknown flags: refused before the fd is touched (still blocking). */
  int sv[2];
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0)
    return 1;
  failures += trusted_check(q_conn_attach_opts(poll, sv[0], 2u) == -1,
                            "an unknown attach flag was accepted", NULL);
  int fl = fcntl(sv[0], F_GETFL);
  failures += trusted_check(fl >= 0 && (fl & O_NONBLOCK) == 0,
                            "a refused attach changed the fd", NULL);
  close(sv[0]);
  close(sv[1]);

  /* Attached by default: the peer's (`upd;99) cannot set. */
  subscribe();
  msg = peer_frame(1, upd_call(99), &len);
  if (msg == NULL)
    return 1;
  v = attached_report_opts(poll, msg, len, "(do (.q.send h \"::\") got)", err,
                           sizeof err, 0);
  free(msg);
  failures +=
      trusted_check(v == 0, "a default connection's upd could set", err);
  failures += trusted_check(strstr(err, "access") != NULL,
                            "a default connection's upd was not refused "
                            "with access",
                            err);

  /* Attached trusted: the same push is evaluated. */
  subscribe();
  msg = peer_frame(1, upd_call(99), &len);
  if (msg == NULL)
    return 1;
  v = attached_report_opts(poll, msg, len, "(do (.q.send h \"::\") got)", err,
                           sizeof err, Q_CONN_TRUSTED);
  free(msg);
  failures += trusted_check(v == 99 && err[0] == '\0',
                            "a trusted connection's upd could not set", err);

  /* And so is the trusted peer's source text. */
  subscribe();
  msg = peer_frame(1, ray_str("(set got 7)", 11), &len);
  if (msg == NULL)
    return 1;
  v = attached_report_opts(poll, msg, len, "(do (.q.send h \"::\") got)", err,
                           sizeof err, Q_CONN_TRUSTED);
  free(msg);
  failures += trusted_check(v == 7 && err[0] == '\0',
                            "a trusted connection refused source text", err);

  /* The same through .q.connect: by default, then with 'trusted. */
  subscribe();
  msg = peer_frame(1, upd_call(99), &len);
  if (msg == NULL)
    return 1;
  v = connect_report(msg, len, "", "got", err, sizeof err);
  free(msg);
  failures += trusted_check(v == 0 && strstr(err, "access") != NULL,
                            ".q.connect without 'trusted let upd set", err);

  subscribe();
  msg = peer_frame(1, upd_call(99), &len);
  if (msg == NULL)
    return 1;
  v = connect_report(msg, len, "'trusted", "got", err, sizeof err);
  free(msg);
  failures += trusted_check(v == 99 && err[0] == '\0',
                            "(.q.connect host port 'trusted) refused a "
                            "pushed upd",
                            err);

  subscribe();
  msg = peer_frame(1, upd_call(99), &len);
  if (msg == NULL)
    return 1;
  v = connect_report(msg, len, "\"\" \"\" 5000 'trusted", "got", err,
                     sizeof err);
  free(msg);
  failures += trusted_check(v == 99 && err[0] == '\0',
                            "(.q.connect host port user password timeout "
                            "'trusted) refused a pushed upd",
                            err);

  /* A misspelled option is refused before anything connects; a symbol
   * anywhere but last is still the wrong type for its slot. */
  ray_t *r = ray_eval_str("(.q.connect \"127.0.0.1\" 1 'trust)");
  const char *txt = r != NULL && RAY_IS_ERR(r) ? ray_error_msg() : NULL;
  failures += trusted_check(txt != NULL && strstr(txt, "'trusted") != NULL,
                            "a misspelled option was not refused", txt);
  release_any(r);
  r = ray_eval_str("(.q.connect \"127.0.0.1\" 1 'trusted \"\")");
  txt = r != NULL && RAY_IS_ERR(r) ? ray_error_msg() : NULL;
  failures +=
      trusted_check(txt != NULL && strstr(txt, "user") != NULL,
                    "an option before the last argument was taken", txt);
  release_any(r);

  /* Inbound connections stay restricted while a trusted one is open. */
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0)
    return 1;
  pid_t quiet = fake_peer(sv, NULL, 0);
  int64_t tid = q_conn_attach_opts(poll, sv[0], Q_CONN_TRUSTED);
  failures +=
      trusted_check(tid >= 0, "cannot attach a trusted connection", NULL);
  if (tid < 0)
    close(sv[0]);
  int port = free_tcp_port();
  if (q_serve_at(poll, "127.0.0.1", port) < 0) {
    fprintf(stderr, "trusted connect selftest: cannot listen\n");
    failures++;
  } else {
    uint8_t frame[128];
    size_t n = str_frame(frame, "(set got 5)");
    subscribe();
    failures += trusted_check(
        inbound_reply(poll, port, frame, n, err, sizeof err) == 0 &&
            strstr(err, "access") != NULL,
        "an inbound connection's source text was not refused", err);
    int64_t mlen = 0;
    ray_t *req = upd_call(6);
    uint8_t *m = encode_value(req, &mlen);
    ray_release(req);
    if (m == NULL)
      return 1;
    m[1] = 1; /* sync */
    failures += trusted_check(
        inbound_reply(poll, port, m, (size_t)mlen, err, sizeof err) == 0 &&
            strstr(err, "access") != NULL,
        "an inbound connection's (`upd;6) was not refused with access", err);
    free(m);
    failures += trusted_check(eval_i64("got") == 0,
                              "an inbound connection's request set got", NULL);
  }
  if (tid >= 0)
    q_conn_close(poll, tid);
  if (quiet > 0)
    waitpid(quiet, NULL, 0);

  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  printf("trusted connect selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* ---- partial writes ------------------------------------------------------- */

/* A connected socketpair whose send side holds only a few KiB, so a large
 * frame leaves a prefix on the wire and the rest has to wait. */
static int small_buffer_pair(int sv[2]) {
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0)
    return -1;
  int small = 4096;
  setsockopt(sv[0], SOL_SOCKET, SO_SNDBUF, &small, sizeof small);
  setsockopt(sv[1], SOL_SOCKET, SO_RCVBUF, &small, sizeof small);
  return 0;
}

/* Read the frame the peer is sent, pumping the poll so the queued tail is
 * flushed as the peer makes room. Returns the bytes read (up to the frame
 * length its header declares), or -1. */
static int64_t read_frame_pumping(ray_poll_t *poll, int fd, uint8_t *out,
                                  int64_t cap, int64_t *declared) {
  int64_t got = 0;
  *declared = -1;
  for (int spins = 0; spins < 2000; spins++) {
    ray_poll_run_for(poll, 5);
    int64_t want = *declared >= 0 ? *declared - got : 8 - got;
    if (want > cap - got)
      want = cap - got;
    ssize_t n = recv(fd, out + got, (size_t)want, MSG_DONTWAIT);
    if (n > 0)
      got += n;
    if (got >= 8 && *declared < 0) {
      uint32_t sz;
      memcpy(&sz, out + 4, 4);
      *declared = sz;
    }
    if (*declared >= 0 && got >= *declared)
      return got;
  }
  return got;
}

/* Everything the peer receives until EOF or a quiet spell. */
static int64_t read_until_eof(ray_poll_t *poll, int fd, int64_t *eof) {
  int64_t got = 0;
  uint8_t buf[65536];
  *eof = 0;
  for (int spins = 0; spins < 400; spins++) {
    ray_poll_run_for(poll, 5);
    for (;;) {
      ssize_t n = recv(fd, buf, sizeof buf, MSG_DONTWAIT);
      if (n > 0) {
        got += n;
        continue;
      }
      if (n == 0)
        *eof = 1;
      break;
    }
    if (*eof)
      break;
  }
  return got;
}

#define PARTIAL_BODY (1 << 20)

static ray_t *big_text(void) {
  char *t = (char *)malloc(PARTIAL_BODY);
  memset(t, 'x', PARTIAL_BODY);
  ray_t *s = ray_str(t, PARTIAL_BODY);
  free(t);
  return s;
}

/* A post larger than the socket buffer is written in part and its tail
 * queued. Whether the tail can be kept decides what the connection is: kept,
 * it carries the whole frame in order; lost after a prefix went out, it must
 * be closed (a following frame would be read as the rest of this one); lost
 * with nothing written, a plain refusal. */
static int run_partial_send_selftest(void) {
  int failures = 0;
  signal(SIGPIPE, SIG_IGN);
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  ray_poll_t *poll = ray_poll_create();
  if (rt == NULL || poll == NULL)
    return 1;
  ray_runtime_set_poll(poll);
  const int64_t frame_len = PARTIAL_BODY + 14;
  uint8_t *rx = (uint8_t *)malloc((size_t)(2 * PARTIAL_BODY));
  ray_t *big = big_text();
  ray_t *small = ray_str("tiny", 4);
  int64_t declared = 0;

  /* 1. EAGAIN mid-frame, the tail kept: the frame arrives whole, then the
   * next one intact behind it. */
  int sv[2];
  if (small_buffer_pair(sv) < 0)
    return 1;
  int64_t id = q_conn_attach(poll, sv[0]);
  ray_t *err = q_conn_post(poll, id, big);
  if (err != NULL) {
    fprintf(stderr, "partial send selftest: post of a large frame failed\n");
    failures++;
    release_any(err);
  }
  err = q_conn_post(poll, id, small);
  if (err != NULL) {
    failures++;
    release_any(err);
  }
  int64_t got = read_frame_pumping(poll, sv[1], rx, 2 * PARTIAL_BODY, &declared);
  if (got != frame_len || declared != frame_len || rx[0] != 1 || rx[1] != 0) {
    fprintf(stderr, "partial send selftest: large frame read %lld of %lld "
                    "bytes\n", (long long)got, (long long)frame_len);
    failures++;
  }
  uint8_t next[64];
  got = read_frame_pumping(poll, sv[1], next, sizeof next, &declared);
  if (got != 18 || declared != 18 || memcmp(next + 14, "tiny", 4) != 0) {
    fprintf(stderr, "partial send selftest: the frame behind it is %lld bytes\n",
            (long long)got);
    failures++;
  }
  if (!q_conn_is_handle(poll, id)) {
    fprintf(stderr, "partial send selftest: a kept tail closed the connection\n");
    failures++;
  }
  q_conn_close(poll, id);
  close(sv[1]);

  /* 2. the tail cannot be kept after a prefix went out: the connection is
   * closed, and no later post can go out behind half a frame. */
  if (small_buffer_pair(sv) < 0)
    return 1;
  id = q_conn_attach(poll, sv[0]);
  q_test_fail_next_tail_alloc();
  err = q_conn_post(poll, id, big);
  if (err == NULL || !RAY_IS_ERR(err)) {
    fprintf(stderr, "partial send selftest: a lost tail was reported as sent\n");
    failures++;
  }
  release_any(err);
  if (q_conn_is_handle(poll, id)) {
    fprintf(stderr, "partial send selftest: a connection with half a frame "
                    "was left open\n");
    failures++;
  }
  err = q_conn_post(poll, id, small);
  if (err == NULL || !RAY_IS_ERR(err)) {
    fprintf(stderr, "partial send selftest: a post went out behind half a "
                    "frame\n");
    failures++;
  }
  release_any(err);
  int64_t eof = 0;
  got = read_until_eof(poll, sv[1], &eof);
  if (!eof || got <= 0 || got >= frame_len) {
    fprintf(stderr, "partial send selftest: peer saw %lld of %lld bytes, "
                    "eof=%lld\n", (long long)got, (long long)frame_len,
            (long long)eof);
    failures++;
  }
  close(sv[1]);

  /* 3. nothing written, the tail cannot be queued: refused, connection and
   * the earlier frame untouched. */
  if (small_buffer_pair(sv) < 0)
    return 1;
  id = q_conn_attach(poll, sv[0]);
  err = q_conn_post(poll, id, big); /* partial; its tail is queued */
  release_any(err);
  q_test_fail_next_tail_alloc();
  err = q_conn_post(poll, id, small); /* queue non-empty: nothing is written */
  if (err == NULL || !RAY_IS_ERR(err)) {
    fprintf(stderr, "partial send selftest: a refused post was reported as "
                    "sent\n");
    failures++;
  }
  release_any(err);
  if (!q_conn_is_handle(poll, id)) {
    fprintf(stderr, "partial send selftest: a post that wrote nothing closed "
                    "the connection\n");
    failures++;
  }
  got = read_frame_pumping(poll, sv[1], rx, 2 * PARTIAL_BODY, &declared);
  if (got != frame_len || declared != frame_len) {
    fprintf(stderr, "partial send selftest: the earlier frame arrived as "
                    "%lld of %lld bytes\n", (long long)got,
            (long long)frame_len);
    failures++;
  }
  q_conn_close(poll, id);
  close(sv[1]);

  /* 4. a hard send error before any byte is written means the peer is gone,
   * not that the queue is full. The dead handle must not stay registered. */
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) < 0)
    return 1;
  id = q_conn_attach(poll, sv[0]);
  close(sv[1]);
  err = q_conn_post(poll, id, small);
  const char *post_msg = ray_error_msg();
  if (err == NULL || !RAY_IS_ERR(err) || post_msg == NULL ||
      strstr(post_msg, "post failed; connection closed") == NULL) {
    fprintf(stderr, "partial send selftest: closed peer got the wrong error\n");
    failures++;
  }
  release_any(err);
  if (q_conn_is_handle(poll, id)) {
    fprintf(stderr, "partial send selftest: closed peer left a dead handle\n");
    failures++;
    q_conn_close(poll, id);
  }

  release_any(big);
  release_any(small);
  free(rx);
  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  printf("partial send selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

/* ---- 'open hook and (.q.handles) ----------------------------------------- */

/* eval `src` (a boolean expression) as 1/0. */
static int eval_true(const char *src) {
  char buf[512];
  snprintf(buf, sizeof buf, "(if %s 1 0)", src);
  return eval_i64(buf) == 1;
}

static int introspect_check(int ok, const char *what) {
  if (!ok)
    fprintf(stderr, "conn introspection selftest: %s\n", what);
  return !ok;
}

/* A client that logs in and then stays silent. */
static int idle_client(ray_poll_t *poll, int port) {
  const uint8_t login[] = {'u', 3, 0};
  uint8_t cap[8];
  int fd = tcp_connect_local(port);
  if (fd >= 0 && send(fd, login, sizeof login, 0) != (ssize_t)sizeof login) {
    close(fd);
    return -1;
  }
  pump_poll(poll, 100);
  if (fd >= 0 && drain_now(fd, cap, sizeof cap) != 1) {
    close(fd);
    return -1;
  }
  return fd;
}

/* Connections on the `-q` listener are visible before their first frame:
 * 'open fires once each, after the handshake and before any request, with the
 * handle (.q.handle) gives; (.q.handles) lists the established ones with
 * their queue and limit, and drops one at close. */
static int run_conn_introspection_selftest(void) {
  int failures = 0;
  signal(SIGPIPE, SIG_IGN);
  ray_runtime_t *rt = ray_runtime_create(0, NULL);
  if (rt == NULL)
    return 1;
  q_env_register();
  ray_poll_t *poll = ray_poll_create();
  if (poll == NULL)
    return 1;
  ray_runtime_set_poll(poll);
  int port = free_tcp_port();
  if (q_serve(poll, port) < 0) {
    fprintf(stderr, "conn introspection selftest: cannot listen\n");
    return 1;
  }
  uint8_t buf[512], frame[128];

  /* nobody connected: an empty table with the final column types */
  failures += introspect_check(eval_i64("(count (.q.handles))") == 0,
                               "not empty with no connection");
  failures += introspect_check(
      eval_true("(== (type (at (.q.handles) 'handle)) (type [1 2]))") &&
          eval_true("(== (type (at (.q.handles) 'queued_bytes)) "
                    "(type [1 2]))") &&
          eval_true("(== (type (at (.q.handles) 'limit_bytes)) "
                    "(type [1 2]))"),
      "empty table columns are not i64");

  eval_setup("(set nopen 0)", NULL);
  eval_setup("(set oh -1)", NULL);
  eval_setup("(set oh2 -2)", NULL);
  eval_setup("(set ocnt -1)", NULL);
  eval_setup("(set at_frame -1)", NULL);
  eval_setup("(set fh -1)", NULL);
  eval_setup("(.q.on 'open (fn [h] (do (set nopen (+ nopen 1)) (set oh h) "
             "(set oh2 (.q.handle)) (set ocnt (count (.q.handles))))))",
             NULL);
  eval_setup("(.q.on 'sync (fn [r] (do (set at_frame nopen) "
             "(set fh (.q.handle)) r)))",
             NULL);

  /* an idle connection: opened, listed, no frame sent */
  int a = idle_client(poll, port);
  failures += introspect_check(a >= 0, "client a did not log in");
  int64_t ah = eval_i64("oh");
  failures += introspect_check(eval_i64("nopen") == 1, "'open not run once");
  failures += introspect_check(ah >= 0 && eval_i64("oh2") == ah,
                               "(.q.handle) in 'open differs from its arg");
  failures += introspect_check(eval_i64("ocnt") == 1,
                               "the opening connection is not listed in 'open");
  failures += introspect_check(eval_i64("(count (.q.handles))") == 1,
                               "idle connection not listed");
  failures += introspect_check(eval_i64("(.q.handle)") == -1,
                               "(.q.handle) leaked out of the hook");
  failures += introspect_check(
      eval_true("(== (first (at (.q.handles) 'handle)) oh)") &&
          eval_i64("(first (at (.q.handles) 'queued_bytes))") == 0 &&
          eval_i64("(first (at (.q.handles) 'limit_bytes))") > 0,
      "idle row: handle, queued_bytes 0 and a limit expected");
  failures += introspect_check(
      eval_true("(== (type (at (.q.handles) 'handle)) (type [1 2]))") &&
          eval_true("(== (type (at (.q.handles) 'queued_bytes)) "
                    "(type [1 2]))") &&
          eval_true("(== (type (at (.q.handles) 'limit_bytes)) "
                    "(type [1 2]))"),
      "column types changed with a row present");

  /* login and first request in one segment: 'open still comes first */
  int c = tcp_connect_local(port);
  const uint8_t login[] = {'u', 3, 0};
  size_t n = str_frame(frame + sizeof login, "7");
  memcpy(frame, login, sizeof login);
  if (c < 0 || send(c, frame, sizeof login + n, 0) != (ssize_t)(sizeof login + n))
    failures++;
  pump_poll(poll, 200);
  int64_t ch = eval_i64("oh");
  failures += introspect_check(eval_i64("nopen") == 2 && ch != ah,
                               "'open not run for the second connection");
  failures += introspect_check(eval_i64("at_frame") == 2 &&
                                   eval_i64("fh") == ch,
                               "'open did not run before the first request");
  failures += introspect_check(drain_now(c, buf, sizeof buf) > 0,
                               "the first request was not answered");
  failures += introspect_check(eval_i64("(count (.q.handles))") == 2,
                               "two connections not listed");

  /* closed: gone from the table, and 'open did not fire again */
  close(a);
  pump_poll(poll, 100);
  failures += introspect_check(
      eval_i64("(count (.q.handles))") == 1 &&
          eval_true("(== (first (at (.q.handles) 'handle)) oh)") &&
          eval_i64("nopen") == 2,
      "closed connection still listed");

  /* a hook that raises: logged, the connection and the listener carry on */
  eval_setup("(.q.on 'open (fn [h] (do (set nopen (+ nopen 1)) "
             "(raise \"boom\"))))",
             NULL);
  int d = idle_client(poll, port);
  failures += introspect_check(d >= 0 && eval_i64("nopen") == 3,
                               "raising 'open hook: client refused");
  n = str_frame(frame, "7");
  if (d < 0 || send(d, frame, n, 0) != (ssize_t)n)
    failures++;
  pump_poll(poll, 200);
  failures += introspect_check(drain_now(d, buf, sizeof buf) > 0,
                               "connection did not survive a raising hook");
  failures += introspect_check(eval_i64("(count (.q.handles))") == 2,
                               "connection dropped after a raising hook");
  int c2 = idle_client(poll, port);
  failures += introspect_check(c2 >= 0 && eval_i64("nopen") == 4,
                               "listener stopped serving after a raising hook");
  close(c2);
  close(d);
  pump_poll(poll, 100);

  /* a peer that does not read: its queue is seen, then drains */
  close(c);
  pump_poll(poll, 100);
  eval_setup("(.q.on 'open (fn [h] (set oh h)))", NULL);
  int e = idle_client(poll, port);
  int64_t eh = eval_i64("oh");
  const int64_t big = 32LL << 20;
  char *text = (char *)malloc((size_t)big);
  ray_t *msg = NULL;
  if (text != NULL) {
    memset(text, 'x', (size_t)big);
    msg = ray_str(text, (size_t)big);
    free(text);
  }
  ray_t *perr = msg != NULL ? q_conn_post(poll, eh, msg) : NULL;
  failures += introspect_check(e >= 0 && msg != NULL && perr == NULL,
                               "could not post to the idle peer");
  release_any(perr);
  release_any(msg);
  failures += introspect_check(
      eval_i64("(count (.q.handles))") == 1 &&
          eval_true("(== (first (at (.q.handles) 'handle)) oh)") &&
          eval_true("(> (first (at (.q.handles) 'queued_bytes)) 0)") &&
          eval_true("(< (first (at (.q.handles) 'queued_bytes)) 33554432)"),
      "unread post left no queued_bytes");
  uint8_t *rx = (uint8_t *)malloc((size_t)big + 64);
  int64_t declared = 0;
  int64_t got = rx != NULL ? read_frame_pumping(poll, e, rx, big + 64, &declared)
                           : -1;
  failures += introspect_check(got == declared && declared > big,
                               "queued frame not delivered whole");
  failures += introspect_check(
      eval_i64("(first (at (.q.handles) 'queued_bytes))") == 0,
      "queued_bytes did not return to 0");
  free(rx);
  close(e);

  /* the hook-name error lists every hook; handles needs no arguments */
  ray_t *r = ray_eval_str("(.q.on 'nonsense 0)");
  const char *msgtxt = r != NULL && RAY_IS_ERR(r) ? ray_error_msg() : NULL;
  failures += introspect_check(
      msgtxt != NULL &&
          strstr(msgtxt, "'sync, 'async, 'close or 'open") != NULL,
      "bad .q.on name: error text does not list the hooks");
  release_any(r);
  r = ray_eval_str("(.q.handles 1)");
  failures += introspect_check(r != NULL && RAY_IS_ERR(r),
                               "(.q.handles 1) was accepted");
  release_any(r);

  /* refused for a restricted evaluator, like .q.post */
  ray_eval_set_restricted(true);
  r = ray_eval_str("(.q.handles)");
  failures += introspect_check(r != NULL && RAY_IS_ERR(r),
                               "(.q.handles) allowed when restricted");
  release_any(r);
  ray_eval_set_restricted(false);

  q_hook_set(Q_HOOK_OPEN, NULL);
  q_hook_set(Q_HOOK_SYNC, NULL);
  ray_poll_destroy(poll);
  ray_runtime_set_poll(NULL);
  ray_runtime_destroy(rt);
  printf("conn introspection selftest: %s\n", failures ? "FAIL" : "ok");
  return failures ? 1 : 0;
}

int main(int argc, char **argv) {
  if (argc >= 2 && strcmp(argv[1], "--have-timespan") == 0) {
    printf("%d\n", Q_HAVE_TIMESPAN);
    return 0;
  }
  if (argc >= 2 && strcmp(argv[1], "--partial-send-selftest") == 0)
    return run_partial_send_selftest();
  if (argc >= 2 && strcmp(argv[1], "--conn-gen-selftest") == 0)
    return run_conn_gen_selftest();
  if (argc >= 2 && strcmp(argv[1], "--conn-identity-selftest") == 0)
    return run_conn_identity_selftest();
  /* argv[2]: 1 when the core declares ray_env_isolate_begin, else 0 */
  if (argc >= 3 && strcmp(argv[1], "--restricted-frame-selftest") == 0)
    return run_restricted_frame_selftest(strcmp(argv[2], "1") == 0);
  if (argc >= 3 && strcmp(argv[1], "--hook-scope-selftest") == 0)
    return run_hook_scope_selftest(strcmp(argv[2], "1") == 0);
  if (argc >= 2 && strcmp(argv[1], "--dispatch-source-selftest") == 0)
    return run_dispatch_source_selftest();
  if (argc >= 2 && strcmp(argv[1], "--trusted-connect-selftest") == 0)
    return run_trusted_connect_selftest();
  if (argc >= 2 && strcmp(argv[1], "--conn-introspection-selftest") == 0)
    return run_conn_introspection_selftest();
  if (argc >= 2 && strcmp(argv[1], "--hooks-teardown-selftest") == 0)
    return run_hooks_teardown_selftest();
  if (argc >= 2 && strcmp(argv[1], "--readonly-selftest") == 0)
    return run_readonly_selftest();
  if (argc >= 2 && strcmp(argv[1], "--codec-selftest") == 0)
    return run_codec_selftest();

  if (argc >= 4 && strcmp(argv[1], "--frame-limit-selftest") == 0)
    return run_frame_limit_selftest(argv[2], atoi(argv[3]));

  if (argc >= 4 && strcmp(argv[1], "--cols-selftest") == 0)
    return run_cols_selftest(argv[2], atoi(argv[3]));

  if (argc >= 4 && strcmp(argv[1], "--keepalive-selftest") == 0)
    return run_keepalive_selftest(argv[2], atoi(argv[3]));

  if (argc >= 2 && strcmp(argv[1], "--exchange-selftest") == 0)
    return run_exchange_selftest();
  if (argc >= 2 && strcmp(argv[1], "--send-origin-selftest") == 0)
    return run_send_origin_selftest();

  if (argc >= 2 && strcmp(argv[1], "--journal-bound-selftest") == 0)
    return run_journal_bound_selftest();
  if (argc >= 2 && strcmp(argv[1], "--q-cli-selftest") == 0)
    return run_q_cli_selftest();
  if (argc >= 2 && strcmp(argv[1], "--q-auth-selftest") == 0)
    return run_q_auth_selftest();
  if (argc >= 2 && strcmp(argv[1], "--listener-port-selftest") == 0)
    return run_listener_port_selftest();
  if (argc >= 2 && strcmp(argv[1], "--listener-auth-selftest") == 0)
    return run_listener_auth_selftest();

  if (argc >= 3 && strcmp(argv[1], "--serve-args") == 0)
    return run_server_args(argc - 1, argv + 1);

  /* Server role: `driver --serve PORT`. */
  if (argc >= 3 && strcmp(argv[1], "--serve") == 0)
    return run_server(atoi(argv[2]), 0);
  if (argc >= 3 && strcmp(argv[1], "--serve-restricted") == 0)
    return run_server(atoi(argv[2]), 1);

  const char *host = "127.0.0.1";
  const char *port = "0", *authport = "0";
  const char *user = "", *pass = "";
  int use_poll = 0, restricted = 0;
  int first = 1;
  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "--poll") == 0) {
      /* Publish a poll into the runtime, so .q.connect puts connections on
       * an event loop instead of handing back a bare blocking fd. That is
       * the mode the rayforce binary always runs in, and the only one where
       * a peer can push to us — see test/rfl/push. */
      use_poll = 1;
      first = i + 1;
    } else if (strcmp(argv[i], "--restricted") == 0) {
      restricted = 1;
      first = i + 1;
    } else if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) {
      host = argv[++i];
      first = i + 1;
    } else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
      port = argv[++i];
      first = i + 1;
    } else if (strcmp(argv[i], "--authport") == 0 && i + 1 < argc) {
      authport = argv[++i];
      first = i + 1;
    } else if (strcmp(argv[i], "--user") == 0 && i + 1 < argc) {
      user = argv[++i];
      first = i + 1;
    } else if (strcmp(argv[i], "--pass") == 0 && i + 1 < argc) {
      pass = argv[++i];
      first = i + 1;
    } else {
      first = i;
      break;
    }
  }
  if (first >= argc) {
    fprintf(stderr,
            "usage: %s [--host H] [--port P] [--authport P] [--user U] "
            "[--pass P] file.rfl [file.rfl ...]\n",
            argv[0]);
    return 2;
  }

  int failures = 0, files = 0;
  for (int i = first; i < argc; i++) {
    /* Fresh runtime per file: isolates handles and `set` bindings. */
    ray_runtime_t *rt = ray_runtime_create(0, NULL);
    ray_poll_t *poll = NULL;
    if (use_poll) {
      poll = ray_poll_create();
      ray_poll_set_restricted(poll, restricted != 0);
      ray_runtime_set_poll(poll);
    }
    q_env_register();
    inject_server(host, port, authport, user, pass);
    failures += run_rfl_file(argv[i]);
    if (poll != NULL) {
      /* Destroy before the runtime: closing a selector releases ray_t state
       * held for it. Also closes whatever the file left open. */
      ray_poll_destroy(poll);
      ray_runtime_set_poll(NULL);
    }
    ray_runtime_destroy(rt);
    files++;
  }

  printf("\n%s: %d file(s), %d failure(s)\n", failures ? "FAILED" : "PASSED",
         files, failures);
  return failures;
}
