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
 * q_server.c — Q wire-protocol connections on a rayforce poll (see q_server.h
 * for the overview and the public entry points).
 *
 * Two kinds of connection share one non-blocking rx state machine, mirroring
 * Rayforce core/ipc.c:
 *
 *   - inbound  (q_serve): accepted by our listener, handshake then frames.
 *   - outbound (q_conn_attach): a client fd q.c already connected and
 *     handshook, handed to the poll so pushed frames are read by the event
 *     loop instead of being mistaken for the next response.
 *
 * They differ only in which message types they expect: an inbound connection
 * never sees a RESPONSE, an outbound one gets them for its own sync sends.
 */

#include "q_server.h" /* q_serve, q_conn_*, ray_poll_t                          */
#include "q.h" /* pulls in <rayforce.h>: ray_eval_str, q_encode/q_decode */

#include "core/runtime.h" /* ray_error_msg                                     */
#include "core/sock.h" /* ray_sock_listen/accept/recv/send/close               */
#include "core/timer.h" /* ray_time_now_ms                                     */
#include "lang/eval.h" /* ray_eval, RAY_EVAL_LITERAL_FALLBACK                  */
#include "lang/env.h" /* ray_env_isolate_begin/end: a hook sees no caller frame */
#include "ops/ops.h" /* ray_is_lazy, ray_lazy_materialize                    */
#include "lang/internal.h" /* call_fn1: invoke a hook lambda                   */
#include "core/runtime.h" /* __VM: hooks need a VM on the stack              */
#include "core/ipc.h" /* RAY_IPC_MSG_*, RAY_IPC_FLAG_RESTRICTED             */
#include "store/journal.h" /* ray_journal_is_open, ray_journal_write_bytes  */
#include "store/serde.h" /* ray_ipc_header_t, ray_serde_size, ray_ser_raw   */

#include "core/qlog.h" /* ray_qlog_begin/end: the .sys.querylog ring         */

#include <errno.h>
#include <limits.h>
#include <poll.h>
#include <unistd.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/time.h>

/* ray_raise_clear / ray_raise_render (the pending uncaught-raise slot) exist
 * in core v3.0.1; v2.11.x has neither. Declaring them weak keeps this file
 * building and linking against the older cores: the address is NULL there and
 * the calls below are skipped, so an error frame falls back to the category
 * plus the last-error message. They live in lang/eval.c beside ray_eval, so a
 * static libray pulls them in whenever they exist. */
#if defined(__GNUC__) || defined(__clang__)
extern void ray_raise_clear(void) __attribute__((weak));
extern bool ray_raise_render(char *buf, size_t cap) __attribute__((weak));
#define Q_HAVE_RAISE(fn) ((fn) != NULL)
#else
#define Q_HAVE_RAISE(fn) 1
#endif

static void q_raise_clear(void) {
  if (Q_HAVE_RAISE(ray_raise_clear))
    ray_raise_clear();
}

/* A frame is evaluated in its connection's restriction. The embedder may be
 * inside a frame of its own when it runs the poll (a handler's .q.send pumps
 * the loop until its reply), so the frames already open are recorded as not
 * the request's: the core then refuses a restricted `let` into them, as it
 * does into the global frame. An older core can set the flag alone, and there
 * a restricted request binds into the embedder's open frame. */
#if Q_HAVE_RESTRICT_FRAMES
typedef ray_restrict_save_t q_restrict_save_t;
#define q_restrict_enter ray_eval_restrict_enter
#define q_restrict_leave ray_eval_restrict_leave
#else
typedef struct {
  bool restricted;
} q_restrict_save_t;
static void q_restrict_enter(bool on, q_restrict_save_t *s) {
  s->restricted = ray_eval_get_restricted();
  ray_eval_set_restricted(on);
}
static void q_restrict_leave(const q_restrict_save_t *s) {
  ray_eval_set_restricted(s->restricted);
}
#endif

/* Wire header — must match q.c byte-for-byte */
typedef struct {
  uint8_t endianness; /* 1 = little-endian                              */
  uint8_t msgtype;    /* 0 = async, 1 = sync, 2 = response              */
  uint8_t compressed; /* 0/1                                            */
  uint8_t reserved;
  uint32_t size; /* total message length incl. this 8-byte header       */
} q_header_t;

#define Q_LITTLE_ENDIAN 1
#define Q_MSG_ASYNC 0
#define Q_MSG_SYNC 1
#define Q_MSG_RESPONSE 2
#define Q_CAP_MAX 3 /* matches q.c client capability  */
/* A connection the listener accepted may come from anyone, so a frame's
 * body, on the wire and decompressed, is capped at 256 MiB. One q_conn_attach
 * took was opened by this process to a peer it chose, and gets what the
 * classic header can declare, as in q.c. The replies q_send_result queues
 * stay within 256 MiB on either. */
#define Q_MAX_BODY ((int64_t)256 << 20)
#define Q_MAX_CLIENT_BODY ((int64_t)INT32_MAX - (int64_t)sizeof(q_header_t))
#define Q_RX_CHUNK_SIZE ((int64_t)64 << 10)
#define Q_MAX_HANDSHAKE 512             /* credential blob upper bound    */
#define Q_CONN_MAGIC UINT32_C(0x7150434e)

/* A selector id is a slot the poll hands to the next connection, and a freed
 * q_conn_t's address can come back from malloc, so neither says that the
 * connection a handler started on is still the one in the slot. Every
 * connection takes a generation from this counter when it is created;
 * q_conn_gen hands it to embedders, which read 0 as "not a connection". */
static uint64_t q_conn_gen_next = 1;

/* Per-connection rx state. `hdr` carries the current frame's header between
 * the header and body reads; `cap` accumulates the last byte seen during the
 * NUL-terminated handshake (the capability byte sits just before the NUL).
 *
 * The sync_* fields are the outbound side's round-trip slot: q_conn_send parks
 * on the connection and the rx machine deposits the RESPONSE frame here, with
 * sync_local saying whether it is the peer's answer or this module's error
 * about a RESPONSE it could not use (q_conn_send_ex reports it). */
typedef struct {
  uint32_t magic;
  uint64_t gen; /* not reused before counter wrap: tells this connection from the one that takes its slot */
  q_header_t hdr;
  uint8_t cap;
  uint8_t hs[Q_MAX_HANDSHAKE]; /* login and capability, before the NUL */
  int hs_len;
  int64_t listener_id;      /* inbound: the listener that accepted it */
  uint64_t listener_serial; /* and its serial: a later listener that takes
                               the id is not it */
  uint8_t sync_waiting; /* a q_conn_send is parked on this connection */
  uint8_t sync_ready;   /* its RESPONSE has been deposited below      */
  uint8_t sync_local;   /* sync_resp is our error, not the peer's answer */
  uint8_t outbound;     /* q_conn_attach client side; may receive RESPONSE */
  uint8_t restricted;   /* reject source and restrict peer expressions     */
  uint8_t established;  /* handshake done: frames flow, posts are allowed  */
  uint8_t closing;      /* teardown started: no more posts                 */
  ray_t *sync_resp;
  int sync_timeout_ms; /* q_conn_send round-trip budget; <= 0 blocks  */
  uint8_t *rx_body;
  int64_t rx_body_len;
  int64_t rx_body_cap;
  int64_t rx_body_total;
} q_conn_t;

/* The connection whose frame (or close) is being handled, or -1. A handler
 * reads it through q_conn_current (`.q.handle`): how one process subscribed to
 * several publishers tells their frames apart, and how a server learns which
 * client is calling it, to `.q.post` to it later. */
static int64_t q_current_handle = -1;

int64_t q_conn_current(void) { return q_current_handle; }

static int64_t q_conn_max_body(const q_conn_t *cd) {
  return cd->outbound ? Q_MAX_CLIENT_BODY : Q_MAX_BODY;
}

/* ---- Hooks (`.q.on`) -----------------------------------------------------
 * The Rayfall-settable counterpart of the core's `.ipc.on.*` for q frames
 * (`.q.on.*` is a reserved name and cannot be `set` from Rayfall). A hook is
 * a lambda held here, retained; anything else clears it. */
static ray_t *q_hooks[Q_HOOK_COUNT];

static void q_on_close(ray_poll_t *poll, ray_selector_t *sel);
static void q_hooks_anchor(ray_poll_t *poll);

int q_hook_set(int which, ray_t *fn) {
  if (which < 0 || which >= Q_HOOK_COUNT)
    return -1;
  ray_t *old = q_hooks[which];
  if (fn != NULL && !RAY_IS_ERR(fn) && fn->type == RAY_LAMBDA) {
    ray_retain(fn);
    q_hooks[which] = fn;
    q_hooks_anchor((ray_poll_t *)ray_runtime_get_poll());
  } else {
    q_hooks[which] = NULL;
  }
  if (old != NULL)
    ray_release(old);
  return 0;
}

int q_hook_installed(int which) {
  return which >= 0 && which < Q_HOOK_COUNT && q_hooks[which] != NULL;
}

/* A hook is an object on the runtime's heap, but the slot is process-global.
 * Releasing the slots is the runtime's teardown step and has to run while that
 * heap is alive, after the connections' close hooks have fired.
 *
 * - q_hooks_release is that step. An embedder that destroys its runtime
 *   without a poll calls it first.
 * - With a poll, a hook installed (or a listener or connection attached) puts
 *   a private anchor selector on it. ray_poll_destroy closes the selectors in
 *   slot order, so the anchor's close callback first closes the connections
 *   still open after it (their `.q.on 'close` hooks run with the hooks intact)
 *   and then releases the slots, all before ray_runtime_destroy.
 * - q_env_register, called once per new runtime, drops slots a previous
 *   runtime left behind without releasing them: that heap is gone. */
void q_hooks_release(void) {
  for (int i = 0; i < Q_HOOK_COUNT; i++) {
    ray_t *fn = q_hooks[i];
    q_hooks[i] = NULL;
    if (fn != NULL)
      ray_release(fn);
  }
}

void q_hooks_forget(void) {
  for (int i = 0; i < Q_HOOK_COUNT; i++)
    q_hooks[i] = NULL;
}

static int64_t q_anchor_id = -1;

static void q_anchor_close(ray_poll_t *poll, ray_selector_t *sel) {
  for (uint32_t i = 0; i < poll->n_sels; i++) {
    ray_selector_t *s = poll->sels[i];
    if (s != NULL && s != sel && s->close_fn == q_on_close)
      ray_poll_deregister(poll, (int64_t)i);
  }
  q_hooks_release();
  q_anchor_id = -1;
  close((int)(intptr_t)sel->data); /* the write end */
  close((int)sel->fd);
}

static void q_hooks_anchor(ray_poll_t *poll) {
  if (poll == NULL)
    return;
  ray_selector_t *cur = ray_poll_get(poll, q_anchor_id);
  if (cur != NULL && cur->close_fn == q_anchor_close)
    return;
  int p[2];
  if (pipe(p) < 0)
    return;
  ray_poll_reg_t reg = {0};
  reg.fd = p[0];
  reg.type = RAY_SEL_SOCKET;
  reg.close_fn = q_anchor_close;
  reg.data = (void *)(intptr_t)p[1];
  int64_t id = ray_poll_register(poll, &reg);
  if (id < 0) {
    close(p[0]);
    close(p[1]);
    return;
  }
  q_anchor_id = id;
  /* The anchor is bookkeeping, not work: leave the poll idle when only it
   * remains, as it was before. */
  if (poll->n_live > 0)
    poll->n_live--;
}

static void q_release_any(ray_t *obj) {
  if (obj == NULL)
    return;
  if (RAY_IS_ERR(obj))
    ray_error_free(obj);
  else
    ray_release(obj);
}

/* A list argument handed to a hook carries data, not variable references:
 * mark it so a symbol inside it stays a literal instead of resolving against
 * the environment. Mirrors mark_ipc_literal_fallbacks in core/ipc.c. */
static void q_mark_literals(ray_t *obj) {
  if (obj == NULL || RAY_IS_ERR(obj) || obj->type != RAY_LIST)
    return;
  obj->attrs |= RAY_EVAL_LITERAL_FALLBACK;
  ray_t **elems = (ray_t **)ray_data(obj);
  for (int64_t i = 0; i < ray_len(obj); i++)
    q_mark_literals(elems[i]);
}

static ray_t *q_journal_form(ray_t *req);
static ray_t *q_quote_of(ray_t *v, int64_t qid);
static ray_t *q_dispatch_form(ray_t *req);

/* Turn a decoded request into a result. Borrows `req`.
 *
 * A char-vector (RAY_STR) is evaluated as Rayfall — that is what a q client
 * sending `h "expr"` means. Anything else goes through ray_eval, which is the
 * identity for plain data and a call for an expression list: a q peer's
 * `(`fn;arg;…)` message therefore invokes `fn`, exactly as it would in q.
 * Same contract as the native IPC server (core/ipc.c). */
/* Call a hook lambda on `req`. The hook is retained for the call: it may
 * replace or clear itself (`.q.on`) while running. */
static ray_t *q_call_hook(ray_t *hook, ray_t *req) {
  ray_retain(hook);
  ray_t *res = call_fn1(hook, req);
  ray_release(hook);
  return res;
}

/* A hook gets the decoded request exactly as `.ipc.on.sync` does: a char
 * vector arrives unparsed, a list with its argument lists marked literal. */
static ray_t *q_hook_apply(ray_t *hook, ray_t *req) {
  if (req->type == RAY_LIST) {
    ray_t **elems = (ray_t **)ray_data(req);
    for (int64_t i = 1; i < ray_len(req); i++)
      q_mark_literals(elems[i]);
  }
  q_raise_clear();
  /* The peer's expression is untrusted; the hook the embedder installed is
   * not. Let it persist a decoded update even when this connection is
   * restricted, then restore the enclosing state for nested dispatch.
   * Unrestricted, the hook must not see the frames open around it: a
   * restricted request reaches a hook through .q.dispatch_sync inside its
   * own `do`, and a name it binds there would shadow a global the hook
   * calls, running the peer's lambda unrestricted. This mirrors how the core
   * lifts a .sys.trust lambda in call_lambda_impl (src/lang/eval.c), which is
   * static, so the sequence is repeated here. An older core cannot isolate it
   * (Q_HAVE_RESTRICT_FRAMES is 0), and there the shadowing works. */
  q_restrict_save_t prev_restricted;
  q_restrict_enter(false, &prev_restricted);
#if Q_HAVE_RESTRICT_FRAMES
  ray_query_state_t query;
  ray_query_suspend(&query);
  int32_t scope_base = ray_env_isolate_begin();
#endif
  ray_t *res = q_call_hook(hook, req);
#if Q_HAVE_RESTRICT_FRAMES
  ray_env_isolate_end(scope_base);
  ray_query_resume(&query);
#endif
  q_restrict_leave(&prev_restricted);
  return res;
}

/* The default evaluation of a request, no hook involved. */
static ray_t *q_eval_default(ray_t *req) {
  if (req->type == -RAY_STR) {
    size_t len = ray_str_len(req);
    /* kdb answers `h ""` with the identity (::); tools and feeds use it as a
     * ping/flush. An empty or whitespace-only request is that, not a parse
     * error. */
    {
      const char *p = ray_str_ptr(req);
      size_t i = 0;
      while (i < len && (p[i] == ' ' || p[i] == '\t' || p[i] == '\n' ||
                         p[i] == '\r'))
        i++;
      if (i == len)
        return NULL;
    }
    char *src = (char *)malloc(len + 1);
    if (src == NULL)
      return ray_error("q server: out of memory", NULL);
    memcpy(src, ray_str_ptr(req), len);
    src[len] = '\0';
    ray_t *res = ray_eval_str(src);
    free(src);
    return res;
  }

  /* Evaluate the request in its data form: every LIST argument wrapped in
   * (quote ...). That is the exact object a sync request journals, so live
   * dispatch and WAL replay run the same expression and cannot disagree
   * (a LIST argument whose head names a callable, such as (`upd;(`in;1 2)),
   * reaches the handler as the list, as it does in kdb+, on both paths). */
  ray_t *form = q_journal_form(req); /* NULL: not a call, evaluate as is */
  if (form != NULL && RAY_IS_ERR(form))
    return form;
  q_raise_clear(); /* ray_eval_str does this; a raise left over is not ours */
  ray_t *res = ray_eval(form ? form : req);
  if (form != NULL)
    ray_release(form);
  return res;
}

/* The answer to source text from a restricted caller, on the wire or through
 * .q.dispatch_sync. */
static ray_t *q_source_refused(void) {
  return ray_error("access", "source text disabled on restricted q connection");
}

/* The answer to request text that holds a NUL byte, or NULL when `req` is not
 * such a string. The parser takes the text as a C string, which ends at the
 * first NUL, so what ran was a prefix of what was sent: "(+ 1 2)\0(+ 5 5)"
 * answered 3. q refuses such text (`'char`) rather than run part of it. The
 * error is the one any other source the parser cannot take gets, so a client
 * that handles a bad expression handles this. Every path that evaluates
 * request text asks first, so a hook and the journal see the text, and with
 * it the replay, only when it is whole. */
static ray_t *q_nul_refused(ray_t *req) {
  if (req == NULL || RAY_IS_ERR(req) || req->type != -RAY_STR)
    return NULL;
  size_t len = ray_str_len(req);
  if (len == 0 || memchr(ray_str_ptr(req), '\0', len) == NULL)
    return NULL;
  return ray_error("parse", "request text contains a NUL byte");
}

/* Copy up to `n` bytes of `src` into `dst` (capacity `cap`, NUL-terminated)
 * as printable text: control characters, DEL, non-ASCII bytes, `\` and `"` are
 * escaped, so peer-controlled bytes never reach the log raw. Output is
 * bounded by `cap`; a NULL `src` yields "". */
static void q_log_escape(char *dst, size_t cap, const char *src, size_t n) {
  size_t o = 0;
  for (size_t i = 0; src != NULL && i < n && o + 5 <= cap; i++) {
    unsigned char c = (unsigned char)src[i];
    if (c == '\n')
      o += (size_t)snprintf(dst + o, cap - o, "\\n");
    else if (c == '\r')
      o += (size_t)snprintf(dst + o, cap - o, "\\r");
    else if (c == '\t')
      o += (size_t)snprintf(dst + o, cap - o, "\\t");
    else if (c == '\\' || c == '"')
      o += (size_t)snprintf(dst + o, cap - o, "\\%c", c);
    else if (c < 0x20 || c >= 0x7f)
      o += (size_t)snprintf(dst + o, cap - o, "\\x%02x", c);
    else
      dst[o++] = (char)c;
  }
  dst[o < cap ? o : cap - 1] = '\0';
}

/* `.q.dispatch_sync`: what a sync q request means. With a `.q.on 'sync` hook
 * installed the hook answers it; otherwise it is evaluated by default. A
 * sync request that is journaled while a hook is installed is journaled as a
 * call of this function on the quoted request, so a replay that has
 * installed the same hook reproduces the live behaviour, and one that has not
 * falls back to the default evaluation. Borrows `req`.
 *
 * A restricted request can call it too, and the hook runs trusted, so a
 * string handed on is source text the hook may parse and run unrestricted.
 * q_read_body refuses a string request on a restricted connection, and this
 * refuses one from a restricted caller the same way, hook or no hook. A
 * replay re-imposes the restriction each request ran under, so it refuses
 * what was refused live and passes what was not. */
ray_t *q_dispatch_sync(ray_t *req) {
  if (req == NULL)
    return NULL;
  if (RAY_IS_ERR(req))
    return ray_error("q server: malformed request", NULL);
  if (req->type == -RAY_STR && ray_eval_get_restricted())
    return q_source_refused();
  ray_t *nul = q_nul_refused(req);
  if (nul != NULL)
    return nul;
  ray_t *hook = q_hooks[Q_HOOK_SYNC];
  return hook != NULL ? q_hook_apply(hook, req) : q_eval_default(req);
}

/* (.q.dispatch_sync (quote <req>)): the form a hooked sync request runs and
 * journals as. Returns an owned list or an error object. */
static ray_t *q_dispatch_form(ray_t *req) {
  int64_t qid = ray_sym_intern("quote", 5);
  ray_t *quoted = q_quote_of(req, qid);
  if (quoted == NULL || RAY_IS_ERR(quoted))
    return quoted ? quoted : ray_error("oom", NULL);
  ray_t *head = ray_sym(ray_sym_intern(".q.dispatch_sync", 16));
  ray_t *out = ray_list_new(2);
  if (head == NULL || RAY_IS_ERR(head) || out == NULL || RAY_IS_ERR(out)) {
    if (head && !RAY_IS_ERR(head))
      ray_release(head);
    if (out && !RAY_IS_ERR(out))
      ray_release(out);
    ray_release(quoted);
    return ray_error("oom", NULL);
  }
  out = ray_list_append(out, head);
  ray_release(head);
  if (out && !RAY_IS_ERR(out))
    out = ray_list_append(out, quoted);
  ray_release(quoted);
  return out;
}

static ray_t *eval_request(ray_t *req, int msgtype) {
  if (req == NULL)
    return NULL; /* empty request -> identity reply */
  if (RAY_IS_ERR(req))
    return ray_error("q server: malformed request", NULL);

  ray_t *res;
  if (msgtype == Q_MSG_SYNC && q_hooks[Q_HOOK_SYNC] != NULL) {
    /* The same expression the journal records, see q_journal_request. */
    ray_t *form = q_dispatch_form(req);
    if (form == NULL || RAY_IS_ERR(form))
      return form ? form : ray_error("oom", NULL);
    q_raise_clear();
    res = ray_eval(form);
    ray_release(form);
  } else if (msgtype != Q_MSG_SYNC && q_hooks[Q_HOOK_ASYNC] != NULL) {
    /* `.q.on 'async`: there is no reply and async frames are not journaled,
     * so the hook is called directly. */
    res = q_hook_apply(q_hooks[Q_HOOK_ASYNC], req);
  } else {
    res = q_eval_default(req);
  }
  /* A lazy result is an internal deferred-DAG value that cannot be
   * serialized; force it before it can reach the wire. */
  if (res != NULL && ray_is_lazy(res))
    res = ray_lazy_materialize(res);
  return res;
}

/* ---- Read-only allow-list (`.q.readonly`) --------------------------------
 *
 * Every sync q request is journaled before it is evaluated (below), because
 * the write has to precede the effect to survive a crash. That is also why
 * "do not journal this one" cannot be decided afterwards, by the handler or by
 * the result: it has to be known from the request alone, before the write.
 * The embedder therefore declares, up front, the head symbols of requests that
 * are pure reads (`get_seq`, a status call, a health probe); a sync request
 * whose head is one of them is dispatched exactly as before and not written.
 *
 * The names are kept as C strings, not symbol ids, so a request string can be
 * compared without interning anything a client sends. The list is process
 * global, empty by default (everything is journaled, as before), and not
 * persisted. */
static char **q_ro_names;
static size_t *q_ro_lens;
static size_t q_ro_n;

static void q_readonly_free(void) {
  for (size_t i = 0; i < q_ro_n; i++)
    free(q_ro_names[i]);
  free(q_ro_names);
  free(q_ro_lens);
  q_ro_names = NULL;
  q_ro_lens = NULL;
  q_ro_n = 0;
}

void q_readonly_forget(void) { q_readonly_free(); }

static int q_readonly_has(const char *s, size_t n) {
  for (size_t i = 0; i < q_ro_n; i++)
    if (q_ro_lens[i] == n && memcmp(q_ro_names[i], s, n) == 0)
      return 1;
  return 0;
}

/* `syms`: a RAY_SYM vector, any empty vector or list, or NULL (clear). Returns 0, or -1
 * (nothing changed) for another type or on out-of-memory. */
int q_readonly_set(ray_t *syms) {
  int64_t n = 0;
  if (syms != NULL && !RAY_IS_ERR(syms)) {
    if (syms->type == RAY_SYM)
      n = ray_len(syms);
    else if (syms->type >= 0 && ray_len(syms) == 0)
      n = 0; /* any empty vector or list clears */
    else
      return -1;
  } else if (syms != NULL) {
    return -1;
  }
  char **names = n ? (char **)calloc((size_t)n, sizeof(char *)) : NULL;
  size_t *lens = n ? (size_t *)calloc((size_t)n, sizeof(size_t)) : NULL;
  if (n && (names == NULL || lens == NULL)) {
    free(names);
    free(lens);
    return -1;
  }
  size_t m = 0;
  for (int64_t i = 0; i < n; i++) {
    /* The code is a position in the vector's own domain (a splayed/mmap
     * column or a slice of one has a FILE domain), not a runtime intern id:
     * resolve it through that domain, as q_sym_vec_str does for the codec. */
    ray_t *str = ray_sym_domain_str(ray_sym_vec_domain(syms),
                                    ray_vec_get_sym_id(syms, i)); /* borrowed */
    if (str == NULL)
      continue;
    size_t len = ray_str_len(str);
    const char *p = ray_str_ptr(str);
    int dup = 0;
    for (size_t k = 0; k < m; k++)
      if (lens[k] == len && memcmp(names[k], p, len) == 0)
        dup = 1;
    if (dup)
      continue;
    char *c = (char *)malloc(len + 1);
    if (c == NULL) {
      for (size_t k = 0; k < m; k++)
        free(names[k]);
      free(names);
      free(lens);
      return -1;
    }
    memcpy(c, p, len);
    c[len] = '\0';
    names[m] = c;
    lens[m++] = len;
  }
  q_readonly_free();
  q_ro_names = names;
  q_ro_lens = lens;
  q_ro_n = m;
  return 0;
}

/* The allow-list as an owned symbol vector (empty when unset). */
ray_t *q_readonly_get(void) {
  ray_t *out = ray_sym_vec_new(RAY_SYM_W64, (int64_t)q_ro_n);
  if (out == NULL || RAY_IS_ERR(out))
    return out ? out : ray_error("oom", NULL);
  for (size_t i = 0; i < q_ro_n; i++) {
    int64_t id = ray_sym_intern(q_ro_names[i], q_ro_lens[i]);
    /* A name from a FILE-domain column need not be interned here yet, so this
     * can reserve, and fail. -1 is not a symbol: append would just copy it. */
    if (id < 0) {
      ray_release(out);
      return ray_error("oom", NULL);
    }
    /* A failed append leaves the vector alive. */
    ray_t *next = ray_vec_append(out, &id);
    if (next == NULL || RAY_IS_ERR(next)) {
      ray_release(out);
      return next ? next : ray_error("oom", NULL);
    }
    out = next;
  }
  return out;
}

static int q_ro_delim(char c) {
  return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '(' ||
         c == ')' || c == '[' || c == ']' || c == '{' || c == '}' || c == '"' || c == ';' || c == '\0';
}

/* Skip blanks and `;` line comments. */
static size_t q_ro_skip(const char *s, size_t i, size_t n) {
  for (;;) {
    while (i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r'))
      i++;
    if (i < n && s[i] == ';') {
      while (i < n && s[i] != '\n')
        i++;
      continue;
    }
    return i;
  }
}

/* A string request is a pure read of an allow-listed head only when it is ONE
 * form: a bare name, or a single balanced parenthesised form that starts with
 * the name, with nothing but blanks and comments after it. A string holds any
 * number of forms and ray_eval_str runs all of them, so `(get_seq 1) (set x 1)`
 * must not pass on its first token. Anything this scanner is not sure about
 * (an unbalanced form, a char literal that could hide a delimiter) is
 * journaled. */
static int q_ro_string(const char *s, size_t n) {
  size_t i = q_ro_skip(s, 0, n);
  size_t end;
  size_t h; /* head token start */
  if (i >= n)
    return 0;
  if (s[i] == '(') {
    int depth = 0;
    size_t j = i;
    for (; j < n; j++) {
      char c = s[j];
      if (c == '"') { /* string literal, with \-escapes */
        for (j++; j < n && s[j] != '"'; j++)
          if (s[j] == '\\')
            j++;
        if (j >= n)
          return 0;
      } else if (c == ';') {
        while (j < n && s[j] != '\n')
          j++;
      } else if (c == '\'') {
        /* 'X' and '\X' are char literals: X may be a delimiter. */
        if (j + 1 < n && s[j + 1] == '\\')
          return 0;
        if (j + 2 < n && s[j + 2] == '\'' && q_ro_delim(s[j + 1]))
          return 0;
      } else if (c == '(') {
        depth++;
      } else if (c == ')') {
        if (--depth == 0)
          break;
      }
    }
    if (j >= n)
      return 0; /* unbalanced */
    end = j + 1;
    h = q_ro_skip(s, i + 1, n);
  } else {
    h = i;
    end = i;
    while (end < n && !q_ro_delim(s[end]))
      end++;
  }
  size_t t = h;
  while (t < n && !q_ro_delim(s[t]))
    t++;
  if (t == h)
    return 0;
  if (s[h] == '\'')
    return 0; /* a quoted list or char literal is not a call */
  size_t tail = q_ro_skip(s, end, n);
  if (tail != n)
    return 0; /* a second form follows */
  return q_readonly_has(s + h, t - h);
}

/* 1 when `req` (borrowed, as decoded) is a sync request the embedder declared
 * read-only: a call list, or an all-symbol call vector, whose head symbol is
 * in the list, or a single-form string headed by one. Calls nested inside the
 * request are not looked at. */
static int q_readonly_request(ray_t *req) {
  if (q_ro_n == 0 || req == NULL || RAY_IS_ERR(req))
    return 0;
  ray_t *str = NULL;
  if (req->type == RAY_LIST && ray_len(req) >= 1) {
    ray_t *h = ((ray_t **)ray_data(req))[0];
    if (h != NULL && !RAY_IS_ERR(h) && h->type == -RAY_SYM)
      str = ray_sym_str(h->i64);
  } else if (req->type == RAY_SYM && ray_len(req) >= 2) {
    str = ray_sym_str(ray_vec_get_sym_id(req, 0));
  } else if (req->type == -RAY_STR) {
    return q_ro_string(ray_str_ptr(req), ray_str_len(req));
  }
  return str != NULL && q_readonly_has(ray_str_ptr(str), ray_str_len(str));
}

/* ---- WAL auto-journal ---------------------------------------------------
 *
 * core/ipc.c eval_payload_core logs every inbound native SYNC frame to the
 * open journal BEFORE evaluating it, so a crash mid-handler still leaves the
 * message on disk and `.log.replay` rebuilds the state. A q frame reaches the
 * runtime through eval_request instead, so it has to do the same itself or a
 * Rayfall service fed over `-q` journals nothing.
 *
 * The frame is written in the NATIVE format (ray_ipc_header_t + ray_ser_raw
 * payload) because that is what the journal replays. Same rules as the core:
 *   - SYNC only. ASYNC frames and RESPONSEs are not logged (the core treats
 *     sync as the state-mutation channel, so background pings and pushes do
 *     not pollute the log). NOTE: q feeds usually push `neg[h](`upd;x)`, which
 *     is async and therefore NOT journaled; a q publisher that needs durable
 *     writes must use a sync send.
 *   - Nothing is written when no journal is open or while one is replaying
 *     (ray_journal_write_bytes is a no-op then).
 *   - The restricted bit of the current eval context is copied into the
 *     logged header so replay re-imposes it.
 *   - If the write fails the request is NOT evaluated and the client gets an
 *     `io` error: an un-logged mutation defeats the point of having a WAL.
 *
 * Replay-fidelity: the native replay evaluates the deserialized object with a
 * plain ray_eval and does not re-mark RAY_EVAL_LITERAL_FALLBACK (the mark is
 * not part of the wire format). A q `(`upd;(`a;1))` journaled verbatim would
 * therefore replay its argument list as a CALL. Rather than persist something
 * different from what ran, the request is turned into ONE data form: every
 * argument wrapped in `quote`, `(upd (quote (a 1)))` (symbol atoms and
 * lists alike are data, an all-symbol request is the call it dispatches as). That form is what
 * is journaled AND what eval_request evaluates, so live dispatch and replay
 * run the same expression by construction, including for a LIST argument
 * whose head names a callable (`(`upd;(`in;1 2))` hands `upd` the list on both
 * paths). Char-vector and non-list requests are journaled as they are, like
 * the core.
 *
 * Replay bound: the core's replay stops at a frame whose payload is larger
 * than 256 MiB (`hdr.size`), so a bigger one is refused here, before it is
 * written or evaluated: a handler must not succeed on a request whose log
 * entry would end recovery.
 *
 * Eval scope: the core evaluates an auto-journaled frame with the
 * auto-journal flag set, which makes `.log.write` refuse (the frame is
 * already in the log; a nested synthetic record would make replay differ
 * from the live run). q_read_body sets the same flag around the eval through
 * ray_ipc_set_auto_journal_eval when the core provides it. */
/* (quote v): `v` is borrowed. Returns an owned list or an error object. */
static ray_t *q_quote_of(ray_t *v, int64_t qid) {
  ray_t *q = ray_list_new(2);
  ray_t *head = ray_sym(qid);
  if (q == NULL || RAY_IS_ERR(q) || head == NULL || RAY_IS_ERR(head)) {
    if (q && !RAY_IS_ERR(q))
      ray_release(q);
    if (head && !RAY_IS_ERR(head))
      ray_release(head);
    return ray_error("oom", NULL);
  }
  q = ray_list_append(q, head);
  ray_release(head);
  if (q && !RAY_IS_ERR(q))
    q = ray_list_append(q, v);
  return q;
}

static ray_t *q_journal_form(ray_t *req) {
  int64_t qid = ray_sym_intern("quote", 5);
  /* An all-symbol call such as h (`f;`a;`b) is ONE symbol vector on the q
   * wire (q unifies the list). The dispatcher runs it as the call (f a b),
   * so journal that call; the vector itself would replay as a no-op. */
  if (req->type == RAY_SYM && ray_len(req) >= 2) {
    ray_t *out = ray_list_new(ray_len(req));
    for (int64_t i = 0; out && !RAY_IS_ERR(out) && i < ray_len(req); i++) {
      ray_t *a = ray_sym(ray_vec_get_sym_id(req, i));
      if (a == NULL || RAY_IS_ERR(a)) {
        ray_release(out);
        return ray_error("oom", NULL);
      }
      if (i == 0) {
        out = ray_list_append(out, a);
      } else {
        ray_t *q = q_quote_of(a, qid);
        out = (q && !RAY_IS_ERR(q)) ? ray_list_append(out, q) : q;
        if (q && !RAY_IS_ERR(q))
          ray_release(q);
      }
      ray_release(a);
    }
    return out;
  }
  if (req->type != RAY_LIST || ray_len(req) < 2)
    return NULL; /* journal the request itself */
  ray_t **elems = (ray_t **)ray_data(req);
  ray_t *out = ray_list_new(ray_len(req));
  if (out == NULL || RAY_IS_ERR(out))
    return out;
  out = ray_list_append(out, elems[0]);
  for (int64_t i = 1; out && !RAY_IS_ERR(out) && i < ray_len(req); i++) {
    /* Every argument is data: replay evaluates the frame without the live
     * path's literal fallback, so a symbol atom or symbol vector would be
     * looked up as a variable and a list would be run as a call.
     * `quote` is the identity, and numbers/strings evaluate to themselves,
     * so quoting unconditionally is exact. */
    ray_t *q = q_quote_of(elems[i], qid);
    if (q == NULL || RAY_IS_ERR(q)) {
      ray_release(out);
      return q ? q : ray_error("oom", NULL);
    }
    out = ray_list_append(out, q);
    ray_release(q);
  }
  return out;
}

/* Journal one inbound SYNC request. Returns NULL when it is safe to evaluate
 * (logged, or nothing to log), or an owned `io` error to reply with instead. */
#define Q_JOURNAL_MAX_PAYLOAD (256LL * 1024 * 1024)

int q_journal_size_ok(int64_t size) {
  return size > 0 && size <= Q_JOURNAL_MAX_PAYLOAD;
}

static ray_t *q_journal_request(ray_t *req) {
  if (req == NULL || RAY_IS_ERR(req) || !ray_journal_is_open())
    return NULL;
  /* The allow-list is consulted here, before anything is written: the write
   * precedes the evaluation, so this is the only point at which a read can
   * still be left out of the log. */
  if (q_readonly_request(req))
    return NULL;
#ifndef RAY_IPC_HAS_SET_AUTO_JOURNAL_EVAL
  /* A journaled request must be evaluated in the core's auto-journal scope,
   * or a nested `.log.write` appends a synthetic record the replay cannot
   * reproduce.  This core cannot set that scope, so refuse the request here,
   * before anything is appended or evaluated, rather than journal it unsafely. */
  return ray_error("domain", "journaling an inbound q request needs a "
                             "rayforce core with ray_ipc_set_auto_journal_eval; "
                             "request refused");
#endif
  /* With a sync hook installed the hook, not the default evaluation, is what
   * ran the request, so the log records the call of the dispatcher that
   * applies whatever hook is installed at replay time (see q_dispatch_sync). */
  ray_t *form = q_hooks[Q_HOOK_SYNC] != NULL ? q_dispatch_form(req)
                                             : q_journal_form(req);
  if (form != NULL && RAY_IS_ERR(form))
    return form;
  ray_t *obj = form ? form : req;

  int64_t size = ray_serde_size(obj);
  if (size > Q_JOURNAL_MAX_PAYLOAD) {
    if (form)
      ray_release(form);
    return ray_error("limit", "request of %lld bytes exceeds the %lld-byte limit "
                              "of a journal entry; refused",
                     (long long)size, (long long)Q_JOURNAL_MAX_PAYLOAD);
  }
  uint8_t *payload = size > 0 ? (uint8_t *)malloc((size_t)size) : NULL;
  ray_err_t je = RAY_ERR_IO;
  if (payload != NULL && ray_ser_raw(payload, obj) == size) {
    ray_ipc_header_t hdr = {
        .prefix = RAY_SERDE_PREFIX,
        .version = RAY_SERDE_WIRE_VERSION,
        .flags = ray_eval_get_restricted() ? RAY_IPC_FLAG_RESTRICTED : 0,
        .endian = RAY_SERDE_ENDIAN,
        .msgtype = RAY_IPC_MSG_SYNC,
        .size = size,
    };
    je = ray_journal_write_bytes(&hdr, payload, size);
  }
  free(payload);
  if (form)
    ray_release(form);
  if (je != RAY_OK) {
    fprintf(stderr, "log: ERROR  journal write failed (rc=%d) — refusing to "
                    "evaluate\n", (int)je);
    return ray_error("io", "journal write failed; mutation refused");
  }
  return NULL;
}

/* Encode `result` as a Q response and write it. A NULL result encodes as the
 * identity (::). q_encode stamps the header as SYNC, so flip the message-type
 * byte to RESPONSE before sending. */
static int64_t q_send_fn(int64_t fd, uint8_t *buf, int64_t len) {
  int flags = 0;
#ifdef MSG_NOSIGNAL
  flags |= MSG_NOSIGNAL;
#endif
  return (int64_t)send((int)fd, buf, (size_t)len, flags);
}

/* Queue a complete encoded frame on the connection's tx list and arm the
 * poll to write it. Takes ownership of `buf` (freed on every path). Used for
 * RESPONSEs and for pushed ASYNC frames alike: nothing here waits on the peer. */
/* Test seam: make the next unsent-tail allocation in q_queue_frame fail. */
static int q_test_fail_tail_alloc;
void q_test_fail_next_tail_alloc(void) { q_test_fail_tail_alloc = 1; }

/* A frame cannot be queued: it is over the cap. Nothing of it was written, and
 * the connection is as it was. */
enum { Q_QUEUE_TOO_LARGE = -3, Q_QUEUE_CONNECTION_LOST = -2 };

static int q_queue_frame(ray_poll_t *poll, ray_selector_t *sel, uint8_t *buf,
                         int64_t len) {
  /* Fast path: nothing is queued ahead of this frame, so write it straight
   * to the (non-blocking) socket. A small reply almost always fits the send
   * buffer, which saves the epoll_ctl(MOD) pair, the extra epoll_wait for
   * EPOLLOUT, the wasted recv the poll loop then tries, and the tx buffer
   * copy of the queue path. Only an unsent tail (EAGAIN or a short write)
   * falls through to the queue.
   *
   * Once a prefix is on the wire the frame can only be completed, never
   * withdrawn: the peer would read the next frame's bytes as the rest of this
   * one. So a queue/allocation refusal after `sent > 0` closes the connection
   * (the stream is unusable); the same refusal with nothing written leaves it
   * as it was. A hard send error always means the connection is dead. */
  int64_t sent = 0;
  int64_t id = sel->id;
  /* A frame over the cap could only be written when the socket happens to
   * take enough of it at once, and otherwise would fail on its tail with half
   * of it on the wire. Whether it goes out must not depend on the socket, so
   * it is refused whole, before a byte is written. `len` is the frame as sent,
   * header included, and replies are not compressed. */
  if (len > Q_MAX_BODY) {
    free(buf);
    return Q_QUEUE_TOO_LARGE;
  }
  if (sel->tx.buf == NULL) {
    while (sent < len) {
      int64_t n = q_send_fn(sel->fd, buf + sent, len - sent);
      if (n > 0) {
        sent += n;
        continue;
      }
      if (n < 0 && errno == EINTR)
        continue;
      if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        break;
      free(buf);
      /* EPIPE/ECONNRESET and other hard send failures mean this socket is no
       * longer usable even when the kernel accepted none of this frame. */
      ray_poll_deregister(poll, id);
      return Q_QUEUE_CONNECTION_LOST;
    }
    if (sent == len) {
      free(buf);
      return 0;
    }
  }
  int64_t queued = 0;
  for (ray_poll_buf_t *p = sel->tx.buf; p != NULL; p = p->next) {
    int64_t pending = p->size - p->offset;
    if (pending < 0 || queued > Q_MAX_BODY - pending) {
      free(buf);
      return -1;
    }
    queued += pending;
  }
  if (len - sent > Q_MAX_BODY - queued) {
    free(buf);
    if (sent > 0)
      ray_poll_deregister(poll, id);
    return -1;
  }
  ray_poll_buf_t *out = NULL;
  if (q_test_fail_tail_alloc)
    q_test_fail_tail_alloc = 0;
  else
    out = ray_poll_buf_new(len - sent);
  if (out == NULL) {
    free(buf);
    if (sent > 0)
      ray_poll_deregister(poll, id);
    return -1;
  }
  memcpy(out->data, buf + sent, (size_t)(len - sent));
  free(buf);
  if (sel->tx.buf == NULL) {
    sel->tx.buf = out;
  } else {
    ray_poll_buf_t *tail = sel->tx.buf;
    while (tail->next != NULL)
      tail = tail->next;
    tail->next = out;
  }
  ray_poll_tx_request(poll, sel);
  return 0;
}

/* `evaluated`: `result` is what evaluating this request produced. The pending
 * raise is only that evaluation's; a decode failure, a malformed frame or a
 * refused journal write never ran it, so those keep their own error text. */
static int q_send_result(ray_poll_t *poll, ray_selector_t *sel, ray_t *result,
                         int evaluated) {
  uint8_t *buf = NULL;
  int64_t len = 0;
  char err[128] = {0};
  /* An error object carries only its category. An uncaught (raise x) also
   * leaves the raised value in a separate VM slot; render that value as the
   * whole Q error text, matching kdb+'s `'<x>` rather than exposing Rayforce's
   * internal `domain` category. Ordinary engine errors still carry
   * "category: message" from the runtime's last-error slot. */
  ray_t *loaded = NULL;
  if (result != NULL && RAY_IS_ERR(result)) {
    char raised[256];
    int uncaught_raise = evaluated && Q_HAVE_RAISE(ray_raise_render) &&
                         ray_raise_render(raised, sizeof raised);
    const char *detail = uncaught_raise ? raised : ray_error_msg();
    if (detail != NULL) {
      char text[256];
      snprintf(text, sizeof text, "%s", detail);
      const char *code = ray_err_code(result);
      loaded = ray_error(uncaught_raise ? "" : (code ? code : "error"), "%s",
                         text);
      result = loaded;
    }
  }
  int enc = q_encode(result, &buf, &len, err, sizeof err);
  if (loaded != NULL)
    ray_error_free(loaded);
  if (enc < 0) {
    /* The text is the message, not the code: ray_error() keeps only 7 bytes
     * of a code, so passing it as the code sent a client "q: cann" for
     * "q: cannot encode ...". Same loading as above so q_encode frames
     * "category: message". */
    ray_t *e = ray_error("type", "%s", err[0] ? err : "q server: encode failed");
    int rc = q_encode(e, &buf, &len, err, sizeof err);
    q_release_any(e);
    if (rc < 0)
      return -1;
  }
  buf[1] = Q_MSG_RESPONSE;
  int64_t frame_len = len;
  int rc = q_queue_frame(poll, sel, buf, len);
  if (rc != Q_QUEUE_TOO_LARGE)
    return rc;
  /* The reply is over the cap: the caller gets an error for its request, in
   * place of the reply, and the connection stays usable. */
  ray_t *e =
      ray_error("limit", "reply of %lld bytes exceeds the %lld-byte limit",
                (long long)frame_len, (long long)Q_MAX_BODY);
  buf = NULL;
  len = 0;
  int erc = q_encode(e, &buf, &len, err, sizeof err);
  q_release_any(e);
  if (erc < 0)
    return -1;
  buf[1] = Q_MSG_RESPONSE;
  return q_queue_frame(poll, sel, buf, len);
}

static void q_close_listener(ray_poll_t *poll, ray_selector_t *sel) {
  (void)poll;
  ray_sock_close((ray_sock_t)sel->fd);
}

static void q_close_connection_sigpipe(ray_sock_t fd) {
#ifdef SO_NOSIGPIPE
  int yes = 1;
  setsockopt((int)fd, SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof yes);
#else
  (void)fd;
#endif
}

/* Replies and pushed frames are small and latency-bound: never hold them back
 * for Nagle (a pipelined client would otherwise see a delayed-ACK stall). */
static void q_set_nodelay(ray_sock_t fd) {
  int yes = 1;
  setsockopt((int)fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof yes);
}

static int64_t q_recv_fn(int64_t fd, uint8_t *buf, int64_t len) {
  return ray_sock_recv((ray_sock_t)fd, buf, (size_t)len);
}

static ray_t *q_read_handshake(ray_poll_t *poll, ray_selector_t *sel);
static ray_t *q_read_header(ray_poll_t *poll, ray_selector_t *sel);
static ray_t *q_read_body(ray_poll_t *poll, ray_selector_t *sel);
static void q_on_close(ray_poll_t *poll, ray_selector_t *sel);
static void q_fire_open_hook(int64_t id);

/* Accept callback on the listener selector. */
static ray_t *q_accept(ray_poll_t *poll, ray_selector_t *sel) {
  ray_sock_t nfd = ray_sock_accept((ray_sock_t)sel->fd);
  if (nfd == RAY_INVALID_SOCK)
    return NULL;
  ray_sock_set_nonblocking(nfd);
  q_close_connection_sigpipe(nfd);
  q_set_nodelay(nfd);

  q_conn_t *cd = (q_conn_t *)calloc(1, sizeof *cd);
  if (cd == NULL) {
    ray_sock_close(nfd);
    return NULL;
  }
  cd->magic = Q_CONN_MAGIC;
  cd->gen = q_conn_gen_next++;
  cd->listener_id = sel->id;
  cd->listener_serial = sel->serial;
#if Q_HAVE_LISTENER_AUTH
  /* The listener's role, else the poll's; read once, at accept. */
  cd->restricted = ray_poll_listener_restricted(poll, sel->id);
#else
  cd->restricted = poll->restricted;
#endif

  ray_poll_reg_t reg = {0};
  reg.fd = (int64_t)nfd;
  reg.type = RAY_SEL_SOCKET;
  reg.recv_fn = q_recv_fn;
  reg.send_fn = q_send_fn;
  reg.read_fn = q_read_handshake;
  reg.close_fn = q_on_close;
  reg.data = cd;

  int64_t id = ray_poll_register(poll, &reg);
  if (id < 0) {
    ray_sock_close(nfd);
    free(cd);
    return NULL;
  }
  /* Read the NUL-terminated login one byte at a time. */
  ray_selector_t *ns = ray_poll_get(poll, id);
  if (ns)
    ray_poll_rx_request(poll, ns, 1);
  return NULL;
}

/* Q login: "<user>[:<pass>]" + capability byte + NUL. A configured -u/-U
 * password is checked by the same core verifier as native IPC. */
static ray_t *q_read_handshake(ray_poll_t *poll, ray_selector_t *sel) {
  if (!sel->rx.buf || sel->rx.buf->offset < 1)
    return NULL;
  q_conn_t *cd = (q_conn_t *)sel->data;
  uint8_t b = sel->rx.buf->data[0];

  if (b == 0x00) {
#if Q_HAVE_LISTENER_AUTH
    /* The listener's password, else the poll's. A listener closed since the
     * accept (its id possibly taken by another) refuses the login. */
    if (!ray_poll_still(poll, cd->listener_id, cd->listener_serial) ||
        !ray_poll_listener_auth_check(
            poll, cd->listener_id, cd->hs,
            (size_t)(cd->hs_len > 0 ? cd->hs_len - 1 : 0))) {
#elif defined(RAY_POLL_AUTH_API)
    if (!ray_poll_auth_check(poll, cd->hs,
                             (size_t)(cd->hs_len > 0 ? cd->hs_len - 1 : 0))) {
#else
    /* No second password verifier: old cores must not serve credentials. */
    if (poll->auth_secret[0] != 0) {
#endif
      ray_poll_deregister(poll, sel->id);
      return NULL;
    }
    uint8_t reply = cd->cap < Q_CAP_MAX ? cd->cap : Q_CAP_MAX;
    cd->established = 1;
    ray_sock_send((ray_sock_t)sel->fd, &reply, 1);
    sel->rx.read_fn = q_read_header;
    ray_poll_rx_request(poll, sel, (int64_t)sizeof(q_header_t));
    /* Last: the hook may close this connection. */
    q_fire_open_hook(sel->id);
    return NULL;
  }
  if (cd->hs_len >= Q_MAX_HANDSHAKE) {
    ray_poll_deregister(poll, sel->id);
    return NULL;
  }
  cd->hs[cd->hs_len++] = b;
  cd->cap = b; /* last non-NUL byte wins (the capability byte) */
  ray_poll_rx_request(poll, sel, 1);
  return NULL;
}

static ray_t *q_read_header(ray_poll_t *poll, ray_selector_t *sel) {
  q_conn_t *cd = (q_conn_t *)sel->data;
  if (!sel->rx.buf || sel->rx.buf->offset < (int64_t)sizeof(q_header_t))
    return NULL;
  memcpy(&cd->hdr, sel->rx.buf->data, sizeof(q_header_t));

  if (cd->hdr.endianness != Q_LITTLE_ENDIAN) {
    ray_poll_deregister(poll, sel->id);
    return NULL;
  }
  int64_t body = (int64_t)cd->hdr.size - (int64_t)sizeof(q_header_t);
  if (body < 0 || body > q_conn_max_body(cd)) {
    ray_poll_deregister(poll, sel->id);
    return NULL;
  }
  if (cd->hdr.msgtype != Q_MSG_ASYNC && cd->hdr.msgtype != Q_MSG_SYNC &&
      cd->hdr.msgtype != Q_MSG_RESPONSE) {
    ray_poll_deregister(poll, sel->id);
    return NULL;
  }
  if (cd->hdr.compressed > 1) {
    ray_poll_deregister(poll, sel->id);
    return NULL;
  }
  if (cd->hdr.msgtype == Q_MSG_RESPONSE && !cd->outbound) {
    ray_poll_deregister(poll, sel->id);
    return NULL;
  }
  free(cd->rx_body);
  cd->rx_body = NULL;
  cd->rx_body_len = 0;
  cd->rx_body_cap = 0;
  cd->rx_body_total = body;
  if (body == 0) {
    if (cd->hdr.msgtype != Q_MSG_RESPONSE) {
      ray_poll_deregister(poll, sel->id);
      return NULL;
    }
    if (cd->sync_waiting && !cd->sync_ready) {
      cd->sync_resp = ray_error("empty", "q: empty response body");
      cd->sync_local = 1;
      cd->sync_ready = 1;
    }
    ray_poll_rx_request(poll, sel, (int64_t)sizeof(q_header_t));
    return NULL;
  }
  sel->rx.read_fn = q_read_body;
  ray_poll_rx_request(poll, sel,
                      body < Q_RX_CHUNK_SIZE ? body : Q_RX_CHUNK_SIZE);
  return NULL;
}

/* The selector in slot `id` if it still holds the connection of generation
 * `gen`, else NULL. */
static ray_selector_t *q_conn_selector(ray_poll_t *poll, int64_t id,
                                       uint64_t gen) {
  ray_selector_t *sel = ray_poll_get(poll, id);
  if (sel == NULL || sel->close_fn != q_on_close || sel->data == NULL)
    return NULL;
  const q_conn_t *cd = (const q_conn_t *)sel->data;
  return cd->magic == Q_CONN_MAGIC && cd->gen == gen ? sel : NULL;
}

/* ---- Query log (`.q.querylog`) --------------------------------------------
 * Off by default: a q request is not written to the core's query log unless
 * the embedder asks (`q_querylog_set`, `(.q.querylog true)`). Even then a row
 * is written only while the core's own log is on (`.sys.querylog.enable`,
 * `-Q 1`): that switch owns the ring, this one only says whether the q wire
 * feeds it. Both are process-wide. */
static int q_querylog_on;

int q_querylog_set(int on) {
  q_querylog_on = on != 0;
  return q_querylog_on;
}

int q_querylog_get(void) { return q_querylog_on; }

void q_querylog_forget(void) { q_querylog_on = 0; }

/* The query text a log row carries. A string request is the text itself.
 * Anything else is summarised, not formatted: a push is a list whose head
 * names the handler and whose payload can be a hundred megabytes of table,
 * and formatting that back to source would cost more than evaluating it.
 * The head and the frame's size say what it was. Returns the length written
 * into `out`, at most `cap`. */
static size_t q_log_source(ray_t *req, int64_t body, char *out, size_t cap) {
  int n;
  if (req == NULL || RAY_IS_ERR(req)) {
    n = snprintf(out, cap, "malformed request, %lld B", (long long)body);
  } else if (req->type == -RAY_STR) {
    size_t len = ray_str_len(req);
    if (len > cap)
      len = cap;
    memcpy(out, ray_str_ptr(req), len);
    return len;
  } else {
    ray_t *name = NULL;
    if (req->type == RAY_LIST && ray_len(req) > 0) {
      ray_t *head = ((ray_t **)ray_data(req))[0];
      if (head && head->type == -RAY_SYM)
        name = ray_sym_str(head->i64);
    }
    if (name && !RAY_IS_ERR(name))
      n = snprintf(out, cap, "(%.*s ...) %lld B", (int)ray_str_len(name),
                   ray_str_ptr(name), (long long)body);
    else
      n = snprintf(out, cap, "(...) %lld B", (long long)body);
  }
  if (n < 0)
    return 0;
  return (size_t)n < cap ? (size_t)n : cap;
}

/* The core's ray_qlog_end gained a trailing `const char *dropped` (the code of
 * an error the caller freed instead of returning) after v3.6.0, and no macro
 * marks it. _Generic picks, by the declared type of ray_qlog_end, the one
 * wrapper whose parameter has exactly that type, so each core is called through
 * its own signature and the other wrapper is never called. Both record the
 * same row: this server keeps the error until the row is written, so the
 * status needs no `dropped`. */
typedef void (*q_qlog_end4_t)(ray_qlog_ctx_t *, const char *, size_t, ray_t *);
typedef void (*q_qlog_end5_t)(ray_qlog_ctx_t *, const char *, size_t, ray_t *,
                              const char *);

static void q_qlog_end_v4(q_qlog_end4_t fn, ray_qlog_ctx_t *qc, const char *src,
                          size_t len, ray_t *result) {
  fn(qc, src, len, result);
}

static void q_qlog_end_v5(q_qlog_end5_t fn, ray_qlog_ctx_t *qc, const char *src,
                          size_t len, ray_t *result) {
  fn(qc, src, len, result, NULL);
}

#define Q_QLOG_END(qc, src, len, result)                                       \
  _Generic(&ray_qlog_end,                                                      \
      q_qlog_end4_t: q_qlog_end_v4,                                            \
      q_qlog_end5_t: q_qlog_end_v5)(&ray_qlog_end, qc, src, len, result)

/* Close a request's log scope: one row with its status (the error's code
 * when `result` is one) and duration. A no-op when the scope was not opened. */
static void q_qlog_finish(ray_qlog_ctx_t *qc, ray_t *req, int64_t body,
                          ray_t *result) {
  if (!qc->measure.active)
    return;
  char qsrc[RAY_QLOG_QUERY_MAX];
  size_t qsrc_len = q_log_source(req, body, qsrc, sizeof qsrc);
  Q_QLOG_END(qc, qsrc, qsrc_len, result);
}

static ray_t *q_read_body(ray_poll_t *poll, ray_selector_t *sel) {
  q_conn_t *cd = (q_conn_t *)sel->data;
  if (!sel->rx.buf || sel->rx.buf->offset <= 0)
    return NULL;

  int64_t received = sel->rx.buf->offset;
  int64_t needed = cd->rx_body_len + received;
  if (needed < cd->rx_body_len || needed > cd->rx_body_total) {
    ray_poll_deregister(poll, sel->id);
    return NULL;
  }
  if (needed > cd->rx_body_cap) {
    int64_t cap = cd->rx_body_cap
                      ? cd->rx_body_cap
                      : (cd->rx_body_total < Q_RX_CHUNK_SIZE
                             ? cd->rx_body_total
                             : Q_RX_CHUNK_SIZE);
    while (cap < needed) {
      if (cap > cd->rx_body_total / 2) {
        cap = cd->rx_body_total;
        break;
      }
      cap *= 2;
    }
    uint8_t *body = (uint8_t *)realloc(cd->rx_body, (size_t)cap);
    if (body == NULL) {
      ray_poll_deregister(poll, sel->id);
      return NULL;
    }
    cd->rx_body = body;
    cd->rx_body_cap = cap;
  }
  memcpy(cd->rx_body + cd->rx_body_len, sel->rx.buf->data,
         (size_t)received);
  cd->rx_body_len = needed;

  if (cd->rx_body_len < cd->rx_body_total) {
    int64_t left = cd->rx_body_total - cd->rx_body_len;
    ray_poll_rx_request(poll, sel,
                        left < Q_RX_CHUNK_SIZE ? left : Q_RX_CHUNK_SIZE);
    return NULL;
  }

  /* The pending raise belongs to one request. A leftover from an earlier one
   * must not reach this request's reply, so drop it before anything here can
   * fail. Only the outermost request: a handler that pumps this connection
   * from inside another evaluation (see q_current_handle) must not lose the
   * enclosing evaluation's state. */
  if (q_current_handle < 0)
    q_raise_clear();

  /* q_decode fully materializes the request into ray_t objects, so the rx
   * buffer is free to reuse the moment it returns. */
  q_header_t hdr = cd->hdr;
  int64_t id = sel->id;
  char err[128] = {0};
  int64_t body_len = cd->rx_body_len;
  /* Opt-in query log (`.q.querylog`): one row per request this server
   * evaluates, decode included, as the native IPC server records its own. A
   * RESPONSE is data for a parked q_conn_send, not a query, and stays out.
   * A no-op unless enabled here and in the core. */
  ray_qlog_ctx_t qc = {0};
  if (q_querylog_on && hdr.msgtype != Q_MSG_RESPONSE)
    ray_qlog_begin(&qc);
  ray_t *req = q_decode_bounded(cd->rx_body, cd->rx_body_len, hdr.compressed,
                                q_conn_max_body(cd), err, sizeof err);
  /* Kept for the close below. The error's code holds 7 bytes, and the next
   * error made on this thread replaces its message, so copy the message now.
   * A compressed frame's body opens with the size it declares uncompressed,
   * which says more about a refused frame than its size on the wire. */
  char reason[256] = {0};
  if (req != NULL && RAY_IS_ERR(req)) {
    const char *msg = ray_error_msg();
    snprintf(reason, sizeof reason, "%s", msg ? msg : ray_err_code(req));
  }
  uint32_t size_uncompressed = 0;
  if (hdr.compressed && cd->rx_body_len >= 4)
    memcpy(&size_uncompressed, cd->rx_body, sizeof size_uncompressed);
  /* Whether the body is a q error frame (type byte 0x80), so that an error
   * value decoded from a RESPONSE is known to be the peer's own error and not
   * the decoder's complaint about a malformed body. A compressed body opens
   * with its 4-byte size and a flag byte whose low bit is clear in any frame
   * q_decode accepts (no earlier byte to copy from), so its first decoded
   * byte is the body's sixth. An uncompressed error frame also needs the NUL
   * that ends its text, else the decoder reports it malformed. A compressed
   * one is not scanned for it: rare enough to take as the peer's. */
  int err_frame;
  if (!hdr.compressed)
    err_frame = cd->rx_body_len > 1 && cd->rx_body[0] == 0x80 &&
                memchr(cd->rx_body + 1, 0, (size_t)(cd->rx_body_len - 1));
  else
    err_frame = cd->rx_body_len > 5 && cd->rx_body[5] == 0x80;
  free(cd->rx_body);
  cd->rx_body = NULL;
  cd->rx_body_len = 0;
  cd->rx_body_cap = 0;
  cd->rx_body_total = 0;

  sel->rx.read_fn = q_read_header;
  ray_poll_rx_request(poll, sel, (int64_t)sizeof(q_header_t));

  /* A RESPONSE belongs to the q_conn_send parked on this connection — it is
   * data, not something to evaluate. */
  if (hdr.msgtype == Q_MSG_RESPONSE) {
    int undecoded = req == NULL;
    if (undecoded)
      req = ray_error("q client: malformed response", "%s",
                      err[0] ? err : "decode failed");
    if (cd->sync_waiting && !cd->sync_ready) {
      cd->sync_resp = req;
      cd->sync_local = undecoded || (RAY_IS_ERR(req) && !err_frame);
      cd->sync_ready = 1;
    } else {
      fprintf(stderr, "q: unsolicited response frame dropped\n");
      q_release_any(req);
    }
    return NULL;
  }

  /* A frame a connection this process opened cannot decode is a hole in what
   * its peer sent. Nothing fills it: the peer will not send it again, and
   * the handler that should have seen it never runs. Closing makes the hole
   * a dead connection, which a subscriber notices and reconnects from. A kdb+
   * peer cannot push an error value, so from one an error here is the
   * decode's own. A rayforce-q peer can, since q_encode writes an error as
   * one, and that is treated the same: the subscriber cannot use it either.
   * An inbound peer gets the error instead, below, as it always has. */
  if (cd->outbound && (req == NULL || RAY_IS_ERR(req))) {
    if (hdr.compressed)
      fprintf(stderr,
              "q: a pushed frame of %u bytes, %u uncompressed, did not "
              "decode, closing the connection: %s\n",
              (unsigned)hdr.size, (unsigned)size_uncompressed,
              req ? reason : (err[0] ? err : "decode failed"));
    else
      fprintf(stderr,
              "q: a pushed frame of %u bytes did not decode, closing the "
              "connection: %s\n",
              (unsigned)hdr.size,
              req ? reason : (err[0] ? err : "decode failed"));
    if (qc.measure.active) {
      ray_t *bad = req ? req : ray_error("q server: malformed request", NULL);
      q_qlog_finish(&qc, bad, body_len, bad);
      if (req == NULL)
        q_release_any(bad);
    }
    q_release_any(req);
    ray_poll_deregister(poll, id);
    return NULL;
  }

  /* Published for the handler's duration only, and restored rather than
   * cleared: a handler that pumps another connection (a .q.send on it)
   * dispatches that connection's frames from inside this one. */
  uint64_t gen = cd->gen; /* the handler may close this connection */
  int64_t prev_handle = q_current_handle;
  q_current_handle = id; /* inbound and outbound alike */
  q_restrict_save_t prev_restricted;
  q_restrict_enter(cd->restricted != 0, &prev_restricted);
  ray_t *result = NULL;
  int evaluated = 0; /* result came from evaluating req */
  int journaled = req && !RAY_IS_ERR(req) && hdr.msgtype == Q_MSG_SYNC &&
                  ray_journal_is_open() && !q_readonly_request(req);
  /* Source text is a much wider authority than a subscriber or restricted
   * listener needs. Refuse it before hooks and before the WAL: replay must
   * never turn a request rejected live into executable input. */
  /* The head of a refused string is kept for the async log line below, once
   * req is released: it is what tells a refusal from a hook error. */
  char refused[64 * 4 + 1] = "";
  int source_refused = 0;
  if (cd->restricted && req && !RAY_IS_ERR(req) && req->type == -RAY_STR) {
    result = q_source_refused();
    source_refused = 1;
    size_t n = ray_str_len(req);
    q_log_escape(refused, sizeof refused, ray_str_ptr(req), n < 64 ? n : 64);
  }
  if (result == NULL)
    result = q_nul_refused(req); /* before a hook and the WAL, as above */
  if (result == NULL && req && hdr.msgtype == Q_MSG_SYNC)
    result = q_journal_request(req); /* io/limit error => do not evaluate */
  if (result == NULL) {
#ifdef RAY_IPC_HAS_SET_AUTO_JOURNAL_EVAL
    /* The core's scope for an auto-journaled eval: `.log.write` refuses. */
    bool prev_scope = ray_ipc_set_auto_journal_eval(
        journaled ? true : ray_ipc_auto_journal_eval());
#else
    (void)journaled;
#endif
    evaluated = req != NULL && !RAY_IS_ERR(req);
    result = req ? eval_request(req, hdr.msgtype)
                 : ray_error("q server: malformed request", "%s",
                             err[0] ? err : "q server: decode failed");
#ifdef RAY_IPC_HAS_SET_AUTO_JOURNAL_EVAL
    ray_ipc_set_auto_journal_eval(prev_scope);
#endif
  }
  q_restrict_leave(&prev_restricted);
  q_current_handle = prev_handle;
  q_qlog_finish(&qc, req, body_len, result);
  if (req)
    q_release_any(req);

  if (hdr.msgtype !=
      Q_MSG_ASYNC) { /* sync expects a response, async does not */
    /* eval may have closed this connection, and another peer may have taken
     * its slot before the reply is queued: the slot id alone would send this
     * reply to the newcomer, or drop it on a send failure. */
    ray_selector_t *cur = q_conn_selector(poll, id, gen);
    if (cur && q_send_result(poll, cur, result, evaluated) < 0 &&
        q_conn_selector(poll, id, gen) != NULL) /* may be closed already */
      ray_poll_deregister(poll, id);
  } else if (result != NULL && RAY_IS_ERR(result)) {
    /* Async has no reply channel, so an error here would vanish silently —
     * the one place an operator could learn a push handler is broken. */
    char msg[128 * 4 + 1];
    char raised[256];
    const char *detail = ray_error_msg();
    /* A raise leaves its value in a separate slot, not here. Only a frame
     * that was evaluated owns it: otherwise the slot holds an earlier
     * request's raise (as in q_send_result). */
    if (evaluated && Q_HAVE_RAISE(ray_raise_render) &&
        ray_raise_render(raised, sizeof raised))
      detail = raised;
    const char *code = ray_err_code(result);
    q_log_escape(msg, sizeof msg, detail, detail ? strnlen(detail, 128) : 0);
    if (source_refused)
      fprintf(stderr,
              "q: async message raised an error (handle=%lld code=%s "
              "msg=\"%s\" text=\"%s\")\n",
              (long long)id, code ? code : "error", msg, refused);
    else
      fprintf(stderr,
              "q: async message raised an error (handle=%lld code=%s "
              "msg=\"%s\")\n",
              (long long)id, code ? code : "error", msg);
  }
  if (result)
    q_release_any(result);
  /* The reply (or the async drop) consumed the request's raise. */
  if (q_current_handle < 0)
    q_raise_clear();
  return NULL;
}

/* `.q.on 'open`: once per inbound connection, as its handshake completes and
 * before any frame is read, so the hook can read `.q.handle`. Errors are
 * logged and swallowed, as for 'close: the connection stays open. The hook may
 * close the connection, so the caller must not touch it afterwards. */
static void q_fire_open_hook(int64_t id) {
  ray_t *hook = q_hooks[Q_HOOK_OPEN];
  if (hook == NULL || __VM == NULL)
    return;
  ray_t *arg = ray_i64(id);
  if (arg == NULL || RAY_IS_ERR(arg))
    return;
  int64_t prev = q_current_handle;
  q_current_handle = id;
  q_raise_clear();
  ray_t *r = q_call_hook(hook, arg);
  q_current_handle = prev;
  if (r != NULL && RAY_IS_ERR(r))
    fprintf(stderr, "q: .q.on open hook raised an error (handle=%lld)\n",
            (long long)id);
  ray_release(arg);
  q_release_any(r);
}

/* `.q.on 'close`: once per established inbound connection, just before its
 * state is torn down, so the hook can still read `.q.handle`. Errors are
 * logged and swallowed -- a buggy hook must not wedge teardown. */
static void q_fire_close_hook(int64_t id) {
  ray_t *hook = q_hooks[Q_HOOK_CLOSE];
  if (hook == NULL || __VM == NULL)
    return;
  ray_t *arg = ray_i64(id);
  if (arg == NULL || RAY_IS_ERR(arg))
    return;
  int64_t prev = q_current_handle;
  q_current_handle = id;
  q_raise_clear();
  ray_t *r = q_call_hook(hook, arg);
  q_current_handle = prev;
  if (r != NULL && RAY_IS_ERR(r))
    fprintf(stderr, "q: .q.on close hook raised an error (handle=%lld)\n",
            (long long)id);
  ray_release(arg);
  q_release_any(r);
}

static void q_on_close(ray_poll_t *poll, ray_selector_t *sel) {
  (void)poll;
  if (sel->data) {
    q_conn_t *cd = (q_conn_t *)sel->data;
    if (!cd->outbound && cd->established) {
      cd->closing = 1;
      q_fire_close_hook(sel->id);
    }
    /* A RESPONSE deposited for a sync wait that never consumed it (peer died
     * mid-round-trip) would otherwise leak. */
    if (cd->sync_resp)
      q_release_any(cd->sync_resp);
    cd->magic = 0;
    free(cd->rx_body);
    free(cd);
    sel->data = NULL;
  }
  ray_sock_close((ray_sock_t)sel->fd);
}

/* Register a Q-protocol listener on `poll`. */
int64_t q_serve_at(ray_poll_t *poll, const char *host, int port) {
  if (poll == NULL)
    return -1;
#if Q_HAVE_LISTENER_PORT
  if (port < 0 || port > 65535) {
    fprintf(stderr, "q: invalid port %d (expected 0..65535)\n", port);
    return -1;
  }
#else
  if (port < 1 || port > 65535) {
    fprintf(stderr, "q: invalid port %d (expected 1..65535)\n", port);
    return -1;
  }
#endif
  int bound = host != NULL && *host != '\0';
  /* A NULL or empty host is the wildcard; a host that is not an IPv4 address
   * fails the bind loudly, never falling back to all interfaces. */
  ray_sock_t fd = ray_sock_listen_at(bound ? host : NULL, (uint16_t)port);
  if (fd == RAY_INVALID_SOCK) {
    if (bound)
      fprintf(stderr, "q: cannot listen on %s:%d (in use, or not an IPv4 address?)\n",
              host, port);
    else
      fprintf(stderr, "q: cannot listen on port %d (in use?)\n", port);
    return -1;
  }
  ray_sock_set_nonblocking(fd);

  ray_poll_reg_t reg = {0};
  reg.fd = (int64_t)fd;
  reg.type = RAY_SEL_SOCKET;
  reg.read_fn = q_accept;
  reg.close_fn = q_close_listener;

  int64_t id = ray_poll_register(poll, &reg);
  if (id < 0) {
    ray_sock_close(fd);
    return -1;
  }
#if Q_HAVE_LISTENER_AUTH
  /* The core's listener mark, as ray_ipc_listen_at sets it: q_accept and
   * q_read_handshake honour a per-listener setting, so the core may take
   * one for this id. */
  ray_selector_t *ls = ray_poll_get(poll, id);
  if (ls)
    ls->listener = true;
#endif
  q_hooks_anchor(poll);
  /* Port 0 asked the kernel for one: log the port it gave. */
  if (port == 0) {
    int got = q_serve_port(poll, id);
    if (got > 0)
      port = got;
  }
  if (bound)
    fprintf(stderr, "q: listening on %s:%d (Rayfall over the Q wire)\n", host,
            port);
  else
    fprintf(stderr, "q: listening on %d (Rayfall over the Q wire)\n", port);
  return id;
}

int64_t q_serve(ray_poll_t *poll, int port) {
  return q_serve_at(poll, NULL, port);
}

/* The close callback tells a q listener from a q connection, or another
 * wire's selector, that has the id now. With Q_HAVE_LISTENER_AUTH the core's
 * ray_poll_listener_port answers for a q listener too. */
int q_serve_port(ray_poll_t *poll, int64_t id) {
  if (poll == NULL || id < 0)
    return -1;
  ray_selector_t *sel = ray_poll_get(poll, id);
  if (sel == NULL || sel->type != RAY_SEL_SOCKET ||
      sel->close_fn != q_close_listener)
    return -1;
  struct sockaddr_storage ss;
  socklen_t len = (socklen_t)sizeof ss;
  memset(&ss, 0, sizeof ss);
  if (getsockname((int)sel->fd, (struct sockaddr *)&ss, &len) != 0)
    return -1;
  if (ss.ss_family == AF_INET)
    return (int)ntohs(((struct sockaddr_in *)&ss)->sin_port);
  if (ss.ss_family == AF_INET6)
    return (int)ntohs(((struct sockaddr_in6 *)&ss)->sin6_port);
  return -1;
}

/* ===================== Outbound connections ===============================
 * A q.c client fd is a blocking socket nobody watches, so a frame the peer
 * pushes (a q publisher's `neg[h](`upd;data)`) sits in the receive buffer
 * until the next q_send reads it AS ITS OWN RESPONSE. Attaching the fd to the
 * poll fixes that: the event loop reads every frame and routes it by type —
 * RESPONSE to the waiting q_conn_send, anything else through the same
 * eval_request as an inbound request. Being a subscriber is then just being
 * a q process that happens to run Rayfall.
 * ======================================================================== */

/* Drain whatever is readable on one connection through its rx state machine
 * WITHOUT blocking. Returns 0 when the socket is dry, -1 if the selector was
 * deregistered (peer closed or protocol error). Mirrors conn_pump in
 * core/ipc.c. */
static ray_selector_t *q_conn_selector(ray_poll_t *poll, int64_t id,
                                       uint64_t gen);
static int q_conn_pump(ray_poll_t *poll, int64_t id) {
  for (;;) {
    ray_selector_t *sel = ray_poll_get(poll, id);
    if (sel == NULL)
      return -1;
    if (!sel->rx.buf || !sel->rx.recv_fn || !sel->rx.read_fn)
      return 0;
    while (sel->rx.buf->offset < sel->rx.buf->size) {
      int64_t nr =
          sel->rx.recv_fn(sel->fd, sel->rx.buf->data + sel->rx.buf->offset,
                          sel->rx.buf->size - sel->rx.buf->offset);
      if (nr <= 0) {
        if (nr < 0 && errno == EINTR)
          continue;
        if (nr < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
          return 0; /* drained — caller decides whether to wait */
        ray_poll_deregister(poll, id);
        return -1;
      }
      sel->rx.buf->offset += nr;
    }
    /* Phase buffer complete — advance the state machine. read_fn may
     * deregister or re-arm the selector; the loop re-validates either way. */
    q_conn_t *data = (q_conn_t *)sel->data;
    uint64_t gen = data->gen;
    sel->rx.read_fn(poll, sel);
    sel = q_conn_selector(poll, id, gen);
    if (sel == NULL)
      return -1;
    if (data->sync_ready)
      return 0;
  }
}

/* Send a complete frame without letting a slow peer park the shared event
 * loop forever. The socket is nonblocking; a configured timeout covers both
 * readiness waits and short writes. */
static int q_send_frame_until(int fd, const uint8_t *buf, size_t len,
                              int bounded, int64_t deadline_ms) {
  size_t sent = 0;
  while (sent < len) {
    int flags = 0;
#ifdef MSG_NOSIGNAL
    flags |= MSG_NOSIGNAL;
#endif
    ssize_t n = send(fd, buf + sent, len - sent, flags);
    if (n > 0) {
      sent += (size_t)n;
      continue;
    }
    if (n == 0) {
      errno = EPIPE;
      return -1;
    }
    if (errno == EINTR)
      continue;
    if (errno != EAGAIN && errno != EWOULDBLOCK)
      return -1;

    int wait_ms = -1;
    if (bounded) {
      int64_t left = deadline_ms - ray_time_now_ms();
      if (left <= 0) {
        errno = ETIMEDOUT;
        return -1;
      }
      wait_ms = left > INT_MAX ? INT_MAX : (int)left;
    }
    struct pollfd pfd = {.fd = fd, .events = POLLOUT};
    int ready;
    do {
      ready = poll(&pfd, 1, wait_ms);
    } while (ready < 0 && errno == EINTR);
    if (ready == 0) {
      errno = ETIMEDOUT;
      return -1;
    }
    if (ready < 0)
      return -1;
  }
  return 0;
}

/* Write whatever is queued on the selector (RESPONSEs, posted frames) before
 * a direct write of our own, so the two never interleave inside a frame.
 * Mirrors conn_tx_drain_blocking in core/ipc.c. */
static int q_drain_tx(ray_poll_t *poll, ray_selector_t *sel, int bounded,
                      int64_t deadline_ms) {
  while (sel->tx.buf != NULL) {
    ray_poll_buf_t *b = sel->tx.buf;
    int64_t rem = b->size - b->offset;
    if (rem > 0 && q_send_frame_until((int)sel->fd, b->data + b->offset,
                                      (size_t)rem, bounded, deadline_ms) < 0)
      return -1;
    sel->tx.buf = b->next;
    b->next = NULL;
    ray_poll_buf_free(b);
  }
  ray_poll_tx_cancel(poll, sel);
  return 0;
}

/* The per-operation timeout q_connect applied to the socket (SO_RCVTIMEO).
 * Once the fd is non-blocking under a poll, the kernel no longer enforces
 * it, so q_conn_send has to — read it here before the switch. 0 = none. */
static int q_sock_recv_timeout_ms(int fd) {
  struct timeval tv = {0, 0};
  socklen_t n = sizeof tv;
  if (getsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, &n) < 0)
    return 0;
  int64_t ms = (int64_t)tv.tv_sec * 1000 + tv.tv_usec / 1000;
  return ms > INT32_MAX ? INT32_MAX : (int)ms;
}

int64_t q_conn_attach(ray_poll_t *poll, int fd) {
  return q_conn_attach_opts(poll, fd, 0);
}

int64_t q_conn_attach_opts(ray_poll_t *poll, int fd, unsigned flags) {
  if (poll == NULL || fd < 0 || (flags & ~Q_CONN_TRUSTED) != 0)
    return -1;
  int timeout_ms = q_sock_recv_timeout_ms(fd);
  ray_sock_set_nonblocking((ray_sock_t)fd);
  q_close_connection_sigpipe((ray_sock_t)fd);
  q_set_nodelay((ray_sock_t)fd);

  q_conn_t *cd = (q_conn_t *)calloc(1, sizeof *cd);
  if (cd == NULL)
    return -1;
  cd->magic = Q_CONN_MAGIC;
  cd->gen = q_conn_gen_next++;
  cd->outbound = 1;
  /* Restricted mode guards against peers that connect to us. A peer the
   * embedder dialed and marked trusted is evaluated as its own code. */
  cd->listener_id = -1; /* dialled out: no listener */
  cd->restricted = (flags & Q_CONN_TRUSTED) ? 0 : poll->restricted;
  cd->established = 1;
  cd->sync_timeout_ms = timeout_ms;

  ray_poll_reg_t reg = {0};
  reg.fd = (int64_t)fd;
  reg.type = RAY_SEL_SOCKET;
  reg.recv_fn = q_recv_fn;
  reg.send_fn = q_send_fn;
  reg.read_fn = q_read_header; /* q_connect already did the handshake */
  reg.close_fn = q_on_close;
  reg.data = cd;

  int64_t id = ray_poll_register(poll, &reg);
  if (id < 0) {
    free(cd);
    return -1;
  }
  ray_selector_t *sel = ray_poll_get(poll, id);
  if (sel)
    ray_poll_rx_request(poll, sel, (int64_t)sizeof(q_header_t));
  q_hooks_anchor(poll);
  return id;
}

ray_t *q_conn_send(ray_poll_t *poll, int64_t id, ray_t *msg) {
  return q_conn_send_ex(poll, id, msg, NULL);
}

ray_t *q_conn_send_ex(ray_poll_t *poll, int64_t id, ray_t *msg, int *local) {
  /* Every return below is this module's own error except the one that hands
   * over a deposited RESPONSE, which says for itself. */
  if (local != NULL)
    *local = 1;
  ray_selector_t *sel = poll ? ray_poll_get(poll, id) : NULL;
  if (sel == NULL || sel->close_fn != q_on_close || sel->data == NULL ||
      ((q_conn_t *)sel->data)->magic != Q_CONN_MAGIC ||
      ((q_conn_t *)sel->data)->closing)
    return ray_error("handle", "q: not an open connection");
  q_conn_t *cd = (q_conn_t *)sel->data;
  if (cd->sync_waiting)
    /* Two waiters cannot both claim the next RESPONSE — this is a handler
     * that called back into the connection it was dispatched from. */
    return ray_error("io", "q: nested sync send on busy handle");

  uint8_t *req = NULL;
  int64_t req_len = 0;
  char err[128] = {0};
  if (q_encode(msg, &req, &req_len, err, sizeof err) < 0)
    return ray_error("send", "%s", err[0] ? err : "q: encode failed");
  int bounded = cd->sync_timeout_ms > 0;
  int64_t deadline_ms = bounded ? ray_time_now_ms() + cd->sync_timeout_ms : 0;
  /* Frames posted earlier may still be queued: they go first. */
  int send_rc = q_drain_tx(poll, sel, bounded, deadline_ms);
  if (send_rc == 0)
    send_rc = q_send_frame_until((int)sel->fd, req, (size_t)req_len, bounded,
                                   deadline_ms);
  free(req);
  if (send_rc < 0) {
    const char *code = errno == ETIMEDOUT ? "timeout" : "io";
    ray_poll_deregister(poll, id);
    return ray_error(code, "q: send failed");
  }

  uint64_t gen = cd->gen;
  cd->sync_waiting = 1;
  cd->sync_ready = 0;
  cd->sync_local = 0;
  cd->sync_resp = NULL;

  /* The socket's recv timeout is the whole round-trip's budget, as it is on
   * the blocking path where the kernel enforces it per recv. */
  for (;;) {
    /* Process what is already readable, then block for more. The pump can
     * deregister the selector (peer died), which frees cd — so re-resolve and
     * check the generation before touching it. The check also guards against
     * this id (and the freed state's address) being reused by a connection
     * opened inside a dispatched message handler. */
    int rc = q_conn_pump(poll, id);
    sel = q_conn_selector(poll, id, gen);
    if (sel == NULL)
      return ray_error("io", "q: connection closed");
    if (cd->sync_ready) {
      ray_t *result = cd->sync_resp;
      int resp_local = cd->sync_local || result == NULL;
      cd->sync_resp = NULL;
      cd->sync_ready = 0;
      cd->sync_local = 0;
      cd->sync_waiting = 0;
      if (local != NULL)
        *local = resp_local;
      return result ? result : ray_error("io", "q: bad response");
    }
    if (rc < 0)
      return ray_error("io", "q: connection closed");
    int wait_ms = -1;
    if (bounded) {
      int64_t left = deadline_ms - ray_time_now_ms();
      if (left <= 0) {
        /* The request is in flight and its RESPONSE may still land; left
         * open, the next sync send on this handle would claim it as its
         * own reply. Tear the connection down and let the caller
         * reconnect. q_on_close frees cd. */
        ray_poll_deregister(poll, id);
        return ray_error("timeout", "q: response timed out");
      }
      wait_ms = left > INT32_MAX ? INT32_MAX : (int)left;
    }
    int w = ray_sock_wait_readable_intr((ray_sock_t)sel->fd, wait_ms);
    if (w == -2 || w == 0)
      continue; /* signal, or the slice elapsed — the deadline check decides */
    if (w < 0) {
      cd->sync_waiting = 0;
      return ray_error("io", "q: recv failed");
    }
  }
}

ray_t *q_conn_post(ray_poll_t *poll, int64_t id, ray_t *msg) {
  ray_selector_t *sel = poll ? ray_poll_get(poll, id) : NULL;
  if (sel == NULL || sel->close_fn != q_on_close || sel->data == NULL ||
      ((q_conn_t *)sel->data)->magic != Q_CONN_MAGIC ||
      ((q_conn_t *)sel->data)->closing || !((q_conn_t *)sel->data)->established)
    return ray_error("handle", "q: not an open connection");
  uint8_t *buf = NULL;
  int64_t len = 0;
  char err[128] = {0};
  if (q_encode(msg, &buf, &len, err, sizeof err) < 0)
    return ray_error("io", "%s", err[0] ? err : "q: encode failed");
  buf[1] = Q_MSG_ASYNC; /* q_encode stamps SYNC */
  /* Written at once when the socket takes it, else queued for the poll to
   * flush when it is writable, so a slow subscriber cannot stall the
   * publisher. */
  int queued = q_queue_frame(poll, sel, buf, len);
  if (queued < 0) {
    if (queued == Q_QUEUE_TOO_LARGE)
      return ray_error("limit",
                       "q: frame of %lld bytes exceeds the %lld-byte "
                       "limit; not sent",
                       (long long)len, (long long)Q_MAX_BODY);
    if (queued == Q_QUEUE_CONNECTION_LOST)
      return ray_error("io", "q: post failed; connection closed");
    if (!q_conn_is_handle(poll, id))
      return ray_error("io", "q: post failed after part of the frame was "
                             "sent; connection closed");
    return ray_error("io", "q: post queue full or out of memory");
  }
  return NULL;
}

/* Bytes in `sel`'s outbound queue that the socket has not taken yet, the sum
 * q_queue_frame bounds by Q_MAX_BODY. */
static int64_t q_tx_pending(const ray_selector_t *sel) {
  int64_t queued = 0;
  for (const ray_poll_buf_t *p = sel->tx.buf; p != NULL; p = p->next)
    if (p->size > p->offset)
      queued += p->size - p->offset;
  return queued;
}

/* Append `v` to the I64 column `*col`; false (column released) on failure. */
static int q_col_push(ray_t **col, int64_t v) {
  ray_t *next = ray_vec_append(*col, &v);
  if (next == NULL || RAY_IS_ERR(next)) {
    ray_release(*col);
    *col = NULL;
    return 0;
  }
  *col = next;
  return 1;
}

ray_t *q_conn_table(ray_poll_t *poll) {
  static const char *const names[3] = {"handle", "queued_bytes",
                                       "limit_bytes"};
  ray_t *cols[3];
  for (int c = 0; c < 3; c++) {
    cols[c] = ray_vec_new(RAY_I64, 0);
    if (cols[c] == NULL || RAY_IS_ERR(cols[c])) {
      for (int j = 0; j < c; j++)
        ray_release(cols[j]);
      return ray_error("oom", NULL);
    }
  }
  for (uint32_t i = 0; poll != NULL && i < poll->n_sels; i++) {
    const ray_selector_t *sel = poll->sels[i];
    if (sel == NULL || sel->close_fn != q_on_close || sel->data == NULL)
      continue;
    const q_conn_t *cd = (const q_conn_t *)sel->data;
    if (cd->magic != Q_CONN_MAGIC || cd->outbound || !cd->established ||
        cd->closing)
      continue;
    if (!q_col_push(&cols[0], sel->id) ||
        !q_col_push(&cols[1], q_tx_pending(sel)) ||
        !q_col_push(&cols[2], Q_MAX_BODY)) {
      for (int c = 0; c < 3; c++)
        if (cols[c] != NULL)
          ray_release(cols[c]);
      return ray_error("oom", NULL);
    }
  }
  ray_t *tbl = ray_table_new(3);
  if (tbl == NULL || RAY_IS_ERR(tbl)) {
    for (int c = 0; c < 3; c++)
      ray_release(cols[c]);
    return ray_error("oom", NULL);
  }
  for (int c = 0; c < 3; c++) {
    /* The table retains the column; add_col consumes `tbl` on every path. */
    ray_t *res = ray_table_add_col(
        tbl, ray_sym_intern(names[c], strlen(names[c])), cols[c]);
    ray_release(cols[c]);
    if (res == NULL || RAY_IS_ERR(res)) {
      for (int j = c + 1; j < 3; j++)
        ray_release(cols[j]);
      return res ? res : ray_error("oom", NULL);
    }
    tbl = res;
  }
  return tbl;
}

int q_conn_is_handle(ray_poll_t *poll, int64_t id) {
  if (poll == NULL)
    return 0;
  ray_selector_t *sel = ray_poll_get(poll, id);
  return sel != NULL && sel->close_fn == q_on_close && sel->data != NULL &&
         ((q_conn_t *)sel->data)->magic == Q_CONN_MAGIC &&
         !((q_conn_t *)sel->data)->closing;
}

uint64_t q_conn_gen(ray_poll_t *poll, int64_t id) {
  if (!q_conn_is_handle(poll, id))
    return 0;
  return ((const q_conn_t *)ray_poll_get(poll, id)->data)->gen;
}

void q_conn_close(ray_poll_t *poll, int64_t id) {
  if (!q_conn_is_handle(poll, id))
    return;
  ray_poll_deregister(poll, id); /* q_on_close frees the state and the fd */
}
