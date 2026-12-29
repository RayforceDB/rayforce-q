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

#ifndef RAYFORCE_Q_SERVER_H
#define RAYFORCE_Q_SERVER_H
/*
 * rayforce-q — Q IPC wire-format server for RayforceDB. The mirror of q.h.
 *
 * Where q.h lets you call a Q server, this lets you be one: a Q client or
 * rayforce-q's own q_connect sends a char-vector, the server evaluates it as a
 * *Rayfall* statement against the embedded runtime, and returns the result
 * Q-encoded. The Q runtime is only the transport.
 *
 * Like q.c, this is language-neutral C shared across bindings: a binding that
 * wants to host a Q server compiles q_server.c (alongside q.c, whose codec it
 * reuses) and calls q_serve() with the runtime's poll. The shipped rayforce
 * binary does exactly that behind `rayforce -q PORT`
 *
 * The listener is non-blocking and runs entirely on the rayforce poll you
 * hand it — the same event loop the REPL and native IPC use — so it never
 * spawns a thread. Every request is evaluated on the poll thread, serialized
 * with the rest of the runtime.
 */

#include <rayforce.h>

#include "core/poll.h" /* ray_poll_t */

#include <stdint.h>

/* Q_HAVE_RESTRICT_FRAMES: 1 when the core has ray_eval_restrict_enter (core
 * #1186, 578c0500, first released in v3.5.0). With it a restricted request may
 * bind only in frames it opens itself, not in one the embedder has open while
 * it runs the poll. The same guard covers ray_env_isolate_begin (core #1183,
 * 563a8260), which keeps a .q.on hook from seeing the request's frames. No
 * macro marks either API. RAY_POLL_AUTH_API (core #1215) landed after both,
 * so every core that defines RAY_POLL_AUTH_API has them, and it stands in. A
 * core without it gets 0, a dev core between #1183 and #1215 included. Define
 * it yourself before including q_server.h to override; 1 needs #1183. */
#ifndef Q_HAVE_RESTRICT_FRAMES
#ifdef RAY_POLL_AUTH_API
#define Q_HAVE_RESTRICT_FRAMES 1
#else
#define Q_HAVE_RESTRICT_FRAMES 0
#endif
#endif

/* Q_HAVE_LISTENER_PORT: 1 when the core's ray_sock_listen_at takes port 0
 * (core #2646, 58479957, first released in v3.6.0), so q_serve_at may ask the
 * kernel for a free port. No macro marks that change. RAY_POLL_LISTENER_AUTH_API
 * (core #2821) landed after it, so a core that defines it stands in; v3.6.0
 * itself and a dev core between #2646 and #2821 get 0 (port 0 refused, as
 * before) unless you define Q_HAVE_LISTENER_PORT 1 before including
 * q_server.h. Do not define it 1 for an older core: its listen does not
 * handle port 0 on every OS. */
#ifndef Q_HAVE_LISTENER_PORT
#ifdef RAY_POLL_LISTENER_AUTH_API
#define Q_HAVE_LISTENER_PORT 1
#else
#define Q_HAVE_LISTENER_PORT 0
#endif
#endif

/* Q_HAVE_LISTENER_AUTH: 1 when the core has per-listener passwords and roles
 * (RAY_POLL_LISTENER_AUTH_API, core #2821; on core dev, in no release up to
 * v3.6.0). q listeners then carry the core's listener mark, so
 * ray_poll_listener_auth_set, ray_poll_listener_port, ray_poll_listener_close
 * and .sys.listeners take a q listener's id as they take a native one's, and
 * a q login is checked against its listener's setting. 0 on older cores: every
 * q listener on a poll shares the poll's password and role. */
#ifndef Q_HAVE_LISTENER_AUTH
#ifdef RAY_POLL_LISTENER_AUTH_API
#define Q_HAVE_LISTENER_AUTH 1
#else
#define Q_HAVE_LISTENER_AUTH 0
#endif
#endif

/* Register a Q-protocol listener on `poll`, bound to TCP `port`. Returns the
 * poll selector id (>= 0) on success, or -1 on failure. If the poll was put in
 * restricted mode with ray_poll_set_restricted(), each accepted connection
 * rejects source-text requests and evaluates expression lists with the core's
 * restricted builtins disabled. With Q_HAVE_RESTRICT_FRAMES such a request
 * also binds only in frames it opens itself, and a .q.on hook it reaches does
 * not see them. */
int64_t q_serve(ray_poll_t *poll, int port);

/* Whether a serialized request of `size` bytes may be journaled: the core's
 * replay rejects a frame payload above 256 MiB, so the q listener refuses one
 * (a `limit` error) before it writes or evaluates it. Exposed for tests. */
int q_journal_size_ok(int64_t size);
/* As q_serve, but bound to one IPv4 address (e.g. "127.0.0.1"). A NULL or
 * empty host is q_serve's wildcard bind; a host that is not an IPv4 address
 * fails (-1) rather than widening to all interfaces. Callers exposed to
 * untrusted networks should pass an explicit address.
 *
 * Port: 1..65535, or 0 with Q_HAVE_LISTENER_PORT for a free port the kernel
 * picks (q_serve_port reads it back); 0 is refused (-1) on an older core.
 * Password and role: with Q_HAVE_LISTENER_AUTH, a listener given its own
 * setting with ray_poll_listener_auth_set(poll, id, password, restricted)
 * uses it, and one without uses the poll's (ray_poll_auth_set,
 * ray_poll_set_restricted). A connection takes its role when it is accepted
 * and keeps it; its login is checked against the listener's password while
 * the listener exists, and refused when the listener was closed meanwhile.
 * Without Q_HAVE_LISTENER_AUTH every listener on a poll shares the poll's
 * password and role, and the core refuses a per-listener setting for a q
 * listener's id. */
int64_t q_serve_at(ray_poll_t *poll, const char *host, int port);

/* The TCP port the q listener `id` (what q_serve or q_serve_at returned) is
 * bound to, or -1 when `id` is not a q listener of `poll` (never was, or was
 * closed). Works on every supported core, also for a fixed port. Stop a
 * listener with ray_poll_deregister(poll, id): its port is free again and the
 * connections it accepted stay open. Ids are reused: one kept past its
 * listener's close may name a later listener. Call from the poll's thread.
 * The core's ray_poll_listener_port answers -1 for a q listener: it is not
 * given the core's listener mark while it ignores per-listener auth. */
int q_serve_port(ray_poll_t *poll, int64_t id);

/* ===== Outbound connections =====
 *
 * q.c's client is blocking and poll-free by design (bindings without an event
 * loop need it that way), which makes it request/response only: a frame the
 * peer pushes unsolicited would be read as the answer to the next q_send.
 *
 * Attaching a connected fd to the poll removes that restriction. The event
 * loop owns the reads, so a q publisher can push into this process — the
 * shape every q subscription has: send `.net.sub` once, then receive.
 */

/* Put an already-connected, already-handshaken q_connect fd under `poll`'s
 * rx machine. Returns a poll selector id (>= 0) — the handle for the calls
 * below — or -1. The fd is owned by the poll from here on; do not q_close it.
 * The socket's recv timeout (what q_connect's timeout_ms set) is read here
 * and becomes q_conn_send's round-trip budget; none = wait indefinitely. A
 * poll put in restricted mode makes peer-pushed source text fail and applies
 * the core's restricted evaluator to pushed expression lists. A `.q.on` hook
 * is trusted embedder code and runs outside that evaluator, with the decoded
 * request passed as data. This is q_conn_attach_opts with no flags.
 */
int64_t q_conn_attach(ray_poll_t *poll, int fd);

/* Flags for q_conn_attach_opts.
 *
 *   Q_CONN_TRUSTED  evaluate what this peer pushes unrestricted, even on a
 *                   poll put in restricted mode: its source text and its
 *                   expression lists run as the embedder's own code would.
 *                   For a peer the embedder chose to dial, such as the
 *                   publisher a subscriber connects to. Restricted mode
 *                   guards against whoever connects to us, which this flag
 *                   does not change: the listener's connections and every
 *                   other attached connection keep the poll's setting. On an
 *                   unrestricted poll the flag changes nothing. */
#define Q_CONN_TRUSTED 1u

/* As q_conn_attach, with `flags` (0 or Q_CONN_TRUSTED). Unknown flag bits
 * return -1 before the fd is touched, so the caller still owns it. */
int64_t q_conn_attach_opts(ray_poll_t *poll, int fd, unsigned flags);

/* Sync round-trip on an attached connection: write a SYNC frame, then pump
 * this connection until its RESPONSE arrives — dispatching, not swallowing,
 * any frame that arrives in between (a pushed async runs its handler, an
 * inbound sync request is answered). Returns a freshly-owned object, which
 * may be a RAY_ERROR from the peer or a local io/handle error. When the
 * budget inherited at attach time runs out first, the connection is closed
 * (a late RESPONSE must not be taken for the next request's reply) and a
 * `timeout` error is returned; the handle is then no longer open. The code
 * alone does not say whether an error is the peer's or local: use
 * q_conn_send_ex for that. */
ray_t *q_conn_send(ray_poll_t *poll, int64_t id, ray_t *msg);

/* As q_conn_send, and says where an error came from, which the error's code
 * cannot: a q peer can signal any text, `'io`, `'timeout` and `'handle`
 * included, and its error arrives as a RAY_ERROR with that text as code and
 * message. The result, codes, messages and ownership are exactly
 * q_conn_send's; `local` may be NULL, which makes this q_conn_send.
 *
 * When `local` is not NULL, *local is always written:
 *   0  the result is what the peer answered: a value, or the error the peer
 *      signalled. The exchange completed and the connection stays open.
 *   1  the result is an error of this module's own: the exchange was refused
 *      or failed. That covers `handle` (not an open connection), `io` for a
 *      nested sync send on a busy handle, an encode failure, a failed or
 *      timed-out write or wait, a connection closed before its RESPONSE
 *      (including one closed by a frame dispatched while waiting), a failed
 *      recv, and a RESPONSE that was empty or did not decode. After the
 *      write has failed, a timeout, or a close, the handle is no longer
 *      open; check q_conn_is_handle rather than infer it from the code.
 * A local error never comes from the peer's text, so a binding can map
 * local errors to its own I/O kind and pass peer errors through as the
 * peer's, whatever their code. The local codes are unchanged (`handle`,
 * `io`, `send`, `timeout`, `empty`, `q client: malformed response`); rely
 * on *local, not on the code or on the message text.
 *
 * Limit: for a compressed RESPONSE, the classification ignores the error text
 * and looks only at the error type byte, which is the first decoded byte.
 * The decoder does not ignore it: it still checks the text. So a compressed
 * body that is only the error type byte decodes to the decoder's "malformed
 * error frame" error and is reported with *local 0, as the peer's answer,
 * where the same body uncompressed is reported with *local 1. A compressed
 * error whose text does not decode (for example, one with no terminating NUL)
 * is refused by the decoder and is reported with *local 1. */
ray_t *q_conn_send_ex(ray_poll_t *poll, int64_t id, ray_t *msg, int *local);

/* Send `msg` as a q ASYNC frame on an open connection, inbound or outbound,
 * and return at once: the frame is written straight away when the socket takes
 * it, else its unsent rest is queued on the poll and flushed when the socket
 * is writable. Returns NULL on success or an owned error: `handle` if `id` is
 * not an open, established q connection, `io` if the message cannot be encoded
 * or the connection's queue is full (nothing was written, the connection is
 * unchanged). If the frame was already partly written when the rest could not
 * be kept, the stream cannot be completed: the connection is closed and the
 * `io` error says so (the handle is then no longer open). A later q_conn_send on the same
 * handle writes any still-queued frames first, so order is kept. */
ray_t *q_conn_post(ray_poll_t *poll, int64_t id, ray_t *msg);

/* Check whether `id` identifies an open Q connection owned by this module. */
int q_conn_is_handle(ray_poll_t *poll, int64_t id);

/* The generation of the open q connection in slot `id`, inbound or attached,
 * or 0 when q_conn_is_handle(poll, id) is false: a NULL poll, a free slot,
 * the listener's id, another module's selector, a connection being torn down.
 *
 * A selector id is a slot the poll gives to the next connection once this one
 * closes, and that connection may get the old one's address from malloc too.
 * The process-wide counter starts at 1. Until the 64-bit counter wraps,
 * generations are nonzero and distinct. Reject zero and do not rely on
 * uniqueness across wrap. A binding
 * that keeps a handle reads its generation once, right after q_conn_attach
 * (for an inbound one, in the OPEN hook, with q_conn_current), and before each
 * q_conn_send, q_conn_post or q_conn_close checks that q_conn_gen still
 * returns it. Any other value means its connection is gone and `id` is free
 * or names an unrelated one. An inbound connection takes its generation when
 * it is accepted, so one whose handshake is still pending has a nonzero one
 * already; q_conn_post refuses it until the handshake finishes, and the OPEN
 * hook is the first place a binding sees its id. Call it on the poll's
 * thread, as the calls it guards; a cheap lookup, no allocation, no error
 * object. */
uint64_t q_conn_gen(ray_poll_t *poll, int64_t id);

/* A table, one row per open established inbound connection (a connection
 * whose handshake has not finished, an attached outbound one and one being
 * torn down are not listed): `handle` (the id q_conn_current gives for it),
 * `queued_bytes` (bytes still waiting in its outbound queue) and
 * `limit_bytes` (the most the queue may hold), all I64. Empty, with the same
 * columns, when there are none. Returns an owned table or error. */
ray_t *q_conn_table(ray_poll_t *poll);

/* The connection (inbound or attached) whose frame, or close, is being
 * handled right now: valid inside a handler such a frame called and inside
 * the hooks below, -1 everywhere else. */
int64_t q_conn_current(void);

/* ===== Hooks =====
 *
 * What the core's `.ipc.on.*` are for native IPC, for q frames; `.q.on.*` is a
 * reserved name Rayfall cannot `set`, hence a setter. Each hook is a lambda
 * (anything else clears it):
 *   SYNC   called with the decoded request INSTEAD of the default eval; its
 *          value (or error) is the reply. A char vector arrives unparsed.
 *   ASYNC  called with the decoded request; there is no reply, an error is
 *          logged.
 *   CLOSE  called with the handle once per established inbound connection,
 *          just before teardown; errors are logged and swallowed.
 *   OPEN   called with the handle once per inbound connection, when its
 *          handshake completes and before any frame is read; errors are
 *          logged and swallowed, the connection stays open.
 * q_conn_current() is the connection inside all four. Returns 0, or -1 for
 * an unknown hook. The lambda is retained; a hook outlives neither its
 * runtime nor a q_hook_set that replaces it.
 *
 * Teardown: ray_poll_destroy releases the hooks, after the close hooks of the
 * connections still open have run, once a hook, a listener or an attached
 * connection has put the server's anchor on that poll (the poll the runtime
 * holds, ray_runtime_set_poll). A runtime destroyed without a poll needs
 * q_hooks_release() before ray_runtime_destroy(). q_env_register() (call it
 * for every new runtime) drops, without releasing, what an earlier runtime
 * left in the slots. */
enum {
  Q_HOOK_SYNC = 0,
  Q_HOOK_ASYNC = 1,
  Q_HOOK_CLOSE = 2,
  Q_HOOK_OPEN = 3,
  Q_HOOK_COUNT = 4
};
int q_hook_set(int which, ray_t *fn);
int q_hook_installed(int which); /* 1 when the hook is set */
void q_hooks_release(void);      /* release every hook, heap still alive */
void q_hooks_forget(void);       /* drop the slots, their heap is gone */

/* ===== Read-only allow-list =====
 *
 * With a WAL open, every sync q request is journaled before it is evaluated.
 * A request that only reads (`get_seq`, a status call, a health probe) then
 * grows the log on every poll and is re-run on replay. The write precedes the
 * evaluation, so it cannot be dropped afterwards; the embedder declares the
 * pure reads up front instead.
 *
 * q_readonly_set takes a RAY_SYM vector of head symbols (any empty vector or
 * list, or NULL, clears) and replaces the process-wide list; -1 (nothing
 * changed) for any other type. A sync request is not journaled when it is a
 * call list or an all-symbol call vector whose head is in the list, or a
 * string that is ONE form headed by a listed name; it is dispatched exactly as
 * before (hooks included). Calls nested inside it are not examined.
 *
 * The embedder promises these heads are pure reads: a mutation under a listed
 * head is not journaled and is lost on replay, by design. The list is empty by
 * default (today's behaviour), not persisted, and process-wide: set it at load
 * time, before the listener opens, like the hooks. q_readonly_get returns it
 * as an owned symbol vector. q_readonly_forget drops it (q_env_register does
 * this for a new runtime). */
int q_readonly_set(ray_t *syms);
ray_t *q_readonly_get(void);
void q_readonly_forget(void);

/* ===== Query log (opt-in) =====
 *
 * The core records every request its native IPC server evaluates in a ring,
 * `(.sys.querylog)`, while the log is on (`.sys.querylog.enable`, `-Q 1`).
 * The q listener does not feed that ring unless asked: q_querylog_set(1)
 * makes each request this server evaluates one row, decode included, with its
 * finish time, duration and status (the error's code when it fails, `access`
 * for a string refused on a restricted connection). A string request is
 * logged verbatim; a list request, the shape a q publisher pushes, as its head
 * and the frame's size (`(upd ...) 132 B`), because formatting a pushed table
 * back to source would cost more than the push. A frame that does not decode
 * is a row too. A RESPONSE frame is data for a parked q_conn_send and is
 * never logged. Async frames are logged like sync ones (their status is what
 * a `.q.on 'async` hook raised, if it did).
 *
 * The default is 0: nothing is written, as before. Rows still need the core's
 * own log on. The switch is process-wide and not persisted. q_querylog_set
 * returns the new value, q_querylog_get the current one, q_querylog_forget
 * clears it (q_env_register does this for a new runtime). */
int q_querylog_set(int on);
int q_querylog_get(void);
void q_querylog_forget(void);

/* `.q.dispatch_sync`: the sync request `req` (borrowed) answered by the
 * installed sync hook, or by the default evaluation when there is none. A sync
 * request received while a WAL is open and a sync hook is installed is
 * journaled as (.q.dispatch_sync (quote <request>)), so `.log.replay` runs the
 * request through whichever hook is installed then: install the hooks before
 * replaying (the application loads its code, `.q.on` included, first), or the
 * replay evaluates the requests by default. A string from a restricted caller
 * is refused with `access`, as a string request on a restricted connection
 * is: the hook runs trusted and must not receive source text. */
ray_t *q_dispatch_sync(ray_t *req);

/* Tests only: make the next allocation of an unsent reply/post tail fail. */
void q_test_fail_next_tail_alloc(void);

/* Close an attached connection and release its state. */
void q_conn_close(ray_poll_t *poll, int64_t id);

/* q_decode with the decompressed body bounded by `max_body`. q_decode bounds
 * it at the client's 2 GiB; the rx machine passes each connection's own
 * limit, so a connection the listener accepted stays at 256 MiB. Internal to
 * rayforce-q: defined in q.c, called from q_server.c. */
ray_t *q_decode_bounded(uint8_t *body, int64_t body_len, int compressed,
                        int64_t max_body, char *err, size_t errlen);

#endif /* RAYFORCE_Q_SERVER_H */
