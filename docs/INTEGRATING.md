# Baking rayforce-q into a binding

`rayforce-q` is the shared Q wire-format core for RayforceDB. It is **not a
standalone library** — it is C source you compile *into* a binding's native
extension, next to the rayforce core. This guide shows how a binding 
consumes it so every binding ships the identical wire implementation.

---

## 1. Pin a version

All bindings must build the *same* `q.c`, so pin a tag or commit — never track
a moving branch. The current version is in [`VERSION`](./VERSION); releases are
git tags (e.g. `1.0.0`).

---

## 2. Compile `q.c` into your native build

`q.c` depends only on the **rayforce core**, which your binding already builds
against. Its requirements:

- Include paths: the core's public `include/` (for `<rayforce.h>`) **and** its
  `src/` (for the internal `table/sym.h`, used by `RAY_SYM_W64`, and
  `core/ipc.h` and `core/sock.h`, for keepalive).
- A core with `ray_sock_set_keepalive`: v2.11.0 or later (core #589).
  `q.c` uses it and its constants, so an older core fails to compile.
- `q_server.c` also calls `ray_raise_clear` / `ray_raise_render` (present in core v3.0.1,
  absent in v2.11.x) to put the text of an uncaught `(raise x)` on the wire. They are
  declared weak, so v2.11.x still builds and links; there an uncaught `raise`
  reaches the q client as its bare category (`'domain`), every other error
  still carries its message. `q.c` and `q_server.c` need `core/runtime.h` on
  the include path (`ray_error_msg`).
- Keeping a restricted request's `let` out of the frames the embedder has open
  needs `ray_eval_restrict_enter` (core #1186, v3.5.0), and hiding those
  frames from a `.q.on` hook needs `ray_env_isolate_begin` (core #1183). No
  macro marks either, so `q_server.h` sets `Q_HAVE_RESTRICT_FRAMES` from
  `RAY_POLL_AUTH_API` (core #1215), which came after both. A dev core between
  #1183 (563a8260) and #1215 has both APIs and still gets 0: define
  `Q_HAVE_RESTRICT_FRAMES=1` yourself there. Forcing 1 needs #1183, which
  landed after #1186: a core with #1186 alone fails to compile. `make test`
  fails its restricted-frame selftests when the core's `lang/env.h` declares
  `ray_env_isolate_begin` and the guard is 0.
  With 0, `q_server.c` sets the restricted flag alone, as before. A restricted
  request evaluated while the embedder is inside a frame can then bind into
  it, and one that reaches a hook through `.q.dispatch_sync` can shadow a
  function the hook calls, which then runs unrestricted.
- `q_serve_at(poll, host, 0)` (a port the kernel picks) needs a core whose
  listen takes port 0: core #2646 (58479957, first in v3.6.0). No macro marks
  it, so `q_server.h` sets `Q_HAVE_LISTENER_PORT` from
  `RAY_POLL_LISTENER_AUTH_API` (core #2821), which came after it. v3.6.0 and a
  dev core between #2646 and #2821 get 0: define `Q_HAVE_LISTENER_PORT=1`
  yourself there. With 0, port 0 is refused (-1) as before. `q_serve_port`
  reads a q listener's bound port on every core. Stop one with
  `ray_poll_deregister`, or with `ray_poll_listener_close` under
  `Q_HAVE_LISTENER_AUTH` (below).
- Per-listener password and role on q listeners (#80) need a core that defines
  `RAY_POLL_LISTENER_AUTH_API` (core #2821; core `dev`, no release up to
  v3.6.0); `q_server.h` sets `Q_HAVE_LISTENER_AUTH` from it. With 1, a q
  listener carries the core's listener mark, so `ray_poll_listener_auth_set`,
  `ray_poll_listener_port`, `ray_poll_listener_close` and `.sys.listeners`
  take its id as they take a native listener's. A connection takes its
  listener's role (its own, else the poll's) when it is accepted, and its login
  is checked against the listener's password while that listener exists: a
  login still pending when its listener is closed is refused (native IPC lets
  it finish with the setting it was accepted under). With 0, every q listener
  uses the poll's password and role, and the core refuses a per-listener
  setting for a q listener's id rather than accept and ignore it.
- q timespan support needs a core whose `rayforce.h` declares `RAY_TIMESPAN`
  (v3.0.1 is the first release; v2.11.x lacks it). `q.h` detects it with
  `#ifdef RAY_TIMESPAN` and sets `Q_HAVE_TIMESPAN` to 1 or 0 (define it yourself
  before including `q.h` to override). With 0, `q.c` compiles without any
  `RAY_TIMESPAN` reference, so v2.11.0 still builds, and a q timespan atom or
  vector is refused with `q: unsupported wire type`, as before. The numeric
  tag is never invented on a core that does not implement the type.
- No other dependencies. `q.c` defines its own `RAY_ATTR_DICT` and
  `ray_scalar_elem_size` fallbacks, so it needs nothing from your binding.
- Standard POSIX sockets (`<sys/socket.h>`, `<netdb.h>`).

Drop `q.c`/`q.h` next to your extension sources and compile with the same
flags as the rest of your native code, e.g.:

```sh
cc -c q.c -I<core>/include -I<core>/src -o q.o
```

Then link `q.o` into your extension/binary. Your glue includes `"q.h"` to call into it.

---

## 3. Write a thin glue layer

`q.h` exposes these entry points over rayforce core `ray_t`. The connection
handle is the raw socket fd (>= 0), so there is no shared connection table —
the client is thread-safe and unbounded.

```c
int    q_connect(const char *host, int port, const char *user,
                  const char *password, int timeout_ms);   /* -> fd >= 0, or Q_ERR_* */
int    q_connect_opts(const char *host, int port, const char *user,
                      const char *password, int timeout_ms,
                      int keepalive_ms);                   /* q_connect, keepalive chosen */
int    q_connect_gai_error(void);                           /* EAI_* of a host that did not resolve */
int    q_close(int fd);
ray_t *q_send(int fd, ray_t *msg, char *err, size_t n);   /* convenience: encode+exchange+decode */
```

If you also compiled `q_server.c`, `q_server.h` adds the one server entry point.
Call it with the runtime's poll to start a listener on that event loop.

```c
int64_t q_serve(ray_poll_t *poll, int port);              /* be a Q server */
```

It also lets the peer of a `q_connect` fd push to you: `q_conn_attach(poll,
fd)` puts the fd on the poll, which then reads and dispatches its frames. A
connection takes the poll's restricted setting (`ray_poll_set_restricted`,
what `-U` sets), as an inbound one does. That setting protects you from
whoever connects to you, but the peer you dial is your choice. For a
publisher you trust, attach with `Q_CONN_TRUSTED`. Its frames are then
evaluated unrestricted on a restricted poll, and every other connection keeps
the poll's setting:

```c
int64_t id = q_conn_attach_opts(poll, fd, Q_CONN_TRUSTED);  /* -1: fd still yours */
```

`q_conn_attach(poll, fd)` is `q_conn_attach_opts(poll, fd, 0)`. Unknown flag
bits return -1 before the fd is touched. In Rayfall this is `.q.connect`'s
trailing `'trusted`; see the README, "Restricted connections".

The id names a poll slot, not a connection. Once a connection closes (your
`q_conn_close`, the peer hanging up, a `q_conn_send` timeout, a handler's
`.q.close`), the poll gives the slot to the next connection, and its state can
even sit at the old address. A binding that keeps an id, to send, post or
close later, keeps its generation with it:

```c
uint64_t q_conn_gen(ray_poll_t *poll, int64_t id);  /* 0: no usable generation */

int64_t id = q_conn_attach(poll, fd);
if (id < 0) return;  /* attachment failed */
uint64_t gen = q_conn_gen(poll, id);  /* read once, store with id */
if (gen == 0) { q_conn_close(poll, id); return; }  /* do not save this handle */
/* ... later, on the poll's thread ... */
if (q_conn_gen(poll, id) != gen)
  /* yours is gone: report "closed", do not touch id */;
else
  r = q_conn_post(poll, id, msg);
```

Every q connection, inbound or attached, takes a fresh generation when it is
created. The process counter starts at 1. This assumes the 64-bit counter
does not wrap: on wrap it reaches zero and can then repeat earlier values.
Treat zero as unusable. Before wrap, zero means
"not an open q connection" (also a NULL poll, the listener's id, a free slot
or one being torn down). For an inbound connection, read it in the OPEN hook
from `q_conn_current()`; it is taken when the connection is accepted, but
`q_conn_post` refuses the connection until the handshake finishes, so the
OPEN hook is the first place a binding sees its id. Nothing runs on the poll
between your check and the call that follows it, and `q_conn_send` checks the
generation itself across the handlers it dispatches while it waits, so the
getter is all a binding needs. The existing calls are unchanged: without the
check they act on whatever connection is in the slot.

Your glue does two jobs:

1. **Convert** your binding's native values to/from `ray_t` (host/port/creds in;
   decoded `ray_t` out). `user`/`password` may be `NULL`/`""`; `timeout_ms <= 0`
   blocks.
2. **Map results onto your error model:**
   - `q_connect` < 0: branch on `Q_ERR_SOCKET` / `Q_ERR_HANDSHAKE` / `Q_ERR_TIMEOUT`.
     errno gives the cause of `Q_ERR_SOCKET` (`EINVAL` for a bad host or port,
     the socket or connect error such as `ECONNREFUSED`, with or without a
     timeout) and is `ETIMEDOUT` with `Q_ERR_TIMEOUT`. A host that does not
     resolve leaves errno 0 (the cause, with `EAI_SYSTEM`) and its `EAI_*`
     code in `q_connect_gai_error()`, for `gai_strerror`; it is 0 after any
     other outcome, and per thread.
   - `q_send` returns `NULL` → transport/serialization failure; the reason is in your `err` buffer.
   - `q_send` returns a `ray_t` that is itself a `RAY_ERROR`: a Q server-side error (the q error text is in both the error code and message). Surface it as a normal error, not a value.

### Keepalive

Every `q_connect` connection has kernel TCP keepalive, so a peer that vanishes
without closing (a suspended host, a NAT or VPN that drops the flow) is
noticed instead of a read waiting forever. `q_connect_opts` takes the same
`keepalive_ms` as the core's `ray_ipc_connect_opts`:

| `keepalive_ms`         | Armed                                                                  |
|------------------------|------------------------------------------------------------------------|
| `Q_KEEPALIVE_AUTO` (0) | keepalive at the core's 60 s default; no bound on unacknowledged data |
| `Q_KEEPALIVE_OFF` (-1) | nothing                                                                |
| `n > 0`                | keepalive at budget `n` ms, plus `TCP_USER_TIMEOUT` of `n` ms          |

A budget maps onto the socket as the core's `ray_sock_set_keepalive` does: the
first probe after `n/2` of idle, then a probe every `n/6`, each in whole
seconds of at least 1. On Linux, with a budget, `TCP_USER_TIMEOUT` decides:
the peer is dead at the first probe tick (`idle + k·interval`) at or after
`n`, up to one interval late (25 s → 28 s). Otherwise (`Q_KEEPALIVE_AUTO`, or
a budget on another platform) it is dead after three unanswered probes, at
`idle + 3·interval` in whole seconds, which can come up to a third early
(10 s → 8 s); `Q_KEEPALIVE_AUTO` is 60 s. Probes only go out while nothing is
in flight, so a live peer that is slow to answer is never affected.
`TCP_USER_TIMEOUT` also fails a send that stays unacknowledged for `n` ms
(`TCP_RXT_CONNDROPTIME` on macOS), which includes a live peer that stops
reading, so it comes only with an explicit budget.

Keepalive is armed after the handshake, on the blocking socket, and survives
`q_conn_attach`. Arming is best-effort, as in the core: if `SO_KEEPALIVE`
itself fails, the connection is returned without keepalive; a tuning option
the platform lacks or rejects keeps its system default.

### Releasing a runtime lock around the network wait

`q_send` runs everything under the caller's current lock. If your runtime has a
global lock that should be released during the blocking server round-trip (the
CPython GIL is the canonical case), call the three-step form instead — encode
and decode touch the rayforce symbol table (hold the lock); `q_exchange` is
pure socket I/O (release the lock):

Python example:
```c
uint8_t *req; int64_t req_len;
if (q_encode(msg, &req, &req_len, err, sizeof err) < 0) { /* error */ }

uint8_t *resp; int64_t resp_len; int compressed; int rc;
Py_BEGIN_ALLOW_THREADS;                       /* release the GIL */
rc = q_exchange(fd, req, req_len, &resp, &resp_len, &compressed, err, sizeof err);
Py_END_ALLOW_THREADS;
free(req);
if (rc < 0) { /* error */ }

ray_t *result = q_decode(resp, resp_len, compressed, err, sizeof err);
free(resp);
```

### Reply-local q temporal kinds

The engine deliberately merges q datetime/month/minute/second into
TIMESTAMP/DATE/TIME. `q_encode` therefore uses `p`/`d`/`t` by default. A caller
that must preserve a q-facing schema can wrap one reply explicitly:

```c
ray_t *wrapped = q_wrap_as_kind(kind_sym, timestamp);
/* or: */
ray_t *wrapped_table = q_wrap_with_kinds(schema_dict, table);
```

`kind_sym` is `datetime`, `month`, `minute`, or `second`. `schema_dict` maps
column symbols to those kind symbols. Both functions return an owning
`ray_t`; release it normally after `q_encode`. The wrapper retains its inputs,
can be nested inside a larger message, and is identified by adapter-private
metadata rather than by its LIST shape, so an ordinary application value is
never treated as an encoding directive. It is still a normal owning two-item
LIST and may be inspected or stored as one; `q_encode` borrows it and never
consumes or releases it.

Representability is strict: datetime accepts only millisecond-aligned
TIMESTAMP values that survive the actual q datetime encode/decode conversion;
month accepts first-of-month DATE values; minute and second accept only
in-range TIME values aligned to their unit. Typed nulls are emitted as
`0Nz`/`0Nm`/`0Nu`/`0Nv`. A mismatch makes `q_encode` fail with the column and
row in `err`. Calling `q_encode` without a wrapper remains byte-for-byte
unchanged.

When the wrapped value contains heterogeneous tables, a schema applies only
to matching columns in each table. Every schema key must match at least one
column somewhere in the wrapped collection; an unknown or misspelled name is
an encode error rather than a silent fallback to the default kind.

If the reply is a wide table and you keep only some of its columns, decode
with `q_decode_cols` instead. It takes the same arguments plus the column
names, and returns a table of only those columns, in the order given. The
others are skipped without being built, so you don't pay for one string per
cell or one symbol intern per cell in columns you would drop anyway:

```c
const char *keep[] = {"date", "sym", "px"};
ray_t *result = q_decode_cols(resp, resp_len, compressed, keep, 3, err, sizeof err);
```

### Temporal types

This table describes default, unwrapped mappings. Explicit reply-local overrides
can select the legacy wire kinds when their values are exactly representable.

| q                        | wire type | Rayforce                                      |
|--------------------------|-----------|-----------------------------------------------|
| date                     | `14`      | `DATE`                                        |
| time                     | `19`      | `TIME`                                        |
| timestamp                | `12`      | `TIMESTAMP`                                   |
| timespan                 | `16`      | `TIMESPAN` (i64 nanoseconds; `0Nn` is null); needs a core with `TIMESPAN` (v3.0.1+), else rejected |
| minute, second           | `17`, `18`| `TIME`, scaled to milliseconds (decode only)  |
| month                    | `13`      | `DATE` of the first day (decode only)         |
| datetime                 | `15`      | `TIMESTAMP` (decode only)                     |

Timespan (on a core with `TIMESPAN`; `Q_HAVE_TIMESPAN` is 1), timestamp, date
and time are copied as they are, so they encode and decode in both directions.
On an older core a timespan is rejected as an unsupported wire type. Minute, second, month and datetime are converted on
decode. Unwrapped values encode using their canonical TIMESTAMP/DATE/TIME wire
kinds; `.q.as_kind` and `.q.with_kinds` can explicitly request datetime, month,
minute or second, subject to their representability checks.

### How large a frame can be

A connection your process opened takes frames up to 2 GiB less the 8-byte
header, the most the classic q header can declare. That covers `q_connect`'s
responses, read through `q_send` or `q_exchange` with `q_decode` or
`q_decode_cols`, and a connection `q_conn_attach` put under a poll. A
connection a `q_serve` listener accepted is held to 256 MiB per frame body,
on the wire and decompressed. Messages over 2 GiB need a
later capability in the handshake, which rayforce-q does not offer.

The same 256 MiB bounds what the server sends: a reply (or a `.q.post` frame),
header included, is never compressed, and one over 256 MiB is refused before
any byte is written. The request it answers gets a `limit` error and the
connection stays open; `.q.post` returns the `limit` error to the script.
Replies the peer is slow to read are queued up to the same 256 MiB.

A frame whose header declares more than its limit fails the read, and the
connection is closed. A compressed frame can declare a small size on the wire
and an uncompressed size over the limit. Decompression refuses that one, and
it fails like any frame that does not decode, by the rules below. `q_send`
shuts the connection down. A caller of `q_exchange` and `q_decode` gets the
error, and the connection stays open.

A frame on an attached connection that does not decode closes the connection
and logs the reason with the frame's size. That holds for a sync request from
the peer too, which gets no reply. A frame fails to decode when it is cut
short, when it holds a q type rayforce-q does not decode, such as a lambda (or a timespan, on a core without `TIMESPAN`), or when memory runs out while decoding it. Your subscription sees
the connection closed and can reconnect, rather than carry on with a hole
where that frame was. The failure is permanent for that frame. A subscriber
that replays from the start meets it again on every reconnect, so back off
between attempts. An async frame that decodes and whose handler raises an
error is only logged, and the connection stays; a sync one gets the error as
its response, as before. A connection the listener accepted
answers a bad sync request with an error and drops a bad async one, as before.

The memory is yours to budget. While a frame decodes, the body as received,
its decompressed copy and the decoded `ray_t`s are all alive. The decoded
objects alone can take several times the input, depending on the data's
shape. Measured on real frames, decoding added about 4.4 times the
uncompressed size: a frame of 661 MiB uncompressed, 116 MiB on the wire,
peaked at about 3 GB.

### Reference: CPython binding

The Python binding (`rayforce-py`) is the canonical example. A thin glue layer
wraps the three calls as the binding's connect / close / send extension methods,
and its build pulls a pinned `rayforce-q` and copies `q.*` into the
extension's source dir before compiling:

- glue: the binding's C glue file under `rayforce/capi/`
- build wiring: `Makefile` (`RAYFORCE_Q_GITHUB` / `RAYFORCE_Q_REF` /
  `RAYFORCE_Q_LOCAL_PATH`, copy into `pyext/`) and
  `scripts/prepare_build.sh`.

The build pattern, distilled:

```make
RAYFORCE_Q_GITHUB     ?= https://github.com/RayforceDB/rayforce-q.git
RAYFORCE_Q_REF        ?= 0.2.0           # pin
RAYFORCE_Q_LOCAL_PATH ?=                 # local-checkout override

pull_q:
	@if [ -n "$(RAYFORCE_Q_LOCAL_PATH)" ]; then \
		rsync -a --exclude='.git' "$(RAYFORCE_Q_LOCAL_PATH)/" tmp/rayforce-q/; \
	else \
		git clone --depth 1 --branch $(RAYFORCE_Q_REF) $(RAYFORCE_Q_GITHUB) tmp/rayforce-q; \
	fi
	cp tmp/rayforce-q/q.* <your-native-src-dir>/   # picked up by your build
```

## 4. Serving: inbound requests and the WAL

With a journal open (`.log.open`, `-l`/`-L`), every inbound **sync** q request is written to the WAL before it is evaluated (async frames are not), so a crash mid-handler still leaves the request on disk and `.log.replay` rebuilds the state. A request that only reads pays for that too: a health probe or a `get_seq` poll adds its bytes to the log on every call and is re-evaluated on every replay (measured: 200 polls of a 1-argument read added 12 800 bytes).

### Read-only requests: `.q.readonly`

The write has to precede the evaluation to be crash-safe, so "do not journal this one" cannot be decided afterwards, from the handler or from the result. It has to be known from the request alone. The embedder therefore declares the heads of its pure reads up front:

```
(.q.readonly ['get_seq 'app.status])   ;; set the process-wide allow-list, returns it
(.q.readonly)                          ;; the current list (a symbol vector)
(.q.readonly [])                       ;; clear: back to journaling everything
```

In C: `q_readonly_set(syms)`, `q_readonly_get()`, `q_readonly_forget()` (see `q_server.h`).

A sync request is **not journaled** when it is

- a call list `` (`get_seq;args...) `` or an all-symbol call vector `` `get_seq`a `` whose head symbol is in the list, or
- a string that is exactly one form headed by a listed name: `"(get_seq 1)"`, `"get_seq"`, with only blanks and `;` comments around it. A string holding a second form (`"(get_seq 1) (set x 1)"`), an unbalanced form, or a char literal the scanner cannot read past is journaled as before, since a string may carry any number of forms and all of them run.

Such a request is dispatched exactly as today, `.q.on 'sync` hook included; only the journal write is skipped. Every other request, and every async frame, is unchanged.

The contract:

- The embedder promises the listed heads are **pure reads**. A mutation under a listed head is not journaled and is **lost on replay, by design**; nothing checks the promise.
- Only the **head** is examined. A request with a listed head and nested calls, for example `"(get_seq (bump 0))"`, is not journaled and the nested `bump` still runs, unrecorded. List only heads whose arguments are data.
- Nothing is persisted. The list is process-wide and lives as long as the runtime (`q_env_register()` drops what an earlier runtime left). Set it at load time, before the listener opens, like the hooks; it takes effect for the requests that arrive after the call. `.q.readonly` is a restricted builtin, so a restricted (remote) evaluation cannot change it.
- The default is the empty list: every sync request is journaled, as before.
- Replay is unaffected: unlisted requests, hooked ones included, are recorded and replayed as they were; the unrecorded reads have nothing to replay. `.q.dispatch_sync` is not involved.
- A string request holding a NUL byte is refused with a `parse` error before a hook or the journal sees it, listed head or not, so it is never recorded and a replay cannot run a prefix of it.

### Query log: `.q.querylog`

The core records each request its native IPC server evaluates as a row of `(.sys.querylog)` while the log is on (`-Q 1`, `.sys.querylog.enable`). The q listener does not write there unless asked:

```
(.q.querylog true)    ;; each request the q listener evaluates becomes a row
(.q.querylog)         ;; the switch (a bool)
(.q.querylog false)   ;; back to the default
```

In C: `q_querylog_set(on)`, `q_querylog_get()`, `q_querylog_forget()` (see `q_server.h`).

- A row carries the finish time, the duration (decode included) and the status: `ok`, the error's code when the request fails, `access` for source text refused on a restricted connection. A string request is logged verbatim; a list request, the shape a q publisher pushes, as its head and the frame's size on the wire (`(upd ...) 132 B`). A frame that does not decode is a row, and so is an async frame (its status is what the `.q.on 'async` hook raised, if it raised). A RESPONSE frame answers a parked `.q.send` and is not a request.
- Two switches, both needed: this one says whether the q wire feeds the ring, the core's says whether the ring is on. With the core's log off nothing is written, as before.
- The default is off and then behaviour is unchanged. The switch is process-wide, not persisted, and cleared by `q_env_register()`. A request that turns it on is not itself a row (the log was off when it began); one that turns it off is.
- `.q.querylog` is a restricted builtin, so a restricted (remote) evaluation cannot change it.
- The core's `ray_qlog_end` has a fifth parameter on dev (`const char *dropped`) that the releases up to v3.6.0 lack. `q_server.c` picks the matching call from the declared type, so it builds against both.
