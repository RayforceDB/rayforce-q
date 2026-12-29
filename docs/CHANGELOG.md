# Changelog

All notable changes to `rayforce-q` are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/), and the project adheres to [Semantic Versioning](https://semver.org/). Bindings pin a tag, so each release is a stable point they can build against.

## [Unreleased]

### Added

- **`q_conn_gen(poll, id)` tells a handle's connection from the next one in
  its slot.** When a q connection closes, the poll gives its selector id to
  the next connection, so a binding that kept the id could send, post or close
  an unrelated one. `q_conn_gen` returns the generation every q connection
  (inbound or attached) already takes when it is created, or 0 for a closed
  or invalid handle. Generations are unique and nonzero until the 64-bit
  counter wraps. A binding rejects zero and saves the generation
  after `q_conn_attach` and compares it before each `q_conn_send`,
  `q_conn_post` or `q_conn_close`; see docs/INTEGRATING.md. Additive: no
  existing signature, error or behaviour changes.

- **`q_conn_send_ex` says whether an error is the peer's or local.**
  `q_conn_send` returns a RAY_ERROR both when the peer answered with one and
  when the exchange failed, and a q peer can signal any text as its code
  (`'io`, `'timeout`, `'handle`), so a binding could not tell them apart.
  `q_conn_send_ex(poll, id, msg, &local)` returns exactly what `q_conn_send`
  does and sets `local` to 1 for this module's own error (a refused send, a
  failed write or wait, a timeout, a connection closed before its RESPONSE, a
  RESPONSE that was empty or did not decode) and to 0 for what the peer
  answered, an error included. `local` may be NULL. `q_conn_send` is
  unchanged in signature, codes and behaviour; a timed-out send still answers
  `timeout`. One limit: for a compressed peer frame, the classification
  ignores the error text and looks only at the error type byte (the decoder
  still checks the text), so a compressed RESPONSE that is only that type
  byte reads as the peer's answer (`local` 0), where the uncompressed form
  reads as local (1). See `q_server.h`.

- **`.q.connect ... 'trusted` opens a trusted outbound connection.** Under
  `-U` (a poll set with `ray_poll_set_restricted`), a connection the script
  opens with `.q.connect` is restricted like an inbound one, so a subscriber
  could not take its publisher's pushes: `upd` ran restricted, its `set`
  failed with `access`, and the journal showed only `q: async message raised
  an error`. A trailing `'trusted` (`(.q.connect host port 'trusted)`, or
  after the optional arguments, `(.q.connect host port user password
  timeout_ms 'trusted)`) evaluates what that peer pushes unrestricted, source
  text included, as the script's own code. The default is unchanged: without
  the option the connection keeps the poll's setting, restricted under `-U`.
  Inbound connections are unchanged, and stay restricted while a trusted one
  is open. Any other trailing symbol is a `domain` error, raised before
  anything connects. `.q.connect` is a restricted builtin, so a restricted
  peer cannot open a trusted connection. For embedders, `q_conn_attach_opts(poll,
  fd, flags)` takes `Q_CONN_TRUSTED`. `q_conn_attach(poll, fd)` is
  `q_conn_attach_opts(poll, fd, 0)`, and unknown flag bits return -1 with the
  fd untouched.
- **`.q.querylog` writes q requests to the core's query log, on request.**
  Requests the `-q` listener serves were never recorded in `(.sys.querylog)`,
  the ring the core's native IPC server feeds (`-Q 1`,
  `.sys.querylog.enable`), so what the q wire costs the poll thread, and
  which pushes fail, could not be read there. `(.q.querylog true)` makes each
  request the listener evaluates one row: finish time, duration with decode
  included, and status (the error's code when it fails, `access` for source
  text refused on a restricted connection, `ok` otherwise). A string request
  is logged verbatim; a list request, the shape a q publisher pushes, as its
  head and the frame's size (`(upd ...) 132 B`), because formatting a pushed
  table back to source would cost more than the push. Async frames are rows
  too, with the status of what the `.q.on 'async` hook raised. A frame that
  does not decode is a row, and a RESPONSE frame, which is data for a parked
  `.q.send`, is not. Rows are written only while the core's own log is on.
  **The default is unchanged: off**, and then nothing is written, as before.
  `(.q.querylog)` returns the switch and `(.q.querylog false)` clears it. It
  changes no existing `.q.*` verb and no wire behaviour; it adds one
  restricted verb and, for embedders, `q_querylog_set`, `q_querylog_get` and
  `q_querylog_forget` (`q_env_register` clears the switch for a new runtime).
  The server builds against core releases whose `ray_qlog_end` takes four
  arguments and against core dev, where it takes a fifth (`dropped`).

- **`q_connect_gai_error()`** returns the `getaddrinfo` code (`EAI_*`, for
  `gai_strerror`) when the calling thread's latest `q_connect` or
  `q_connect_opts` returned `Q_ERR_SOCKET` because the host did not resolve,
  and 0 otherwise.
- **`q_serve_at` takes port 0, and `q_serve_port` reads the bound port back**
  (#80, in part). With `Q_HAVE_LISTENER_PORT` (a core with #2646; set by
  default when it defines `RAY_POLL_LISTENER_AUTH_API`, define it 1 yourself
  for v3.6.0) port 0 asks the kernel for a free port; on an older core it is
  refused as before. `q_serve_port(poll, id)` gives a q listener's port, or -1
  for an id that is not one (closed included), on every core. Per-listener
  password and role are not supported yet: every q listener still uses the
  poll's, and the core refuses `ray_poll_listener_auth_set` for a q listener.
- **q listeners honour a per-listener password and role** (#80). On a core
  with per-listener auth (`RAY_POLL_LISTENER_AUTH_API`, core #2821, on core
  `dev`; `q_server.h` sets `Q_HAVE_LISTENER_AUTH` from it), a q listener
  carries the core's listener mark. `ray_poll_listener_auth_set(poll, id,
  password, restricted)` on a q listener's id now applies to it: `q_accept`
  takes the listener's role (its own, else the poll's) and `q_read_handshake`
  checks the login against the listener's password (its own, else the
  poll's). A login still pending when its listener is closed is refused, also
  if a later listener takes the id. `ray_poll_listener_port`,
  `ray_poll_listener_close` and `.sys.listeners` see q listeners too. On older
  cores nothing changes: every q listener uses the poll's password and role.

### Changed

- **The line logged when an async frame fails now says which connection and
  why.** An async frame has no reply, so a failure was reported only as `q:
  async message raised an error`, with no handle, no error and no way to tell
  a `.q.on 'async` hook that raised from a restricted connection that refused
  a source string. It is now `q: async message raised an error (handle=0
  code=access msg="restricted")`, and for a string refused on a restricted
  connection it also carries the text: `q: async message raised an error
  (handle=0 code=access msg="source text disabled on restricted q connection"
  text="(set fromstr 99)")`. The old `q: async message raised an error`
  prefix is kept, so existing log matching still works; the `text=` field
  and the code tell a refusal from a hook error. `text` is the first 64 bytes
  of the string, with control characters, quotes, backslashes and non-ASCII
  bytes escaped (`\n`, `\x01`), and the message is cut at 128 bytes, so a
  peer cannot flood or forge log lines. A raise's text is read only for a
  frame that was evaluated, never left over from an earlier request. Nothing
  but the stderr text changes.

### Fixed

- **`q_connect` leaves errno naming the failure** (#82). Return codes are
  unchanged. A refused connect with a timeout left `EINPROGRESS` and now leaves
  the `SO_ERROR` code (`ECONNREFUSED`), as the same connect without a timeout
  did. `Q_ERR_TIMEOUT` leaves `ETIMEDOUT`. A host that does not resolve kept
  whatever errno an earlier call had left; errno is now 0 (the cause, with
  `EAI_SYSTEM`) and the reason is in `q_connect_gai_error()`. A NULL or empty
  host or a port outside 1..65535 leaves `EINVAL`. The `close` and
  `freeaddrinfo` after a failed connect no longer overwrite it.

- **`make rayforce` builds on core v3.6.0 and later again.** Core v3.6.0
  replaced the `port > 0` tests in `src/app/main.c` with a `serve` flag, so
  the four `sed` anchors that keep the process alive for `-q` no longer
  matched and the build stopped at "the -q keep-alive patch did not apply to
  this core". The patch now has an anchor for each form and applies the one
  the core has, so it builds on core v3.5.0 and earlier (`port > 0`) and on
  v3.6.0 and later (`serve`). The guard is unchanged in strength: exactly
  four sites must be patched, otherwise the build fails with a message naming
  the count.

- **A request whose text holds a NUL byte is refused, not run up to the NUL.**
  The server handed a string request to the parser as a C string, which ends at
  the first NUL, so `h "(+ 1 2)\0(+ 5 5)"` answered `3`, the first form only,
  and an async one ran its first form. Real q refuses such text (`'char`). The
  server now answers a sync request with a `parse` error (`request text
  contains a NUL byte`) and logs an async one as `q: async message raised an
  error`, before a `.q.on` hook, the journal or the evaluator sees it, so
  nothing is written to the WAL and a replay cannot run what the live request
  did not. `.q.dispatch_sync` refuses such a string the same way. The wire
  changes only for this input: a reply that was a value is now an error frame.
  Text without a NUL is unchanged, and so is a request that is not a string.

- **A reply over 256 MiB answers with a `limit` error instead of dropping the
  connection.** The reply was queued unchecked: when the socket took part of it
  and the rest did not fit the 256 MiB outbound cap, the server closed the
  connection with half a frame on the wire, so q reported `rcv handle: 3. OS
  reports: Invalid argument` for `h "til 40000000"` and the next request on the
  handle failed with `Bad file descriptor`. Whether such a reply went out whole
  also depended on how much the socket took at once. A reply whose frame, header
  included, is over 256 MiB is now refused before anything is written, and the
  request gets `'limit` (`reply of N bytes exceeds the 268435456-byte limit`);
  the connection stays open. A reply of exactly 256 MiB is still sent, and
  replies are not compressed. `.q.post` of such a frame returns the same `limit`
  error, where it returned `post queue full or out of memory` or closed the
  connection. A peer that was slow to read, with replies already queued, is
  closed as before. The wire changes only for a reply over the cap: the
  connection used to be dropped or, when the socket took enough of it at
  once, delivered; an unusually large reply a peer relied on getting through
  is now an error.

### Notes

- **2.7.0 restricted outbound connections under `-U`, and should have listed
  it as a breaking change.** Its "`-U` restricts evaluation on q
  connections" entry covers connections created by `q_conn_attach`, which
  is what `.q.connect` uses. So under `-U` a publisher's push to a subscriber
  is evaluated restricted: `` (`upd;packet) `` still reaches `upd`, but `upd`
  cannot `set`, and the push fails with `access`. Only the journal line `q:
  async message raised an error` shows it. Before 2.7.0 such a push ran
  unrestricted. A subscriber that runs under `-U` migrates by opening its
  publishers' connections trusted:

  ```clojure
  (set h (.q.connect "pub-host" 5010 "" "" 5000 'trusted))
  (.q.send h ".net.sub[0]")
  ```

  An embedder calls `q_conn_attach_opts(poll, fd, Q_CONN_TRUSTED)` in place of
  `q_conn_attach(poll, fd)`. Until now the only workaround was a
  process-wide `.q.on 'async` hook. That hook replaces the default evaluation
  of every async frame, inbound ones included, so the option is the narrower
  fix.

## [2.7.1]

Built and tested (`make test` with a real q, `make rayforce` and
`make check-binary`) against core v3.5.0 (`61a56d8`). Core v3.5.0 gives a
parse error a message, so a q client now receives `parse: unterminated list
...` where it received `parse`.

### Fixed

- **A restricted q request no longer binds into a frame the embedder has
  open.** The q listener and `q_conn_attach` set the core's restricted flag
  for a restricted connection's frame, but did not record the frames already
  open, as the core's own IPC does with `ray_eval_restrict_enter` (core #1186).
  So when the embedder ran the poll from inside a frame, such as a
  `(do (let k 1) (.q.send h ...) k)` whose peer pushed a request before its
  reply, that request's `let`, reached through `.q.dispatch_sync` with source
  text, rebound `k`. The frame is now evaluated through
  `ray_eval_restrict_enter` / `ray_eval_restrict_leave`, and such a `let`
  fails with `access`. A `.q.on` hook still runs unrestricted.
  This needs a core with `ray_eval_restrict_enter`, which rayforce-q detects
  by `RAY_POLL_AUTH_API` (core #1215, after #1186) as `Q_HAVE_RESTRICT_FRAMES`.
  An older core keeps the old behaviour, so the v2.11.0 floor stands.
- **A `.q.on` hook no longer sees the frames of the request that reached it.**
  A hook runs unrestricted, and it ran inside the restricted request's frames.
  A request such as `(do (let handler (fn [x] ...)) (.q.dispatch_sync "y"))`
  shadowed the global `handler` a hook calls, and the peer's lambda ran
  unrestricted. A hook now runs isolated, as the core runs a `.sys.trust`
  lambda: it sees its arguments, its captures, its own frames and the
  globals. This needs `ray_env_isolate_begin` (core #1183), which every core
  with `Q_HAVE_RESTRICT_FRAMES` has. On an older core the shadowing still
  works. A hook also no longer sees the frames of embedder code that calls
  `.q.dispatch_sync` or pumps the poll inside a frame, trusted or not.
- **`.q.dispatch_sync` refuses a string argument from a restricted
  caller.** A restricted request could not send source text as a string,
  but a call such as `(.q.dispatch_sync "(set x 1)")` handed the string to
  the sync hook. A hook runs trusted, so one that parsed its argument ran
  the peer's source unrestricted. `.q.dispatch_sync` now answers a string
  argument from a restricted caller with the `access` error a string request
  gets, with a hook installed or not. A string nested in a request still
  reaches a hook as data: on the q wire a sync hook receives the whole
  request. So a hook must not eval or parse its argument (README,
  "Restricted connections"). **Behaviour change** for a restricted peer
  that relied on it without a hook, where the string ran restricted.
  A WAL replay re-imposes each request's restriction, so it refuses what
  was refused live, and an unrestricted request replays as before.

## [2.7.0]

Needs rayforce core v2.11.0 or later, as before. Some features need a newer
core and are compiled out or refused on an older one: q timespan and the
raised-error text need v3.0.1 or later; journaling inbound q sync requests
needs `ray_ipc_set_auto_journal_eval` (absent in v2.11.x, where a journaled q
request is refused); and `-q` with `-u`/`-U` needs `RAY_POLL_AUTH_API` (core
#1215, `028e7d7a`), which is on core `master` but in no core release yet,
v3.0.2 included. Built and tested (`make test` with a real q) against core
v2.11.5 (`5d5f47c2`), v3.0.2 (`d5a44cdb`) and `master` at `57841b0b`, and
`make check-binary` passes for a binary built against that `master`.

### Added

- **`.q.on 'open` and `(.q.handles)` for inbound q connections.** A connection
  accepted by the `-q` listener was invisible to scripts until its first frame:
  `.q.on` had `'sync`, `'async` and `'close` but no `'open`, and nothing listed
  the open connections. `(.q.on 'open fn)` runs `fn` with the handle once per
  inbound connection, when its handshake completes and before any frame is read;
  `(.q.handle)` is valid inside it, and an error it raises is logged, like one
  from `'close`, without closing the connection or stopping the listener.
  `(.q.handles)` returns a table with one row per open, established inbound
  connection: `handle`, `queued_bytes` (bytes waiting in its outbound queue) and
  `limit_bytes` (the queue's cap), named as in the core's `(.ipc.handle h)`, and
  empty with the same columns when nobody is connected. It is refused for a
  restricted peer, as `.q.post` is. The C side adds `Q_HOOK_OPEN` (so
  `Q_HOOK_COUNT` is 4) and `q_conn_table`. Registering these connections in the
  core's handle table, so `.ipc.handle` sees them, needs core changes and is not
  part of this.
- **q timespan decoded and encoded as `TIMESPAN`.** A q timespan atom (`-16`)
  or vector (`16`) is i64 nanoseconds, the payload of the core's `TIMESPAN`,
  so it is copied and re-tagged, and `0Nn` decodes to the null timespan (the
  vector null gate is set as for the other i64 types). A `TIMESPAN` atom or
  vector encodes as `-16` / `16`, in tables, dicts and lists too. Before, a
  frame holding one was refused with `q: unsupported wire type`, and
  `(- ts1 ts2)` on timestamps, which yields a `TIMESPAN`, could not be sent
  or returned (`q: cannot serialize message`). This needs a core that declares
  `RAY_TIMESPAN` (v3.0.1 and later); `q.h` detects it as `Q_HAVE_TIMESPAN`. On
  v2.11.x the timespan code is compiled out, the v2.11.0 floor stands, and a
  timespan is still refused with `q: unsupported wire type`.
- **Reply-local q temporal wire kinds.** `(.q.as_kind kind value)` emits a
  TIMESTAMP/DATE/TIME atom or vector as q `datetime`/`month`/`minute`/`second`,
  and `(.q.with_kinds schema table)` applies an explicit `column -> kind`
  symbol dict to a table (including a wrapper nested in a larger reply).
  Values must be exactly representable and typed nulls keep the requested q
  type; validation errors identify the column and row. The C equivalents are
  `q_wrap_as_kind` and `q_wrap_with_kinds`. Wrappers are reply-local and
  adapter-tagged, with no process-global registry or automatic `upd`/dict
  recognition, and unwrapped replies keep the existing `p`/`d`/`t` mapping.
  They remain normal owning LIST values and are borrowed by `q_encode`.
  Schema matching is per-table intersection, but every requested column must
  occur in at least one wrapped table so misspellings fail explicitly.

- **Inbound q connections: handle, push, hooks.** `(.q.handle)` now also names
  an *inbound* connection while its frame is being handled (it was outbound
  only). `(.q.post h msg)` sends `msg` as a q ASYNC frame on any open q
  connection and returns at once (queued on the poll; a later `.q.send` on the
  same handle flushes it first, so order is kept); `handle`/`io` errors
  otherwise. `(.q.on 'sync|'async|'close fn)` registers hooks that mirror the
  core's `.ipc.on.*` (`.q.on.*` cannot be `set`): the sync hook receives the
  decoded request, replaces the default eval and its value is the reply; the
  async hook has no reply; the close hook gets the handle once per inbound
  connection just before teardown (errors logged and swallowed). A non-lambda
  clears a hook. A char-vector request reaches the hooks unparsed. In C:
  `q_conn_post`, `q_hook_set`. With a sync hook installed, a journaled sync
  request is recorded as `(.q.dispatch_sync (quote <request>))`, and
  `.q.dispatch_sync` applies the hook installed at replay time (default
  evaluation without one), so install hooks before `.log.replay`; in C:
  `q_dispatch_sync`. The hooks are released by the poll's teardown, while the
  runtime's heap is alive and after the open connections' close hooks ran
  (`q_hooks_release()` for a runtime destroyed without a poll), and
  `q_env_register()` drops what an earlier runtime left: a hook no longer
  outlives its runtime.
- **`.q.readonly`: an allow-list of read-only q requests that are not
  journaled.** With a WAL open every sync q request is journaled before it is
  evaluated, polls included (200 one-argument `get_seq` calls added 12 800
  bytes, and replay re-runs them). The write has to precede the evaluation, so
  it cannot be skipped afterwards; `(.q.readonly ['get_seq 'app.status])`
  declares the heads of pure reads up front. A sync request whose head is
  listed (call list, all-symbol call vector, or a string that is one form
  headed by the name) is dispatched as before, hooks included, and not written.
  `(.q.readonly)` returns the list, an empty vector clears it. The embedder
  promises the heads are reads: a mutation under one is lost on replay, and
  only the head is examined (a nested call is not). Default empty (unchanged
  behaviour), process-wide, not persisted: set it at load time. In C:
  `q_readonly_set`, `q_readonly_get`, `q_readonly_forget`. The names are
  read through the vector's own symbol domain, so a column loaded from a
  splayed table (or a slice of one) installs the names it holds. `{` and `}`
  end a head like `(` does: `(get_seq{})` is recognised.

### Changed

- **`make rayforce` / `make test` accept a core commit in `RAYFORCE_REF`.**
  `RAYFORCE_REF` was handed to `git clone --branch`, which takes a branch or a
  tag only. A value of 40 (or 64) hex digits is now fetched at depth 1 and
  checked out instead, so a build can be pinned to a core commit
  (`make rayforce RAYFORCE_REF=<full hash>`). A branch or a tag is cloned as
  before, and so is the unset case (the tip of the core's default branch). The
  server must allow fetching a commit by hash (GitHub does).
  `make check-core-ref` checks a branch, a tag and a hash against the network.
- **`-q` listens on loopback by default.** The q listener bound every
  interface. `rayforce -q [HOST:]PORT` now binds `HOST` (mirroring the core's
  `--port HOST:PORT`), else `$RAYFORCE_Q_BIND_HOST`, else `127.0.0.1`; pass
  `0.0.0.0` for the old behaviour. A host that is not an IPv4 address fails
  instead of widening the bind. **Behaviour change** for deployments that
  reached `-q` from another machine. In C: `q_serve_at(poll, host, port)`;
  `q_serve` keeps the wildcard bind for bindings.

### Fixed

- **`(.sys.build)` reports the core's version, not `0.0.0`.** The core takes its
  version from the newest `vX.Y.Z` tag of the checkout it is built in; the
  shallow clone has no tags and `RAYFORCE_LOCAL_PATH` copies without `.git`, so
  every `make rayforce` binary said `0.0.0`. `make rayforce` now passes the core
  its own `RAY_VERSION` override: `RAYFORCE_REF=vX.Y.Z` gives that version, any
  other ref (a branch or a commit) gives the newest `vX.Y.Z` tag of the core's
  repository, as the core's own Makefile picks in a full clone, read with
  `git ls-remote` from `RAYFORCE_GITHUB` (or from `RAYFORCE_LOCAL_PATH` when it
  is a git checkout). `make rayforce RAY_VERSION=X.Y.Z` sets it explicitly. If no
  tag can be read (offline, or a local copy without `.git`) the build warns and
  the version stays `0.0.0`. The tags are read only by `make rayforce`, not by
  `make test`, `lint` or `clean`. `make check-binary` asserts the version.
- **A `-q` listener with a startup script no longer ends with the script.**
  The core's `main()` keeps a process running for its own `-p` listener only,
  so `rayforce -q 127.0.0.1:PORT script.rfl </dev/null` ran the script and
  exited 0 unless `-i` was given, taking the listener with it. `make rayforce`
  now patches the same conditions to count a `-q` listener too (a failed
  startup script is fatal, a script is followed by the event loop, and with no
  terminal and no script the process serves without a REPL), and fails the
  build if the patch no longer applies. `make check-binary` runs
  `test/binary.sh` against the built binary.
- **`-u`/`-U` protect the `-q` listener.** The q handshake read the login but
  never checked it, so `rayforce -q 5000 -u secret` protected native IPC
  (`-p`) and left the q port open to any login. The q listener now checks the
  login with the core's own verifier, `ray_poll_auth_check`, as native IPC
  does: `user:password`, `:password` and a bare `password` are accepted, and a
  wrong, empty or missing password closes the connection with no capability
  byte, before the `'open` hook runs. The username is not an authorization
  identity, as on native IPC. Without `-u`/`-U` the q listener is still
  unauthenticated. **Behaviour change** for q clients that connected to a
  password-protected process without the password. This needs a core with
  `RAY_POLL_AUTH_API`. On an older core `rayforce -q` with `-u`/`-U` refuses
  to start (`q: -u/-U with -q needs a core with RAY_POLL_AUTH_API`), and a
  poll with a password set refuses every q login, rather than serving a port
  that ignores its password.
- **`-U` restricts evaluation on q connections.** The q listener never turned
  on the core's restricted evaluator for its frames, so a q peer of a `-U`
  process (or of a poll set with `ray_poll_set_restricted`) could call `set`,
  `.q.connect` and the other builtins marked `RAY_FN_RESTRICTED`. Each inbound
  and attached (`q_conn_attach`) connection now takes the poll's restricted
  setting when it is created and evaluates its frames under it: a call list
  cannot reach a restricted builtin (`access` error), and a string request,
  being source text, is refused with `access` before any hook sees it or the
  WAL records it. A `.q.on` hook is embedder code and runs unrestricted, with
  the decoded request as data, so it can validate and store an allowed update.
  **Behaviour change** for q clients of a `-U` process that sent strings
  (`h "(+ 1 2)"`): send a call list (`` h (`count;1 2 3) ``) instead.
- **q tables with string columns decode.** q has no string vector: a text
  column is a list of char vectors (`([] b:("x";"yy"))`) or, when every cell
  is one character, one char vector (`([] b:"xy")`). Both shapes were decoded
  as they are outside a table, a list of strings or a single string, neither
  of which is a valid table column. They now decode to a `STR` column.
- **A password with an empty username reaches the q handshake.**
  `q_connect(..., "", "password", ...)` sized space for `:password` but copied
  it only when the username was non-empty, silently sending the anonymous
  `03 00` handshake instead. The client now sends the supplied tuple as
  `:password`, followed by its capability byte and NUL.

- **A hard `.q.post` send failure removes the dead handle.** When the peer had
  already closed and the first direct send failed before writing any bytes,
  `.q.post` reported a queue or allocation failure and left the unusable
  connection registered. It now closes the connection and reports that the
  post failed because the connection was lost; a recoverable zero-byte queue
  refusal still leaves an otherwise healthy stream open.

- **A frame left half written closes the connection.** With the direct send, a
  reply or `.q.post` larger than the socket buffer is written in part and its
  tail queued. When the tail could not be queued after a prefix had gone out,
  the call reported `io` but left the handle open, and the next frame would
  have been read as the rest of this one. The connection is now closed in that
  case (a refusal with nothing written still leaves it untouched).

- **q-wire SYNC frames are journaled when a WAL is open.** The core logs every
  inbound native SYNC frame before evaluating it (`.log.open` / `-l` / `-L`),
  but the q listener evaluated its frames with no journal hook, so a Rayfall
  service fed over `-q` journaled nothing and `.log.replay` rebuilt none of
  its state. Each decoded q SYNC request is now serialized in the native frame
  format and written through `ray_journal_write_bytes` before it is evaluated
  (restricted bit copied into the logged header); if the write fails the
  request is not evaluated and the client gets an `io` error, as in the core.
  ASYNC frames are not journaled, following the core (sync is its
  state-mutation channel): a q feed that needs durable writes must send sync.
  The request is evaluated, and journaled, in one data form with every LIST
  argument wrapped in `quote`, so live dispatch and replay run the same
  expression (the replay does not re-mark `RAY_EVAL_LITERAL_FALLBACK`). A LIST
  argument whose head names a callable, as in `(`upd;(`in;1 2))`, now reaches
  the handler as the list, where it used to be called. A request whose native
  payload is above the 256 MiB the core's replay accepts is refused with a
  `limit` error before it is written or evaluated. With a core that provides
  `ray_ipc_set_auto_journal_eval`, the eval runs in the core's auto-journal
  scope and a nested `.log.write` is refused, as for a native frame. A core
  without it (v2.11.x) cannot set that scope, so there a request that would be
  journaled is refused with a `domain` error before it is written or
  evaluated.

- **Error text reaches the q client.** A server-side `(raise "custom failure")`
  arrived as `'domain` and `(undefined_fn 1)` as `'name`: only the category was
  encoded. An engine error now reads `category: message` (the message alone
  when it already starts with the category), such as
  `'type: cannot add i64 and str`; an error with no message is still the bare
  category. An uncaught `raise` sends the raised value, rendered as the REPL
  prints it, as the whole text with no category, as kdb+ does:
  `(raise "custom failure")` arrives as `'custom failure` and `(raise 'TIME)`
  as `'TIME`, from a called function or a sync hook alike. A raised value
  belongs to its request: a decode or journal failure, or the next request,
  never reports an earlier raise. `ray_raise_clear`/`ray_raise_render` (core
  v3.0.1, absent in v2.11.x) are weak references, so on v2.11.x an uncaught
  `raise` is still the bare category, and the v2.11.0 floor stands.

- **An empty request returns `(::)`, not `parse`.** q `h ""` (and a
  whitespace-only string) is the ping/flush kdb tools and feeds use; the
  server now answers it with the identity instead of a Rayfall parse error.

## [2.6.0]

Needs rayforce core v2.11.0 or later, for `ray_sock_set_keepalive` (core
#589). Built and tested (`make test` with a real q) against rayforce core
v3.0.1 (`0aa2d6a`) and against v2.11.0 (`dc9b12a`), the oldest core it
supports. Two PRs from ihrfv (#24, #25).

### Added

- **`q_connect_opts`** is `q_connect` with a keepalive argument, which means
  what `keepalive_ms` means to the core's `ray_ipc_connect_opts`:
  `Q_KEEPALIVE_AUTO` (0) arms keepalive at the core's 60 s default,
  `Q_KEEPALIVE_OFF` (-1) arms nothing, and a budget in ms arms keepalive at
  that budget plus `TCP_USER_TIMEOUT`. A 25 s budget probes after 12 s idle,
  then every 4 s.

### Changed

- **`q_connect` turns keepalive on** at the core's 60 s default, as
  `ray_ipc_connect` does. A peer that vanishes without closing, such as a
  VPN tunnel reaped without a FIN, is now noticed, where a connection used
  to wait on it forever. Every caller gets it, `.q.connect` included. It is
  armed after the handshake and survives `q_conn_attach`. A failure to arm it
  is ignored, as in the core. The other side: an idle connection whose
  network is down for 30-60 s or more (a Wi-Fi roam, a VPN reconnect) is now
  closed, where it used to resume. `Q_KEEPALIVE_OFF` keeps the old behaviour.
- **A connection rayforce-q opened takes frames up to 2 GiB**, the most the
  classic header can declare, where every connection stopped at 256 MiB.
  That is `q_connect`'s responses, `q_decode`, `q_decode_cols` and a
  connection under `q_conn_attach`. A q publisher's catch-up passed the old
  limit: a frame of 661 MiB uncompressed came in 116 MiB on the wire, and
  decompression refused it. A connection a `q_serve` listener accepted keeps
  256 MiB per frame body, on the wire and decompressed. Decoding a
  frame adds several times its uncompressed size in memory: a 661 MiB frame
  peaked at about 3 GB.
- **An attached connection closes on a frame it cannot decode**, and logs the
  reason with the frame's size. That covers a frame cut short, a q type
  rayforce-q does not decode, such as a timespan or a lambda, and running out
  of memory, on an async push or a sync request alike. It used to log "q:
  async message raised an error", drop the frame and stay open, so a
  subscriber carried on missing that data with nothing to make it reconnect.
  The failure repeats on every replay of that frame, so a subscriber should
  back off between reconnects. An async frame whose handler raises is still
  only logged, and a sync one still gets the error as its response. A
  connection a `q_serve` listener accepted is unchanged.
- **A decode error carries its whole text** in its message, where
  `ray_error_msg()` reads it. Its code still holds only the first 7 bytes, as
  before, so "q: buffer underflow (vec body)" no longer reads "q: buff".

## [2.5.0]

Built and tested (`make test` with a real q) against rayforce core `master`
at `5d5f47c2` (v2.11.5); the core did not change.

### Added

- **`q_decode_cols`** decodes a table message keeping only the named
  columns, in the order named, as q's `` cols#t `` does. The other columns are
  skipped by their serialized length: nothing is allocated for a string cell
  and no symbol is interned, so a column `q_decode` rejects (a timespan) can
  be skipped too. For a keyed table the key comes back whole and the names
  pick among the value columns. A name the table lacks is a `RAY_ERROR`
  naming it. With no names, or for a message that is not a table, it is
  `q_decode`. On a 100 000-row, 142-column window kept to 23 columns, it
  decodes in ~43 ms against `q_decode`'s ~182 ms; a message holding only
  those 23 columns decodes in ~37 ms.

## [2.4.0]

Built and tested (`make test` with a real q) against rayforce core `dev` at
`12502a6e` and `master` at `dc9b12a` (v2.11.0); the core did not change.

### Added

- **`(.q.handle)`** names the connection whose pushed frame is being handled:
  inside a handler a `` (`upd;x) `` called, the handle `.q.connect` returned
  for that connection; anywhere else, -1. One process subscribed to several
  publishers can now tell their frames apart, which q itself does with
  `.z.w`. A handler that sends on another connection and dispatches that
  connection's frames meanwhile gets its own handle back when the send
  returns; a handler that closes its own connection still reads the handle
  it was called on. For bindings the same value is `q_conn_current()` in
  `q_server.h`.

## [2.3.0]

Built and tested (`make test` with a real q) against rayforce core `dev` at
`43b9941`. The core v2.11.0 (`dc9b12a`) the Rust bindings pin carries every
poll API this release uses, so nothing in the core needed to change. Eight
hardening PRs from Evgen Belozerov (#14, #15, #17–#21).

### Added

- **`q_conn_is_handle(poll, id)`** reports whether a selector id names an open
  Q connection owned by this module. Connection state carries a magic word,
  and `q_conn_send` / `q_conn_close` / `.q.close` check it, so an id that
  belongs to some other selector is refused instead of being closed.
- **Keyed tables keep their Q dictionary wire type.** A keyed table (a
  2-element `(keys, values)` list of two tables carrying the dict attribute)
  encodes as a Q dict of two tables and decodes back to the same shape; a dict
  with a table on only one side is rejected as unsupported.

### Changed

- **Q timespan atoms and vectors are rejected as unsupported**, instead of
  being decoded as timestamps that showed a duration as a date.
- **Large frames are received in 64 KiB chunks.** The server no longer
  reserves a frame's full advertised body before any of it arrives, so a peer
  that advertises 128 MiB and goes idle costs a few KiB rather than the whole
  allocation. The 256 MiB frame limit is unchanged.
- **Server responses are queued through the poll's writable events** instead
  of being written synchronously, so a slow reader no longer parks the shared
  event loop. Queued output is bounded by the frame limit; a peer that exceeds
  it is dropped.
- **Poll-attached sync sends honour the `.q.connect` timeout on the write side
  too.** `q_conn_send` waits for writability under the same deadline it waits
  for the response; a send that times out deregisters the handle with a
  `timeout` error.

### Fixed

- **Malformed frames could corrupt memory or exhaust the stack.** Both codec
  walks are bounded at 128 levels of nesting; encoded sizes are
  overflow-checked and compared against what was actually written; symbol
  vectors are checked against the remaining frame before allocation;
  unsupported nested values are refused before serialization.
- **The blocking client could deliver a stale response to the next request.**
  A transport or framing failure in `q_exchange` / `q_send` now shuts the
  socket down, since the request/response boundary may be out of step; the
  caller still owns and closes the fd. A peer closing mid-read reports
  `ECONNRESET` instead of a bare failure.
- **Header-only and malformed frames on the server.** An unknown message type,
  an invalid compressed flag (anything but 0 or 1, on the blocking client and
  the listener alike), a RESPONSE from an inbound client, and a SYNC or ASYNC
  request with no body all close the connection. Before, a header-only request
  earned an identity reply and an unknown type was caught only after its body
  had been read. A header-only RESPONSE on an outbound connection wakes the
  parked `q_conn_send` with an `empty` error instead of a timeout.
- **Q error frames with trailing bytes are rejected** rather than decoded as a
  valid error.
- **Q listeners are closed when their poll is destroyed**; the listening socket
  used to leak.
- **`.q.send` and `.q.close` on the blocking path refuse handles above the
  socket range** rather than truncating them to an `int` and touching an
  unrelated descriptor.
- **A peer that went away mid-write no longer raises `SIGPIPE`**: sockets are
  opened with `SO_NOSIGPIPE` where it exists and sent with `MSG_NOSIGNAL`
  elsewhere.
- **`q_conn_pump` re-resolves the selector after every state step** and
  returns as soon as the parked response is ready, so a handler that closes
  the connection from inside cannot leave the pump on freed state.

## [2.2.0]

Built and tested (`make test` with a real q, `make rayforce`) against rayforce
core `dev` at `12502a6e`, which carries the fix for joins that leaked memory
per call once the right table passed 65 536 rows with the thread pool on
(core #621, issue #619). Nothing in this repository needed to change for that
core; the release records the pairing and ships the fixes below.

### Fixed

- **Poll-attached sync sends ignored the `.q.connect` timeout.** On the event
  loop `q_conn_send` waited for the RESPONSE without a deadline, so a peer that
  accepted a request and never answered parked the loop for good. The fd's
  receive timeout is now the round-trip budget; on expiry the handle is
  deregistered and `.q.send` fails with `timeout` (on both paths).
- **q minute, second and month decoded unscaled.** `09:30` came back as
  `00:00:00.570` and `2024.02m` as `2000.10.16`. They are now scaled to the
  rayforce TIME and DATE they mean; values those types cannot hold, and
  datetimes past the TIMESTAMP range, decode to the typed null.
- **`.q.connect` / `.q.send` / `.q.close` were callable by restricted (`-U`)
  IPC clients**, which let such a client make the server open outbound q
  connections. They are now registered as restricted builtins.
- **Wire and argument validation**: non-response frames are rejected where a
  response is expected, table wire markers and connect arguments are checked,
  oversized credential strings are refused, closed peers and identity replies
  are handled, native dict results encode, and the server CLI validates its
  port arguments. `.q.close` on a handle that is not open is an error.

## [2.1.1]

### Fixed

- **`make rayforce` failed under gcc's `-Werror`.** The sed patch that injects
  the Q serve hook into the core's `main.c` appended a compound statement after
  `if (poll) ray_runtime_set_poll(poll);` on the same line, which gcc rejects
  with `-Werror=misleading-indentation` (clang accepts it, so the break only
  surfaced on Linux builds). The injection now emits a single braced
  `if (poll) { ... }` block.

## [2.1.0]

### Added

- **Connections on the event loop** — `q_conn_attach(poll, fd)` puts an already-connected, already-handshaken `q_connect` fd under the poll's rx machine, with `q_conn_send` / `q_conn_close` for round-trips and teardown. `q_conn_send` writes its SYNC frame and then pumps the connection until the matching RESPONSE arrives, dispatching — not swallowing — whatever else lands in between. One rx state machine now serves both directions: inbound connections from the listener and outbound ones attached here. Mirrors `conn_pump` / `sync_send` in the rayforce core's own IPC.
- **Rayforce can be a q subscriber.** A pushed frame is dispatched instead of ignored, so `(.q.send h ".net.sub[0]")` once is a complete subscription: packets then arrive on the event loop, with no polling and no timer. A non-string payload goes through `ray_eval`, which makes a publisher's `` (`upd;packet) `` call `upd` — exactly what q's `.z.ps` does with `value x`, so a subscriber reads the same in Rayfall as it does in a q RDB. List arguments are marked literal-fallback first, as `core/ipc.c` does, so symbols inside a payload stay data instead of resolving against the environment.
- **`--poll` mode in the test driver**, plus `test/rfl/push/`: pushed lists, tables and dicts-of-tables, ordering across several frames in one read, async string payloads, a missing handler, a nested send on a busy handle, and use-after-close. The client suite now runs twice — with and without an event loop — because the poll path has to be a drop-in for every request/response case, not a feature bolted on next to it.

### Fixed

- **A pushed frame was read as the next response.** The client is a blocking socket nobody watches, so an async frame from a publisher sat in the receive buffer until the following `q_send` consumed it as its own reply — and from then on every response on that connection was one frame out of step. Frames are now routed by message type: RESPONSE to the sender parked on the connection, everything else to evaluation. The bug was timing-dependent, and therefore invisible whenever no push happened to land between two requests.
- **Connection fds leaked.** `q_on_close` freed the per-connection state but never closed the socket, so every connection the server dropped — protocol error, oversized handshake, peer close — leaked its descriptor. It now closes the fd, like `ipc_on_close` in the core, and releases a RESPONSE that was deposited for a sync wait which died mid-round-trip.

### Changed

- **`.q.connect` attaches to the event loop** when the host runtime has one, and the handle is then a poll selector id rather than a raw socket fd. Handles stay opaque — `.q.send` and `.q.close` take exactly what `.q.connect` returned — and a host without a poll (a binding embedding only the client, the `.rfl` test driver) keeps the blocking path and the fd handle unchanged. `q.c` itself is untouched: its contract of a bare, thread-safe, poll-free fd is what bindings without an event loop depend on.
- **A non-string request is no longer rejected.** `eval_request` used to answer `only string (char-vector) queries are supported`; it now falls through to `ray_eval`, the same contract the native IPC server has.

## [2.0.2]

### Fixed

- **Null gate on decode**: rayforce aggregation kernels consult null sentinels only when a vector carries the `RAY_ATTR_HAS_NULLS` gate, which a raw payload copy never sets. Decoded vectors with q nulls (`0N`, `0n`, null temporals, `0Ng`) produced wrong aggregates — `avg` folded `INT64_MIN` in as data, `min` returned the sentinel itself — while the payload bytes were correct. The decoder now scans each sentinel-supporting vector (fixed-width, datetime, and real paths) and flips the gate via one idempotent `ray_vec_set_null` on the first hit.
- **SYM vector encode ignored the resolution domain**: splayed/mmap SYM columns store ids as positions in the table's symfile domain, but the encoder resolved them against the runtime intern table — a served splayed table returned empty or wrong symbols. Ids now resolve through `ray_sym_vec_domain` / `ray_sym_domain_str`; the runtime-domain case is unchanged.
- **SYM vector encode assumed 8-byte ids**: narrow storage widths (`RAY_SYM_W8/W16/W32`, the attrs low bits) were read as `int64_t`, walking off the payload — encoding a narrow SYM vector (any splayed column with a small dictionary) crashed the server. Element reads are now width-aware.

## [2.0.1]

### Fixed

- **Datetime (`KZ`) decode**: a q datetime — an IEEE-754 double of fractional days since 2000-01-01 — was copied raw into a `RAY_TIMESTAMP` (i64 nanoseconds), reinterpreting the double's bit pattern instead of converting the value. Timestamps came back silently wrong by ~121 years (e.g. `2026.07.10T09:30:00.000` decoded to `2147.11.17D00:15:16.509272747`), and because the result carried the correct type code, consumers could not detect the corruption. Both the vector and the atom (previously unhandled — it errored with `unsupported wire type`) now convert days → nanoseconds, with the q null (`0n`) mapping to the null timestamp.


## [2.0.0]

### Added

- **Q server core** — a second language-neutral pair, `q_server.c` / `q_server.h`, mirroring the client: `q_serve(poll, port)` registers a non-blocking Q listener on a rayforce poll, evaluating each request as Rayfall and replying Q-encoded.
- **Embedded server**: `rayforce -q PORT` serves Rayfall over the Q wire on the REPL's own event loop (REPL stays interactive).
- **String-column wire support**: a column of strings (`RAY_STR`) serializes as a q general list of char-vectors and round-trips back.

### Fixed

- **GUID atom serialization**: a GUID *atom* keeps its 16 bytes in a child block, so `q_encode` was emitting pointer bytes for a single GUID


## [1.0.0]

First stable release of the Q IPC wire-format core: a language-neutral
`q.c` / `q.h` pair that bindings compile into their native extension alongside
the rayforce core.

### Added

- **Public API** over rayforce `ray_t`:
  - `q_connect(host, port, user, password, timeout_ms)` — open a connection,
    with optional username/password authentication and a connect + per-operation
    send/recv timeout (`<= 0` blocks).
  - `q_send(fd, msg, err, n)` — synchronous request/response.
  - `q_close(fd)`.
  - Split form `q_encode` / `q_exchange` / `q_decode`, so a binding can release a
    runtime lock (e.g. the CPython GIL) around just the blocking network wait:
    encode/decode touch the rayforce symbol table (hold the lock), `q_exchange`
    is pure socket I/O (release it).
- **Connection handle is the raw socket fd** — thread-safe and unbounded, with
  no shared connection table.
- **Wire-format coverage**
  - Atoms and vectors: bool, byte, short, int, long, real, float, char, symbol,
    guid.
  - Temporal: date, time, timestamp.
  - Nested: general lists, tables, and dicts (decoded to native rayforce dicts).
  - Typed nulls (`0N`, `0Nh`, `0n`, …) round-trip via matching sentinels.
  - Decompression of compressed server responses.
- **Error handling**: a q server-side error surfaces as a `RAY_ERROR` whose code
  and message both carry the q error text; transport/serialization failures
  return a short reason in the caller's `err` buffer.
- **Safety guards**: rejects messages larger than 4 GiB and big-endian peers.
- **Embedded binary** (`make rayforce`): a `rayforce` binary with the Q client
  compiled in and exposed as the `.q.connect` / `.q.send` / `.q.close` rayfall
  env functions, so any script or REPL session can query a Q server
  (`embed/q_env.c` is the registration shim).
- **Tests**: rayfall integration suite (`test/`) — connection lifecycle, every
  atom/vector type, temporal, collections, server errors, authentication, and
  nulls — run against a live `q` server, with a GitHub Actions workflow.
- **Docs**: [`README.md`](../README.md) overview and
  [`INTEGRATING.md`](./INTEGRATING.md) pin → compile → glue guide with Python,
  rayfall, and Rust examples.

### Notes

- Not a standalone library: it requires the rayforce core's `<rayforce.h>` and
  `table/sym.h` on the include path and links nothing else (defines its own
  `RAY_ATTR_DICT` / `ray_scalar_elem_size` fallbacks).
- A Q keyed table decodes to a 2-element `(keys, values)` list (rayforce has
  no keyed-table type); vector attributes (`s#`/`u#`/`p#`) are not preserved.

[1.0.0]: https://github.com/RayforceDB/rayforce-q/releases/tag/1.0.0
