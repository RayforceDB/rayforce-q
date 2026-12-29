#!/usr/bin/env bash
# Copyright (c) 2026 RayforceDB Team
# All rights reserved.
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

set -euo pipefail

DRIVER="${1:?usage: run.sh <driver> <rfl-dir>}"
RFL_DIR="${2:?usage: run.sh <driver> <rfl-dir>}"
HOST="${Q_HOST:-127.0.0.1}"
Q_USER="qtest"
Q_PASS="secret"

free_port() {
  python3 - <<'PY'
import socket
s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()
PY
}

# rfl_files DIR — the .rfl files under DIR, minus the timespan files when the
# core has no TIMESPAN (the driver reports its compiled-in Q_HAVE_TIMESPAN).
HAVE_TIMESPAN="$("$DRIVER" --have-timespan)"
rfl_files() {
  local f
  for f in "$1"/*.rfl; do
    if [[ "$HAVE_TIMESPAN" != "1" && "$f" == *timespan.rfl ]]; then
      echo "SKIP: ${f#"$RFL_DIR"/} (core has no TIMESPAN)" >&2
      continue
    fi
    printf '%s\n' "$f"
  done
}

# wait_for_port HOST PORT — return 0 once a TCP connect succeeds, 1 on timeout.
wait_for_port() {
  local host="$1" port="$2"
  for _ in $(seq 1 100); do
    if python3 -c "import socket; socket.create_connection(('$host',$port),0.2).close()" 2>/dev/null; then
      return 0
    fi
    sleep 0.05
  done
  return 1
}

# Locate the q binary (optional). Sets QBIN, or leaves it empty.
find_q() {
  QBIN="${Q_BINARY:-}"
  if [[ -z "$QBIN" ]]; then
    for c in "$HOME/q/m64/q" "$HOME/q/l64/q" "$(command -v q || true)"; do
      if [[ -n "$c" && -x "$c" ]]; then QBIN="$c"; break; fi
    done
  fi
  [[ -n "$QBIN" && -x "$QBIN" ]] || QBIN=""
}

q_home_for() {
  local qbin="$1" qdir parent
  if command -v python3 >/dev/null 2>&1; then
    qbin="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$qbin")"
  fi
  qdir="$(cd "$(dirname "$qbin")" && pwd)"
  parent="$(cd "$qdir/.." && pwd)"
  if [[ -f "$qdir/q.k" ]]; then
    printf '%s\n' "$qdir"
  elif [[ -f "$parent/q.k" ]]; then
    printf '%s\n' "$parent"
  else
    printf '%s\n' "$parent"
  fi
}

PIDS=()
FDS=()
WORK="$(mktemp -d)"
cleanup() {
  for fd in "${FDS[@]:-}"; do eval "exec $fd>&-" 2>/dev/null || true; done
  for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${PIDS[@]:-}"; do wait "$pid" 2>/dev/null || true; done
  rm -rf "$WORK"
}
trap cleanup EXIT

echo "running codec selftest..."
"$DRIVER" --codec-selftest

echo "running exchange selftest..."
"$DRIVER" --exchange-selftest

echo "running send origin selftest..."
"$DRIVER" --send-origin-selftest

echo "running journal bound selftest..."
"$DRIVER" --journal-bound-selftest

echo "running hooks teardown selftest..."
"$DRIVER" --hooks-teardown-selftest

echo "running read-only allow-list selftest..."
"$DRIVER" --readonly-selftest

echo "running connection identity selftest..."
"$DRIVER" --conn-identity-selftest

echo "running connection generation selftest..."
"$DRIVER" --conn-gen-selftest

# Whether the core has the APIs Q_HAVE_RESTRICT_FRAMES stands for, which no
# macro marks: the driver fails these selftests when it does and the guard is 0.
CORE_ISOLATES=0
grep -q ray_env_isolate_begin "${CORE_SRC:-/nonexistent}/lang/env.h" 2>/dev/null && CORE_ISOLATES=1

echo "running restricted frame selftest..."
"$DRIVER" --restricted-frame-selftest "$CORE_ISOLATES"

echo "running hook scope selftest..."
"$DRIVER" --hook-scope-selftest "$CORE_ISOLATES"

echo "running dispatch source selftest..."
"$DRIVER" --dispatch-source-selftest

echo "running trusted connect selftest..."
"$DRIVER" --trusted-connect-selftest

echo "running connection introspection selftest..."
"$DRIVER" --conn-introspection-selftest

echo "running partial send selftest..."
"$DRIVER" --partial-send-selftest

echo "running Q CLI argument selftest..."
"$DRIVER" --q-cli-selftest

echo "running q authentication selftest..."
"$DRIVER" --q-auth-selftest

echo "running listener port selftest..."
"$DRIVER" --listener-port-selftest
"$DRIVER" --listener-auth-selftest

# ---- Bind address of the `-q` listener: loopback unless asked otherwise.
# q_serve_from_args is what the rayforce binary runs for `-q`; the driver's
# --serve-args drives it directly. Reads the kernel's listening table, so it
# needs /proc/net/tcp (Linux) and skips elsewhere.
if [[ -r /proc/net/tcp ]]; then
  echo "checking the -q listener's bind address..."
  listen_addr() {  # PORT -> local address of its LISTEN socket, e.g. 127.0.0.1
    python3 - "$1" <<'PY'
import socket, struct, sys
port = int(sys.argv[1])
for line in open("/proc/net/tcp").read().splitlines()[1:]:
    f = line.split()
    addr, p = f[1].split(":")
    if f[3] == "0A" and int(p, 16) == port:
        print(socket.inet_ntoa(struct.pack("<I", int(addr, 16))))
        break
PY
  }
  check_bind() {  # WANT PORT-spec [env assignments...] -- start a listener, compare
    local want="$1" spec="$2" port; shift 2
    port="${spec##*:}"
    env "$@" "$DRIVER" --serve-args -q "$spec" 2>/dev/null &
    local pid=$!
    PIDS+=("$pid")
    wait_for_port 127.0.0.1 "$port" || { echo "bind test: -q $spec did not listen" >&2; exit 1; }
    local got; got="$(listen_addr "$port")"
    kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true
    if [[ "$got" != "$want" ]]; then
      echo "bind test: -q $spec (env: $*) bound $got, expected $want" >&2; exit 1
    fi
  }
  BP="$(free_port)"
  check_bind 127.0.0.1 "$BP" RAYFORCE_Q_BIND_HOST=              # no host given: loopback
  check_bind 0.0.0.0 "$BP" RAYFORCE_Q_BIND_HOST=0.0.0.0          # env var opts in
  check_bind 127.0.0.1 "127.0.0.1:$BP" RAYFORCE_Q_BIND_HOST=0.0.0.0   # HOST:PORT wins over env
  check_bind 0.0.0.0 "0.0.0.0:$BP" RAYFORCE_Q_BIND_HOST=127.0.0.1
  echo "bind address checks ok (loopback by default)"
fi

# ---- Leg 1: Rayforce server
SERVERPORT="${SERVERPORT:-$(free_port)}"
"$DRIVER" --serve "$SERVERPORT" &
PIDS+=("$!")
wait_for_port "$HOST" "$SERVERPORT" || { echo "driver --serve did not come up on $HOST:$SERVERPORT" >&2; exit 1; }
echo "server up on $HOST:$SERVERPORT; running server round-trip tests..."
SERVER_RFL=()
while IFS= read -r f; do SERVER_RFL+=("$f"); done < <(rfl_files "$RFL_DIR/server")
"$DRIVER" --host "$HOST" --port "$SERVERPORT" "${SERVER_RFL[@]}"

# A connection the script opens under -U (--restricted) is restricted unless
# it is opened 'trusted. The --serve driver is the publisher: it pushes with
# (.q.post (.q.handle) ...), so this needs no q.
echo "running trusted outbound connection tests..."
TRUSTED_RFL=()
while IFS= read -r f; do TRUSTED_RFL+=("$f"); done < <(rfl_files "$RFL_DIR/trusted")
"$DRIVER" --poll --restricted --host "$HOST" --port "$SERVERPORT" "${TRUSTED_RFL[@]}"

echo "checking client keepalive socket options..."
"$DRIVER" --keepalive-selftest "$HOST" "$SERVERPORT"

echo "checking frame limits, client and listener..."
"$DRIVER" --frame-limit-selftest "$HOST" "$SERVERPORT"

echo "checking malformed Q frame handling..."
python3 - "$HOST" "$SERVERPORT" <<'PY'
import socket
import struct
import sys

host, port = sys.argv[1], int(sys.argv[2])

def recv_closed(sock):
    try:
        return sock.recv(1) == b''
    except ConnectionResetError:
        return True

with socket.create_connection((host, port), 1.0) as s:
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    s.sendall(struct.pack("<BBBBI", 1, 1, 1, 0, 9) + b"x")
    resp = s.recv(64)

if len(resp) < 9:
    raise SystemExit("malformed-frame test: server closed without Q error")
if resp[:4] != bytes([1, 2, 0, 0]):
    raise SystemExit(f"malformed-frame test: unexpected header {resp.hex()}")
if resp[8] != 0x80:
    raise SystemExit(f"malformed-frame test: expected Q error, got {resp.hex()}")

with socket.create_connection((host, port), 1.0) as s:
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    s.sendall(struct.pack("<BBBBI", 1, 1, 2, 0, 10) + bytes([101, 0]))
    if not recv_closed(s):
        raise SystemExit("invalid compressed flag was answered")

with socket.create_connection((host, port), 1.0) as s:
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    s.sendall(struct.pack("<BBBBI", 1, 1, 0, 0, 8))
    if not recv_closed(s):
        raise SystemExit("empty sync frame was answered")
PY

echo "checking a raised error does not leak into the next request..."
python3 - "$HOST" "$SERVERPORT" <<'PY'
import socket
import struct
import sys

host, port = sys.argv[1], int(sys.argv[2])

def read_frame(sock):
    hdr = b''
    while len(hdr) < 8:
        chunk = sock.recv(8 - len(hdr))
        if not chunk:
            raise SystemExit("raise-scope test: server closed the connection")
        hdr += chunk
    body = b''
    while len(body) < struct.unpack("<I", hdr[4:])[0] - 8:
        chunk = sock.recv(1)
        if not chunk:
            raise SystemExit("raise-scope test: truncated response")
        body += chunk
    return body

def chars(text):
    text = text.encode()
    return bytes([10, 0]) + struct.pack("<I", len(text)) + text

def sync(body):
    return struct.pack("<BBBBI", 1, 1, 0, 0, 8 + len(body)) + body

# One connection, sequential: request 1 raises OLD and is answered; request 2
# then fails while decoding (a complete object followed by a stray byte), before
# anything is evaluated. Its reply must carry its own error, not request 1's
# raise.
with socket.create_connection((host, port), 2.0) as s:
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    s.sendall(sync(chars('(raise "OLD")')))
    first = read_frame(s)
    if first[:1] != b'\x80' or (b'OLD' not in first and b'domain' not in first):
        raise SystemExit(f"raise-scope test: request 1 was not its raise: {first!r}")
    s.sendall(sync(bytes([101, 0, 0])))
    second = read_frame(s)
    if second[:1] != b'\x80' or b'trailing bytes' not in second or b'OLD' in second:
        raise SystemExit(f"raise-scope test: request 2 got the wrong error: {second!r}")
    s.sendall(sync(chars('(+ 1 2)')))
    third = read_frame(s)
    if third != bytes([0xf9]) + struct.pack("<q", 3):
        raise SystemExit(f"raise-scope test: connection unusable afterwards: {third!r}")
PY

echo "checking request text with a NUL byte is refused..."
python3 - "$HOST" "$SERVERPORT" <<'PY'
import socket
import struct
import sys

host, port = sys.argv[1], int(sys.argv[2])

def read_frame(sock):
    hdr = b''
    while len(hdr) < 8:
        chunk = sock.recv(8 - len(hdr))
        if not chunk:
            raise SystemExit("NUL request test: server closed the connection")
        hdr += chunk
    size = struct.unpack("<I", hdr[4:])[0] - 8
    body = b''
    while len(body) < size:
        chunk = sock.recv(size - len(body))
        if not chunk:
            raise SystemExit("NUL request test: truncated response")
        body += chunk
    return body

def chars(text):
    return bytes([10, 0]) + struct.pack("<I", len(text)) + text

def frame(msgtype, body):
    return struct.pack("<BBBBI", 1, msgtype, 0, 0, 8 + len(body)) + body

with socket.create_connection((host, port), 2.0) as s:
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    # Text cut at the NUL would have been a valid `(+ 1 2)`: it is refused, not
    # answered with the prefix's value, and the connection stays usable.
    s.sendall(frame(1, chars(b"(+ 1 2)\x00(+ 5 5)")))
    r = read_frame(s)
    if r[:1] != b'\x80' or b'NUL' not in r:
        raise SystemExit(f"NUL request test: sync text was not refused: {r!r}")
    s.sendall(frame(1, chars(b"\x00")))
    r = read_frame(s)
    if r[:1] != b'\x80':
        raise SystemExit(f"NUL request test: a lone NUL was not refused: {r!r}")
    # Async has no reply; the prefix `(set nulprobe 1)` must not have run.
    s.sendall(frame(0, chars(b"(set nulprobe 1)\x00(+ 5 5)")))
    s.sendall(frame(1, chars(b"nulprobe")))
    r = read_frame(s)
    if r[:1] != b'\x80':
        raise SystemExit(f"NUL request test: the prefix of an async text ran: {r!r}")
    s.sendall(frame(1, chars(b"(+ 1 2)")))
    r = read_frame(s)
    if r != bytes([0xf9]) + struct.pack("<q", 3):
        raise SystemExit(f"NUL request test: connection unusable afterwards: {r!r}")
print("NUL request checks ok")
PY

echo "checking unknown Q message type handling..."
python3 - "$HOST" "$SERVERPORT" <<'PY'
import socket
import struct
import sys

host, port = sys.argv[1], int(sys.argv[2])

def recv_closed(sock):
    try:
        return sock.recv(1) == b''
    except ConnectionResetError:
        return True

with socket.create_connection((host, port), 1.0) as s:
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    # Q identity is a valid body; only the message type is invalid.
    s.sendall(struct.pack("<BBBBI", 1, 9, 0, 0, 10) + bytes([101, 0]))
    if not recv_closed(s):
        raise SystemExit("unknown message type was executed or answered")

with socket.create_connection((host, port), 1.0) as s:
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    # A header-only frame must reject the unknown message type before treating
    # the empty body as an identity request.
    s.sendall(struct.pack("<BBBBI", 1, 9, 0, 0, 8))
    if not recv_closed(s):
        raise SystemExit("empty unknown message type was answered")

with socket.create_connection((host, port), 1.0) as s:
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    # RESPONSE frames belong only on outbound q_conn_attach handles. A client
    # connected to the server listener must not be allowed to continue after
    # sending one.
    s.sendall(struct.pack("<BBBBI", 1, 2, 0, 0, 10) + bytes([101, 0]))
    if not recv_closed(s):
        raise SystemExit("inbound response frame was accepted")
PY

echo "checking a reply over the outbound cap is answered with an error..."
python3 - "$HOST" "$SERVERPORT" <<'PY'
import socket
import struct
import sys

host, port = sys.argv[1], int(sys.argv[2])
CAP = 256 * 1024 * 1024        # Q_MAX_BODY: the largest frame the server sends
OVERHEAD = 14                  # 8-byte header, type, attribute, 4-byte length

def recv_exact(sock, size):
    chunks = bytearray()
    while len(chunks) < size:
        part = sock.recv(min(size - len(chunks), 1 << 20))
        if not part:
            raise SystemExit("big reply test: server closed the connection")
        chunks.extend(part)
    return bytes(chunks)

def chars(text):
    return bytes([10, 0]) + struct.pack("<I", len(text)) + text

def sync(sock, text):
    body = chars(text)
    sock.sendall(struct.pack("<BBBBI", 1, 1, 0, 0, 8 + len(body)) + body)
    header = recv_exact(sock, 8)
    return header, recv_exact(sock, struct.unpack_from("<I", header, 4)[0] - 8)

def take(n):
    return b'(take "x" %d)' % n

with socket.create_connection((host, port), 5.0) as s:
    s.settimeout(120.0)
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    # A frame of exactly the cap is sent whole ...
    header, body = sync(s, take(CAP - OVERHEAD))
    if struct.unpack_from("<I", header, 4)[0] != CAP or body[:1] != b'\x0a':
        raise SystemExit(f"big reply test: a frame at the cap was not sent: {header.hex()}")
    # ... one byte more is an error for that request, not a dropped connection.
    header, body = sync(s, take(CAP - OVERHEAD + 1))
    if body[:1] != b'\x80' or b'limit' not in body:
        raise SystemExit(f"big reply test: no limit error for a reply over the cap: {body[:64]!r}")
    # A reply well over the cap, which the socket cannot take at once: the case
    # that used to close the connection half way through the frame.
    header, body = sync(s, b"(til 40000000)")
    if body[:1] != b'\x80' or b'limit' not in body:
        raise SystemExit(f"big reply test: no limit error for a 320 MB reply: {body[:64]!r}")
    # The connection is still usable.
    header, body = sync(s, b"(+ 1 2)")
    if body != bytes([0xf9]) + struct.pack("<q", 3):
        raise SystemExit(f"big reply test: connection unusable afterwards: {body!r}")
print("big reply checks ok")
PY

echo "checking multi-chunk Q frame decoding..."
python3 - "$HOST" "$SERVERPORT" <<'PY'
import socket
import struct
import sys

host, port = sys.argv[1], int(sys.argv[2])
count = 40_000
values = list(range(count))
request = bytes([6, 0]) + struct.pack("<I", count) + struct.pack(
    f"<{count}i", *values
)

def recv_exact(sock, size):
    chunks = bytearray()
    while len(chunks) < size:
        part = sock.recv(size - len(chunks))
        if not part:
            raise SystemExit("multi-chunk test: server closed early")
        chunks.extend(part)
    return bytes(chunks)

with socket.create_connection((host, port), 1.0) as s:
    s.sendall(bytes([3, 0]))
    if recv_exact(s, 1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    s.sendall(struct.pack("<BBBBI", 1, 1, 0, 0, len(request) + 8))
    s.sendall(request)
    header = recv_exact(s, 8)
    if header[:4] != bytes([1, 2, 0, 0]):
        raise SystemExit(f"multi-chunk test: unexpected response header {header.hex()}")
    body = recv_exact(s, struct.unpack_from("<I", header, 4)[0] - 8)
    if body != request:
        raise SystemExit("multi-chunk test: vector changed during round-trip")
PY

if [[ -r "/proc/${PIDS[0]}/status" ]]; then
  echo "checking partial large-frame memory use..."
  python3 - "$HOST" "$SERVERPORT" "${PIDS[0]}" <<'PY'
import socket
import struct
import sys
import time

host, port, pid = sys.argv[1], int(sys.argv[2]), sys.argv[3]
status_path = f"/proc/{pid}/status"

def vm_size_kib():
    with open(status_path, encoding="ascii") as f:
        for line in f:
            if line.startswith("VmSize:"):
                return int(line.split()[1])
    raise RuntimeError("VmSize missing from server status")

before = vm_size_kib()
with socket.create_connection((host, port), 1.0) as s:
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    # Advertise a 128 MiB body, then hold the connection without sending it.
    total_size = 128 * 1024 * 1024
    s.sendall(struct.pack("<BBBBI", 1, 1, 0, 0, total_size))
    time.sleep(0.25)
    delta_kib = vm_size_kib() - before
    if delta_kib > 32 * 1024:
        raise SystemExit(
            f"partial-frame test: server reserved {delta_kib} KiB before body arrived"
        )

print(f"partial-frame memory check ok ({delta_kib} KiB growth)")
PY
fi

# ---- Leg 1b: the read-only allow-list (.q.readonly), no q needed
# A WAL is open on a private server (its own working directory, so the journal
# base is a relative path); the rfl file counts journal chunks with
# .log.validate. Needs the core's auto-journal scope, or every sync request is
# refused once a journal is open.
if grep -q RAY_IPC_HAS_SET_AUTO_JOURNAL_EVAL "${CORE_SRC:-/nonexistent}/core/ipc.h" 2>/dev/null; then
  echo "running read-only allow-list tests (WAL open) ..."
  ROPORT="$(free_port)"
  mkdir -p "$WORK/readonly"
  DRIVER_ABS="$(cd "$(dirname "$DRIVER")" && pwd)/$(basename "$DRIVER")"
  (cd "$WORK/readonly" && exec "$DRIVER_ABS" --serve "$ROPORT" 2>"$WORK/readonly.err") &
  ROPID=$!
  PIDS+=("$ROPID")
  wait_for_port "$HOST" "$ROPORT" || { echo "read-only server did not come up" >&2; exit 1; }
  "$DRIVER" --host "$HOST" --port "$ROPORT" "$RFL_DIR"/wal/*.rfl
  # Request text with a NUL byte is refused before it reaches the WAL: nothing
  # is appended, so a replay cannot run what the live request did not. The
  # server is still on the log the rfl file opened ("ro.log", in its cwd).
  echo "checking NUL request text is not journaled ..."
  python3 - "$HOST" "$ROPORT" "$WORK/readonly/ro.log" <<'PY'
import os
import socket
import struct
import sys

host, port, log = sys.argv[1], int(sys.argv[2]), sys.argv[3]

def read_frame(sock):
    hdr = sock.recv(8, socket.MSG_WAITALL)
    return sock.recv(struct.unpack("<I", hdr[4:])[0] - 8, socket.MSG_WAITALL)

def chars(text):
    return bytes([10, 0]) + struct.pack("<I", len(text)) + text

def sync(sock, text):
    body = chars(text)
    sock.sendall(struct.pack("<BBBBI", 1, 1, 0, 0, 8 + len(body)) + body)
    return read_frame(sock)

with socket.create_connection((host, port), 2.0) as s:
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    before = os.path.getsize(log)
    r = sync(s, b"(set nulj 1)\x00(+ 5 5)")
    if r[:1] != b'\x80':
        raise SystemExit(f"NUL journal test: text was not refused: {r!r}")
    if os.path.getsize(log) != before:
        raise SystemExit("NUL journal test: the refused request was journaled")
    sync(s, b"(set nulj 2)")  # control: a whole request does grow the log
    if os.path.getsize(log) <= before:
        raise SystemExit("NUL journal test: control request was not journaled")
print("NUL journal checks ok")
PY
  kill "$ROPID" 2>/dev/null || true
  wait "$ROPID" 2>/dev/null || true
else
  echo "SKIP: core has no ray_ipc_set_auto_journal_eval - skipping read-only allow-list tests"
fi

# ---- Leg 1c: the opt-in query log (.q.querylog), no q needed
# A private server: the core's ring and the switch are process-wide, so the
# file starts from an empty ring and a default (off) listener.
echo "running query log opt-in tests ..."
QLPORT="$(free_port)"
"$DRIVER" --serve "$QLPORT" 2>"$WORK/querylog.err" &
QLPID=$!
PIDS+=("$QLPID")
wait_for_port "$HOST" "$QLPORT" || { echo "query log server did not come up" >&2; exit 1; }
"$DRIVER" --poll --host "$HOST" --port "$QLPORT" "$RFL_DIR"/querylog/0[12]_*.rfl
kill "$QLPID" 2>/dev/null || true
wait "$QLPID" 2>/dev/null || true

# A restricted listener refuses source text; the refusal is a row too. Both
# switches are restricted builtins, so the driver turns them on at start.
QLRPORT="$(free_port)"
DRIVER_QUERYLOG=1 "$DRIVER" --serve-restricted "$QLRPORT" 2>"$WORK/querylog-restricted.err" &
QLRPID=$!
PIDS+=("$QLRPID")
wait_for_port "$HOST" "$QLRPORT" || { echo "restricted query log server did not come up" >&2; exit 1; }
"$DRIVER" --host "$HOST" --port "$QLRPORT" "$RFL_DIR"/querylog/03_*.rfl
kill "$QLRPID" 2>/dev/null || true
wait "$QLRPID" 2>/dev/null || true

# ---- A failed async frame is logged with its handle, code and message, and a
# source string refused on a restricted listener also with the escaped head of
# the text (`text=`), so the two failures can be told apart under one prefix. Frames are sent raw, so this
# runs without a q binary.
echo "checking the async error log line..."
ASYNCRPORT="$(free_port)"
"$DRIVER" --serve-restricted "$ASYNCRPORT" 2>"$WORK/async-refused.err" &
PIDS+=("$!")
ASYNCHPORT="$(free_port)"
"$DRIVER" --serve "$ASYNCHPORT" 2>"$WORK/async-hook.err" &
PIDS+=("$!")
ASYNCSPORT="$(free_port)"
"$DRIVER" --serve "$ASYNCSPORT" 2>"$WORK/async-stale.err" &
PIDS+=("$!")
wait_for_port "$HOST" "$ASYNCRPORT" || { echo "restricted listener did not come up" >&2; exit 1; }
wait_for_port "$HOST" "$ASYNCHPORT" || { echo "hook listener did not come up" >&2; exit 1; }
wait_for_port "$HOST" "$ASYNCSPORT" || { echo "listener did not come up" >&2; exit 1; }
python3 - "$HOST" "$ASYNCRPORT" "$ASYNCHPORT" "$ASYNCSPORT" <<'PY'
import socket
import struct
import sys

host, rport, hport, sport = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])

def chars(text):
    text = text if isinstance(text, bytes) else text.encode()
    return bytes([10, 0]) + struct.pack("<I", len(text)) + text

def frame(msgtype, body):
    return struct.pack("<BBBBI", 1, msgtype, 0, 0, 8 + len(body)) + body

def read_frame(sock):
    hdr = b''
    while len(hdr) < 8:
        chunk = sock.recv(8 - len(hdr))
        if not chunk:
            raise SystemExit("async-log test: server closed the connection")
        hdr += chunk
    left = struct.unpack("<I", hdr[4:])[0] - 8
    while left > 0:
        chunk = sock.recv(left)
        if not chunk:
            raise SystemExit("async-log test: truncated response")
        left -= len(chunk)

def connect(port):
    s = socket.create_connection((host, port), 2.0)
    s.sendall(bytes([3, 0]))
    if s.recv(1) != bytes([3]):
        raise SystemExit("bad Q handshake response")
    return s

# Restricted listener: a long string with a newline, a control byte, a quote
# and a high byte. Frames are handled in order, so the sync reply that follows
# means the async one has been logged.
with connect(rport) as s:
    s.sendall(frame(0, chars(b'(+ 1 2)\n\x01"\xff' + b"x" * 200)))
    s.sendall(frame(1, chars("1")))
    read_frame(s)

# Unrestricted listener with a raising hook: an error, but no source text.
with connect(hport) as s:
    s.sendall(frame(1, chars('(.q.on \'async (fn [r] (raise "boom")))')))
    read_frame(s)
    s.sendall(frame(0, chars("(+ 1 2)")))
    s.sendall(frame(1, chars("1")))
    read_frame(s)

# Async frames that fail without a raise of their own, after a request that
# did raise: the log must not repeat that request's raise text. One is not
# evaluated at all (a body that does not decode), one is a type error.
with connect(sport) as s:
    s.sendall(frame(1, chars('(try (raise "FIRST-ONLY") (fn [e] 1))')))
    read_frame(s)
    s.sendall(frame(0, bytes([101, 0, 0])))
    s.sendall(frame(0, chars('(+ 1 "x")')))
    s.sendall(frame(1, chars("1")))
    read_frame(s)
PY
refused="$(grep '^q: async' "$WORK/async-refused.err" || true)"
if ! grep -Eq '^q: async message raised an error \(handle=[0-9]+ code=access msg="source text disabled on restricted q connection" text="\(\+ 1 2\)\\n\\x01\\"\\xffx{53}"\)$' <<<"$refused"; then
  echo "async refusal log line missing or malformed: $refused" >&2; exit 1
fi
hooked="$(grep '^q: async' "$WORK/async-hook.err" || true)"
HOOKMSG='[^"]*'   # a core without ray_raise_render does not keep the raised text
grep -q ray_raise_render "${CORE_SRC:-/nonexistent}/lang/eval.h" 2>/dev/null && HOOKMSG='[^"]*boom[^"]*'
if ! grep -Eq "^q: async message raised an error \\(handle=[0-9]+ code=[a-z]+ msg=\"$HOOKMSG\"\\)\$" <<<"$hooked"; then
  echo "async hook error log line missing or malformed: $hooked" >&2; exit 1
fi
stale="$(grep '^q: async' "$WORK/async-stale.err" || true)"
if [[ "$(wc -l <<<"$stale")" -ne 2 ]] || grep -q FIRST-ONLY <<<"$stale"; then
  echo "async error log line repeats an earlier request's raise: $stale" >&2; exit 1
fi
echo "async error log lines ok"

# ---- Leg 2: real-q interop against Rayforce server
find_q
if [[ -n "$QBIN" ]]; then
  RAISE_API=1
  EVAL_H="$(dirname "$0")/tmp/rayforce-c/src/lang/eval.h"
  if [[ -f "$EVAL_H" ]] && ! grep -q ray_raise_render "$EVAL_H"; then RAISE_API=0; fi
  echo "real-q interop: driving the server from $QBIN ..."
  QSCRIPT="$WORK/interop.q"   # q's loader requires a .q suffix
  # Drive Rayforce server (which evaluates the payloads as Rayfall) from real Q
  # and compare each Q-decoded reply against the native q value
  cat > "$QSCRIPT" <<'QEOF'
port:"I"$getenv`RFPORT
h:hopen `$":127.0.0.1:",string port
names:();oks:()
T:{[nm;b] names,:enlist nm; oks,:enlist b}
/ scalars + vectors
T["i64 atom";    3~h"(+ 1 2)"]
T["i64 expr";    42~h"(* 6 7)"]
T["i64 vec";     (0 1 2 3 4)~h"(til 5)"]
T["i64 vec expr";(10 11 12)~h"(+ 10 (til 3))"]
T["bool atom";   1b~h"true"]
T["bool vec";    101b~h"[true false true]"]
T["short atom";  42h~h"42h"]
T["int atom";    42i~h"42i"]
T["byte atom";   0x07~h"0x07"]
T["short vec";   (1 2 3h)~h"[1h 2h 3h]"]
T["int vec";     (10 20i)~h"[10i 20i]"]
T["float atom";  3.14~h"3.14"]
T["float vec";   (1 2.5 3f)~h"[1.0 2.5 3.0]"]
/ symbols, chars, strings
T["sym atom";    `abc~h"'abc"]
T["sym vec";     (`a`b`c)~h"['a 'b 'c]"]
T["char atom";   "x"~h"\"x\""]
T["string";      "hello"~h"\"hello\""]
T["string col";  (enlist "a";"bb";"ccc")~h"(as 'STR [\"a\" \"bb\" \"ccc\"])"]
/ temporal
T["date";        2024.01.15~h"2024.01.15"]
T["time";        09:30:00.000~h"09:30:00.000"]
T["timestamp";   2024.01.15D09:30:00.000000000~h"2024.01.15D09:30:00.000000000"]
/ explicit reply-local temporal kinds: values keep their engine type internally,
/ while the wrapper chooses the q wire kind for this reply only
T["datetime atom kind"; -15h~type h"(.q.as_kind 'datetime 2026.07.10D09:30:00.123000000)"]
T["datetime atom value"; 2026.07.10T09:30:00.123~h"(.q.as_kind 'datetime 2026.07.10D09:30:00.123000000)"]
T["datetime negative"; 1999.12.31D23:59:59.999000000~`timestamp$h"(.q.as_kind 'datetime 1999.12.31D23:59:59.999000000)"]
T["datetime vector kind"; 15h~type h"(.q.as_kind 'datetime [2000.01.01D00:00:00.000000000 2026.07.10D09:30:00.123000000])"]
T["datetime null kind"; -15h~type h"(.q.as_kind 'datetime 0Np)"]
T["datetime null value"; null h"(.q.as_kind 'datetime 0Np)"]
zmax:h"(.q.as_kind 'datetime (as 'timestamp 9223372036853000000))"
zmin:h"(.q.as_kind 'datetime (as 'timestamp -9223372036853000000))"
T["datetime max kind"; -15h~type zmax]
T["datetime max roundtrip"; (`timestamp$9223372036853000000)~`timestamp$zmax]
T["datetime min kind"; -15h~type zmin]
T["datetime min roundtrip"; (`timestamp$-9223372036853000000)~`timestamp$zmin]
T["month atom kind"; -13h~type h"(.q.as_kind 'month 2024.02.01)"]
T["month atom value"; 2024.02m~h"(.q.as_kind 'month 2024.02.01)"]
T["month null"; (-13h=type h"(.q.as_kind 'month 0Nd)")&null h"(.q.as_kind 'month 0Nd)"]
T["minute atom kind"; -17h~type h"(.q.as_kind 'minute 09:30:00.000)"]
T["minute atom value"; 09:30~h"(.q.as_kind 'minute 09:30:00.000)"]
T["minute null"; (-17h=type h"(.q.as_kind 'minute 0Nt)")&null h"(.q.as_kind 'minute 0Nt)"]
T["second atom kind"; -18h~type h"(.q.as_kind 'second 09:30:15.000)"]
T["second atom value"; 09:30:15~h"(.q.as_kind 'second 09:30:15.000)"]
T["second null"; (-18h=type h"(.q.as_kind 'second 0Nt)")&null h"(.q.as_kind 'second 0Nt)"]
T["datetime sub-ms refused"; @[h;"(.q.as_kind 'datetime 2026.07.10D09:30:00.123000001)";{(x like "type: *")&0<count x ss "millisecond-representable"}]]
T["non-month date refused"; @[h;"(.q.as_kind 'month 2024.02.02)";{(x like "type: *")&0<count x ss "first day"}]]
T["fractional minute refused"; @[h;"(.q.as_kind 'minute 09:30:01.000)";{(x like "type: *")&0<count x ss "whole in-range minute"}]]
T["fractional second refused"; @[h;"(.q.as_kind 'second 09:30:15.001)";{(x like "type: *")&0<count x ss "whole in-range second"}]]
kt:h"(.q.with_kinds (dict ['z 'm 'u 'v] ['datetime 'month 'minute 'second]) (table [z m u v] (list [2000.01.01D00:00:00.000000000 2026.07.10D09:30:00.123000000] [1999.12.01 2024.02.01] [09:30:00.000 10:45:00.000] [09:30:15.000 23:59:59.000])))"
T["table kind schema"; "zmuv"~exec t from meta kt]
T["table datetime values"; (2000.01.01T00:00:00.000;2026.07.10T09:30:00.123)~kt`z]
T["table month values"; 1999.12 2024.02m~kt`m]
up:h"(list 'upd 'trade (.q.with_kinds (dict ['z] ['datetime]) (table [z] (list [2000.01.01D00:00:00.000000000]))))"
T["nested table wrapper"; -15h~type first (last up)`z]
md:h"(.q.with_kinds (dict ['z] ['datetime]) (dict ['a 'b] (list (table [z] (list [2000.01.01D00:00:00.000000000])) (table [z] (list [2026.07.10D09:30:00.123000000])))))"
T["dict of tables wrapper"; (-15h=type first (md`a)`z)&-15h=type first (md`b)`z]
plain:h"(list 'datetime 2000.01.01D00:00:00.000000000)"
T["ordinary list unchanged"; -12h~type last plain]
kd:h"(table [z m u v] (list [2000.01.01D00:00:00.000000000] [2024.02.01] [09:30:00.000] [09:30:15.000]))"
T["default kinds unchanged"; "pdtt"~exec t from meta kd]
T["wrong schema type refused"; @[h;"(.q.with_kinds (dict ['z] ['month]) (table [z] (list [1 2])))";{(x like "type: *")&0<count x ss "incompatible engine type"}]]
T["schema error names row"; @[h;"(.q.with_kinds (dict ['m] ['month]) (table [m] (list [2024.02.01 2024.02.02])))";{(x like "type: *")&0<count x ss "m row 1"}]]
T["unknown schema column refused"; @[h;"(.q.with_kinds (dict ['missing] ['datetime]) (table [z] (list [2000.01.01D00:00:00.000000000])))";{(x like "type: *")&0<count x ss "missing was not found"}]]
hm:h"(.q.with_kinds (dict ['z 'm] ['datetime 'month]) (dict ['a 'b] (list (table [z] (list [2000.01.01D00:00:00.000000000])) (table [m] (list [2024.02.01])))))"
T["heterogeneous schema intersection"; (-15h=type first (hm`a)`z)&-13h=type first (hm`b)`m]
/ guid (atom child-block path + vector path)
T["guid atom";   ("G"$"d49f18a4-1969-49e8-9b8a-6bb9a4832eea")~h"(as 'guid \"d49f18a4-1969-49e8-9b8a-6bb9a4832eea\")"]
T["guid vec";    (enlist "G"$"d49f18a4-1969-49e8-9b8a-6bb9a4832eea")~h"(as 'GUID (list \"d49f18a4-1969-49e8-9b8a-6bb9a4832eea\"))"]
/ table
T["table";       ([] a:1 2 3; b:`x`y`z)~h"(table [a b] (list [1 2 3] ['x 'y 'z]))"]
T["define table count"; 1~h"(do (set qTableCount (fn [t] (list (count t) (type t)))) 1)"]
T["char table column";  (2;`TABLE)~h(`qTableCount;([] a:1 2; b:"xy"))]
T["string table column";(2;`TABLE)~h(`qTableCount;([] a:1 2; b:("x";"yy")))]
/ dict
T["dict";        (`a`b!1 2)~h"(dict ['a 'b] [1 2])"]
/ typed nulls
T["null i64";    0N~h"0Nl"]
T["null i32";    0Ni~h"0Ni"]
T["null f64";    0n~h"0Nf"]
T["null sym";    (`)~h"(as 'sym \"\")"]
/ Engine errors reach q as "category: message". A user raise reaches it as
/ the raised text alone, matching kdb+. A core without ray_raise_render
/ (before v3) cannot recover that text, so there the category is the contract.
RA:not"0"=first getenv`RAISE_API
T["raise text";      $[RA;"custom failure"~@[h;"(raise \"custom failure\")";{x}];@[h;"(raise \"custom failure\")";{x like "domain*"}]]]
T["raise symbol";    $[RA;"TIME"~@[h;"(raise 'TIME)";{x}];@[h;"(raise 'TIME)";{x like "domain*"}]]]
T["name text";       @[h;"(undefined_fn 1)";{(x like "name: *")&0<count x ss "undefined_fn"}]]
T["builtin text";    @[h;"(+ 1 \"a\")";{x like "type: *"}]]
/ core v3.5.0 gives a parse error a message; before it the category arrives alone
T["no message";      @[h;"(+ 1 2";{(x~"parse")|x like "parse: ?*"}]]
r:h"(do (set boom (fn [x] (raise \"custom failure\"))) 1)"
T["raise via call";  $[RA;"custom failure"~@[h;(`boom;::);{x}];@[h;(`boom;::);{x like "domain*"}]]]
/ a result with no q value (a lambda): the whole text arrives, not its first 7 characters
T["encode failure text"; @[h;"(fn [m] m)";{(x like "type: *")&0<count x ss "cannot"}]]
/ an empty or blank request is the identity (::), kdb's ping/flush
T["empty request";   (::)~h""]
T["blank request";   (::)~h"  "]
T["still evaluates"; 3~h"(+ 1 2)"]
/ server-side parse error comes back as a Q error frame
T["parse err";   @[h;"(+ 1 2";{x like "*parse*"}]]
hclose h
bad:names where not oks
if[count bad; -2 "real-q interop FAILED: ",", " sv bad; exit 1]
-1 "real-q interop ok (",(string count names)," assertions)"
exit 0
QEOF
  RAISE_API="$RAISE_API" RFPORT="$SERVERPORT" QHOME="${QHOME:-$(q_home_for "$QBIN")}" "$QBIN" "$QSCRIPT" -q < /dev/null
else
  echo "SKIP: no q binary found (set Q_BINARY) — skipping real-q interop + client tests"
  exit 0
fi

# ---- Restricted q listener: source is refused and expression lists use the
# core's restricted evaluator, while harmless calls still work.
echo "real-q restricted listener..."
RESTRICTEDPORT="$(free_port)"
"$DRIVER" --serve-restricted "$RESTRICTEDPORT" 2>"$WORK/restricted-listener.err" &
RESTRICTEDPID=$!
PIDS+=("$RESTRICTEDPID")
wait_for_port "$HOST" "$RESTRICTEDPORT" || { echo "restricted listener did not come up" >&2; exit 1; }
cat > "$WORK/restricted.q" <<'QEOF'
port:"I"$getenv`RFPORT
h:hopen `$":127.0.0.1:",string port
names:();oks:()
T:{[nm;b] names,:enlist nm; oks,:enlist b}
T["source text refused"; @[h;"(+ 1 2)";{x like "access*"}]]
T["safe list call allowed"; 3~h(`count;1 2 3)]
T["restricted builtin refused"; @[h;(`set;`remote;1);{x like "access*"}]]
T["unregistered target refused"; @[h;(`nosuchhandler;1);{x like "name*"}]]
hclose h
bad:names where not oks
if[count bad; -2 "restricted listener FAILED: ",", " sv bad; exit 1]
-1 "restricted listener ok (",(string count names)," assertions)"
exit 0
QEOF
RFPORT="$RESTRICTEDPORT" QHOME="${QHOME:-$(q_home_for "$QBIN")}" "$QBIN" "$WORK/restricted.q" -q < /dev/null
kill "$RESTRICTEDPID" 2>/dev/null || true
wait "$RESTRICTEDPID" 2>/dev/null || true

# ---- Leg 2b: q-wire frames are journaled like native ones when a WAL is open
# core/ipc.c logs every inbound native SYNC frame before evaluating it; the q
# listener has to do the same or a Rayfall service fed over -q journals nothing.
# Process A opens a managed journal and takes q frames; process B is a fresh
# runtime that replays the log, so the state it rebuilds is what a restart sees.
echo "real-q WAL: journaling inbound q frames, replaying in a fresh runtime ..."
WALBASE="$WORK/wal/node"
HASSCOPE=0
grep -q RAY_IPC_HAS_SET_AUTO_JOURNAL_EVAL "${CORE_SRC:-/nonexistent}/core/ipc.h" 2>/dev/null && HASSCOPE=1
mkdir -p "$WORK/wal"
if [ "$HASSCOPE" != "1" ]; then
  # A core without ray_ipc_set_auto_journal_eval cannot give the evaluation
  # the auto-journal scope, so with a journal open every sync request must be
  # refused before it is appended or evaluated.
  WALPORT="$(free_port)"
  "$DRIVER" --serve "$WALPORT" 2>"$WORK/wal_a.err" &
  WALPID=$!
  PIDS+=("$WALPID")
  wait_for_port "$HOST" "$WALPORT" || { echo "WAL server did not come up" >&2; exit 1; }
  cat > "$WORK/wal_n.q" <<'QEOF'
port:"I"$getenv`RFPORT
base:getenv`WALBASE
h:hopen `$":127.0.0.1:",string port
names:();oks:()
T:{[nm;b] names,:enlist nm; oks,:enlist b}
/ every sync request is refused while the journal is open, so the log file
/ itself is what shows nothing was appended
sz:{hcount `$":",base,".log"}
r:h"(.log.open 'sync \"",base,"\")"
s0:sz[]
r:@[h;"(set n 1)";{x}]
T["refused without the scope API"; r like "domain*"]
T["refused request not journaled"; s0=sz[]]
r:hclose h
bad:names where not oks
if[count bad; -2 "q WAL (no scope API) FAILED: ",", " sv bad; exit 1]
-1 "q WAL refused without scope API ok (",(string count names)," assertions)"
exit 0
QEOF
  RFPORT="$WALPORT" WALBASE="$WALBASE" QHOME="${QHOME:-$(q_home_for "$QBIN")}" "$QBIN" "$WORK/wal_n.q" -q < /dev/null
  kill "$WALPID" 2>/dev/null || true
  wait "$WALPID" 2>/dev/null || true
else
WALPORT="$(free_port)"
"$DRIVER" --serve "$WALPORT" 2>"$WORK/wal_a.err" &
WALPID=$!
PIDS+=("$WALPID")
wait_for_port "$HOST" "$WALPORT" || { echo "WAL server A did not come up" >&2; exit 1; }
cat > "$WORK/wal_a.q" <<'QEOF'
port:"I"$getenv`RFPORT
base:getenv`WALBASE
scope:getenv`HASSCOPE
h:hopen `$":127.0.0.1:",string port
names:();oks:()
T:{[nm;b] names,:enlist nm; oks,:enlist b}
chunks:{first h"(.log.validate \"",base,".log\")"}
/ `a` and `as` are also globals/builtins on the server: they must stay literal
r:h"(set tags (list))"
r:h"(set a 99)"
r:h"(do (set upd (fn [m] (set tags (concat tags (list m))))) 1)"
r:h"(.log.open 'sync \"",base,"\")"
c0:chunks[]            / counts itself: a sync frame is journaled before it runs
r:h(`upd;(`a;1i;"s"))
c1:chunks[]
T["sync frame journaled";    c1=c0+2]
neg[h](`upd;(`qasync;2i)); r:h"1"
c2:chunks[]
T["async frame not journaled (core rule)"; c2=c1+2]  / the h"1" and chunks[] syncs
r:h(`upd;(`b;`a;3))
/ a LIST argument is data on both paths, even when its head names a callable
r:h(`upd;(`in;1 2))
r:h(`upd;(`sum;1 2))
T["live state";   ((`a;1i;"s");(`qasync;2i);(`b;`a;3);(`in;1 2);(`sum;1 2))~h"tags"]
T["journal grew"; chunks[]>c2]
/ a frame the journal could not replay (native payload above the 256 MiB the
/ core's replay accepts) is refused before anything is written or evaluated:
/ a LIST [symbol; byte vector of 256 MiB - 17] is a q body of exactly 256 MiB
c3:chunks[]
r:@[h;(`upd;268435439#0x00);{x}]
T["oversize frame refused";  r like "limit*"]
T["oversize not journaled";  chunks[]=c3+1]
T["oversize not evaluated";  5=count h"tags"]
/ the core refuses .log.write inside an auto-journaled eval (the frame is
/ already in the log); the q path must run its eval in the same scope
r:h"(do (set n 0) (set bump (fn [] (set n (+ n 1)))) 1)"
r:@[h;"(do (.log.write (list 'bump)) (bump) (bump))";{x}]
T["nested .log.write refused"; $[scope~"1"; r like "domain*"; 1b]]
T["nested .log.write: no effect"; $[scope~"1"; 0~h"n"; 1b]]
r:hclose h
bad:names where not oks
if[count bad; -2 "q WAL (journal) FAILED: ",", " sv bad; exit 1]
-1 "q WAL journal ok (",(string count names)," assertions)"
exit 0
QEOF
RFPORT="$WALPORT" WALBASE="$WALBASE" HASSCOPE="$HASSCOPE" QHOME="${QHOME:-$(q_home_for "$QBIN")}" "$QBIN" "$WORK/wal_a.q" -q < /dev/null
kill "$WALPID" 2>/dev/null || true
wait "$WALPID" 2>/dev/null || true

WALPORT2="$(free_port)"
"$DRIVER" --serve "$WALPORT2" 2>"$WORK/wal_b.err" &
WALPID2=$!
PIDS+=("$WALPID2")
wait_for_port "$HOST" "$WALPORT2" || { echo "WAL server B did not come up" >&2; exit 1; }
cat > "$WORK/wal_b.q" <<'QEOF'
port:"I"$getenv`RFPORT
base:getenv`WALBASE
scope:getenv`HASSCOPE
h:hopen `$":127.0.0.1:",string port
names:();oks:()
T:{[nm;b] names,:enlist nm; oks,:enlist b}
r:h"(set tags (list))"
r:h"(set a 1234)"          / different value: replay must not resolve the symbols
r:h"(do (set n 0) (set bump (fn [] (set n (+ n 1)))) 1)"
r:h"(do (set upd (fn [m] (set tags (concat tags (list m))))) 1)"
n:h"(.log.replay \"",base,".log\")"
T["replayed chunks"; n>=2]
T["replay: nested-write frame left no effect"; $[scope~"1"; 0~h"n"; 1b]]
T["sync frames rebuilt (async not journaled)"; ((`a;1i;"s");(`b;`a;3);(`in;1 2);(`sum;1 2))~h"tags"]
r:hclose h
bad:names where not oks
if[count bad; -2 "q WAL (replay) FAILED: ",", " sv bad; exit 1]
-1 "q WAL replay ok (",(string count names)," assertions)"
exit 0
QEOF
RFPORT="$WALPORT2" WALBASE="$WALBASE" HASSCOPE="$HASSCOPE" QHOME="${QHOME:-$(q_home_for "$QBIN")}" "$QBIN" "$WORK/wal_b.q" -q < /dev/null
kill "$WALPID2" 2>/dev/null || true
wait "$WALPID2" 2>/dev/null || true
fi

# ---- Leg 2b': a sync hook and the WAL together
# A sync hook replaces the default evaluation, so a journaled request that ran
# through a hook must replay through it too. With a hook installed the request
# is journaled as (.q.dispatch_sync (quote <request>)), which applies whatever
# hook is installed at replay time, or evaluates by default when there is none.
# Each case compares a live process against fresh processes that replay its log.
if [ "$HASSCOPE" = "1" ]; then
echo "real-q WAL + hooks: live vs fresh-process replay ..."
WHDIR="$WORK/walhook"; mkdir -p "$WHDIR"
WH_PIDS=()
wh_start() { # wh_start NAME -> sets WH_PORT_<NAME>
  local port; port="$(free_port)"
  "$DRIVER" --serve "$port" 2>"$WHDIR/$1.err" &
  WH_PIDS+=("$!"); PIDS+=("$!")
  wait_for_port "$HOST" "$port" || { echo "WAL+hook server $1 did not come up" >&2; exit 1; }
  eval "WH_PORT_$1=$port"
}
for nm in A1 B1 A2 B2 C2; do wh_start "$nm"; done
cat > "$WHDIR/walhook.q" <<'QEOF'
op:{hopen `$":127.0.0.1:",getenv x}
names:();oks:()
T:{[nm;b] names,:enlist nm; oks,:enlist b}
/ -- 1. a hook that REPLACES evaluation, installed after the journal opened
base1:getenv`WH_BASE1
a:op`WH_PORT_A1
r:a"(set n 0)"
r:a"(.log.open 'sync \"",base1,"\")"
r:a"(.q.on 'sync (fn [r] (set n (+ n 1))))"
r:a"1"; r:a"1"; r:a"1"
neg[a]"(.q.on 'sync 0)"          / async: not journaled, not hooked
T["live: the hook answered each request"; 3~a"n"]
hclose a
b:op`WH_PORT_B1
r:b"(set n 0)"
r:b"(.log.replay \"",base1,".log\")"
neg[b]"(.q.on 'sync 0)"
T["replay: the hooked requests ran the hook"; 3~b"n"]
hclose b
/ -- 2. the hook is installed before the journal opens and before the replay
base2:getenv`WH_BASE2
hk:"(do (set seen (list)) (set n 0) (.q.on 'sync (fn [r] (do (set seen (concat seen (list r))) (if (== (type r) 'str) (eval (parse r)) r)))) 1)"
a:op`WH_PORT_A2
r:a hk
r:a"(.log.open 'sync \"",base2,"\")"
r:a"(set n (+ n 1))"
r:a"(set n (+ n 10))"
r:a(`ev;1 2)
na:a"n"                          / a sync read is journaled and hooked too
s1:a"seen"
T["live: hook saw every request"; 6=count s1]
T["live: state"; 11~na]
hclose a
rc:"(.log.replay \"",base2,".log\")"
b:op`WH_PORT_B2
r:b hk
r:b rc
sb:b"seen"
T["replay with the hook: it saw the same requests"; sb~(enlist rc),(1_ s1),enlist"seen"]
T["replay with the hook: same state"; 11~b"n"]
hclose b
c:op`WH_PORT_C2
r:c"(do (set seen (list)) (set n 0) 1)"
r:c rc
T["replay without the hook: evaluated by default"; 11~c"n"]
T["replay without the hook: it was never called"; 0=count c"seen"]
hclose c
bad:names where not oks
if[count bad; -2 "q WAL + hooks FAILED: ",", " sv bad; exit 1]
-1 "q WAL + hooks ok (",(string count names)," assertions)"
exit 0
QEOF
WH_PORT_A1="$WH_PORT_A1" WH_PORT_B1="$WH_PORT_B1" WH_PORT_A2="$WH_PORT_A2" WH_PORT_B2="$WH_PORT_B2" WH_PORT_C2="$WH_PORT_C2" \
  WH_BASE1="$WHDIR/one" WH_BASE2="$WHDIR/two" \
  QHOME="${QHOME:-$(q_home_for "$QBIN")}" "$QBIN" "$WHDIR/walhook.q" -q < /dev/null
for p in "${WH_PIDS[@]}"; do kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
fi

# ---- Leg 2b'': the read-only allow-list against a real q client
# 200 polls of a declared read must leave the log's size unchanged, every other
# request is journaled as before, and a mutation hidden under a declared head is
# lost on replay (the embedder's promise, documented). The same polls without
# the allow-list are measured first, for the before/after of the change.
if [ "$HASSCOPE" = "1" ]; then
echo "real-q read-only allow-list: journal size with and without .q.readonly ..."
RODIR="$WORK/roq"; mkdir -p "$RODIR"
ROQ_PIDS=()
for nm in A B; do
  port="$(free_port)"
  "$DRIVER" --serve "$port" 2>"$RODIR/$nm.err" &
  ROQ_PIDS+=("$!"); PIDS+=("$!")
  wait_for_port "$HOST" "$port" || { echo "read-only server $nm did not come up" >&2; exit 1; }
  eval "ROQ_PORT_$nm=$port"
done
cat > "$RODIR/roq.q" <<'QEOF'
base:getenv`RO_BASE
names:();oks:()
T:{[nm;b] names,:enlist nm; oks,:enlist b}
sz:{hcount `$":",base,".log"}
a:hopen `$":127.0.0.1:",getenv`RO_PORT_A
r:a"(do (set n 0) (set get_seq (fn [x] n)) (set bump (fn [x] (set n (+ n 1)))) 1)"
r:a"(.log.open 'sync \"",base,"\")"
polls:{do[200; a(`get_seq;0)]}
s0:sz[]; polls[]; s1:sz[]
-1 "before: 200 get_seq polls grew the journal ",string[s1-s0]," bytes (",string[s0]," -> ",string[s1],")";
T["without the list every poll is journaled"; s1>s0]
r:a"(.q.readonly ['get_seq 'app.status])"
T["the list reads back"; (`get_seq`app.status)~a"(.q.readonly)"]
s2:sz[]
polls[]
r:a`get_seq`n                        / an all-symbol call vector
r:a"(get_seq 0)"
r:a"(get_seq 0) ; a comment"
s3:sz[]
-1 "after:  200 get_seq polls grew the journal ",string[s3-s2]," bytes (",string[s2]," -> ",string[s3],")";
T["declared reads leave the journal untouched (call list, symbol vector, string)"; s3=s2]
r:a(`bump;0)
T["other requests are still journaled"; sz[]>s3]
s4:sz[]
r:a"(get_seq 0) (get_seq 0)"         / two forms: not one read, journaled
T["a string with a second form is journaled"; sz[]>s4]
s4:sz[]
r:a"(get_seq (bump 0))"              / documented: a nested mutation under a listed head is not journaled
T["nested mutation under a listed head: not journaled"; sz[]=s4]
T["live state"; 2~a"n"]
r:a"(.q.readonly ['get_seq])"; r:a"(.q.readonly (take 'sym 0))"
s5:sz[]; r:a(`get_seq;0)
T["cleared: journaled again"; sz[]>s5]
hclose a
b:hopen `$":127.0.0.1:",getenv`RO_PORT_B
r:b"(do (set n 0) (set get_seq (fn [x] n)) (set bump (fn [x] (set n (+ n 1)))) 1)"
n:b"(.log.replay \"",base,".log\")"
T["replay: the journaled bump ran, the unjournaled nested one did not"; 1~b"n"]
hclose b
bad:names where not oks
if[count bad; -2 "q read-only allow-list FAILED: ",", " sv bad; exit 1]
-1 "q read-only allow-list ok (",(string count names)," assertions)"
exit 0
QEOF
RO_PORT_A="$ROQ_PORT_A" RO_PORT_B="$ROQ_PORT_B" RO_BASE="$RODIR/ro" \
  QHOME="${QHOME:-$(q_home_for "$QBIN")}" "$QBIN" "$RODIR/roq.q" -q < /dev/null
for p in "${ROQ_PIDS[@]}"; do kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
fi

# ---- Leg 2c: inbound connections -- .q.handle, .q.post, .q.on hooks
# A kdb-compatible pub/sub server on the embedded runtime: a sync hook answers
# `(.net.sub;5)` (a reserved-looking name arriving as the head symbol of a q
# list, which the default eval could not call), records the subscriber's handle,
# and another client makes the server push `(`upd;data)` async frames back
# with .q.post. A dedicated server keeps the hooks away from the other legs.
echo "real-q hooks: .q.handle / .q.post / .q.on on inbound connections ..."
HKPORT="$(free_port)"
"$DRIVER" --serve "$HKPORT" 2>"$WORK/hooks.err" &
HKPID=$!
PIDS+=("$HKPID")
wait_for_port "$HOST" "$HKPORT" || { echo "hooks server did not come up" >&2; exit 1; }
cat > "$WORK/hooks.q" <<'QEOF'
port:"I"$getenv`RFPORT
h:hopen `$":127.0.0.1:",string port
h2:hopen `$":127.0.0.1:",string port
names:();oks:()
T:{[nm;b] names,:enlist nm; oks,:enlist b}
got:()
upd:{got,::enlist x}
r:h"(do (set subs (list)) (set closed (list)) (set seen (list)) (.q.on 'sync (fn [r] (if (== (type r) 'str) (eval (parse r)) (if (== (first r) '.net.sub) (do (set subs (concat subs (list (.q.handle)))) 5) r)))) (.q.on 'async (fn [r] (set seen (concat seen (list (list r (.q.handle))))))) (.q.on 'close (fn [x] (set closed (concat closed (list (list x (.q.handle))))))) 1)"
T["reserved name reaches sync hook"; 5~h(`.net.sub;5)]
sh:h"(first subs)"
T["handle is the inbound conn"; (sh~h"(.q.handle)")]
T["hook value is the reply"; (`foo;`a`b!1 2)~h(`foo;`a`b!1 2)]
T["string reaches hook unparsed"; 7~h"(+ 3 4)"]
r:h2"(.q.post (first subs) (list 'upd (dict ['a 'b] [1 2])))"
T["post returns null"; (::)~r]
r:h"1"
T["pushed async arrives"; got~enlist `a`b!1 2]
neg[h](`ping;3); r:h"1"
T["async hook sees request + handle"; (enlist((`ping;3);sh))~h2"seen"]
T["post to bad handle"; @[h2;"(.q.post 99999 1)";{x like "handle*"}]]
hclose h
system"sleep 0.3"
T["close hook fired once"; (enlist(sh;sh))~h2"closed"]
r:h2"(.q.on 'sync (fn [r] (if (== r \"boom\") (raise \"hook failed\") (eval (parse r)))))"
/ the raised text needs a core with ray_raise_render; before it the category alone arrives
RA:not"0"=first getenv`RAISE_API
T["hook error reaches client"; $[RA;"hook failed"~@[h2;"boom";{x}];@[h2;"boom";{x like "domain*"}]]]
r:h2"(do (.q.on 'sync 0) (.q.on 'async 0) (.q.on 'close 0) 1)"
T["hook cleared"; 3~h2"(+ 1 2)"]
hclose h2
bad:names where not oks
if[count bad; -2 "q hooks FAILED: ",", " sv bad; exit 1]
-1 "q hooks ok (",(string count names)," assertions)"
exit 0
QEOF
RAISE_API="$RAISE_API" RFPORT="$HKPORT" QHOME="${QHOME:-$(q_home_for "$QBIN")}" "$QBIN" "$WORK/hooks.q" -q < /dev/null
kill "$HKPID" 2>/dev/null || true
wait "$HKPID" 2>/dev/null || true

# ---- Leg 3: client tests against real Q server
export QHOME="${QHOME:-$(q_home_for "$QBIN")}"
export QLIC="${QLIC:-$QHOME}"
PORT="${PORT:-$(free_port)}"
AUTHPORT="${AUTHPORT:-$(free_port)}"
USERFILE="$WORK/users.txt"
printf '%s:%s\n' "$Q_USER" "$Q_PASS" > "$USERFILE"

# Start a q server
start_q() {
  local fd="$1" port="$2"; shift 2
  local fifo; fifo="$WORK/fifo.$port"; mkfifo "$fifo"
  "$QBIN" -p "$port" "$@" <"$fifo" >/dev/null 2>&1 &
  PIDS+=("$!")
  eval "exec $fd>\"$fifo\""   # keep the write end open -> q's stdin stays open
  FDS+=("$fd")
}

start_q 9 "$PORT"                     # open server
start_q 8 "$AUTHPORT" -u "$USERFILE"  # auth server (07_auth.rfl)

for p in "$PORT" "$AUTHPORT"; do
  wait_for_port "$HOST" "$p" || { echo "q server on $HOST:$p did not come up" >&2; exit 1; }
done

CLIENT_RFL=()
while IFS= read -r f; do CLIENT_RFL+=("$f"); done < <(rfl_files "$RFL_DIR/client")
echo "q servers up: open=$HOST:$PORT auth=$HOST:$AUTHPORT; running client tests..."
"$DRIVER" \
  --host "$HOST" --port "$PORT" \
  --authport "$AUTHPORT" --user "$Q_USER" --pass "$Q_PASS" \
  "${CLIENT_RFL[@]}"

echo "running q_decode_cols selftest against q..."
"$DRIVER" --cols-selftest "$HOST" "$PORT"

# ---- Leg 4: the same client tests with connections on an event loop, plus
# the push tests that only exist in that mode. Re-running client/ is the point:
# the poll path must be a drop-in for every request/response case, not just a
# new feature bolted next to it.
echo "running client + push tests with --poll ..."
"$DRIVER" --poll \
  --host "$HOST" --port "$PORT" \
  --authport "$AUTHPORT" --user "$Q_USER" --pass "$Q_PASS" \
  "${CLIENT_RFL[@]}" "$RFL_DIR"/push/0[1-3]_*.rfl

echo "running restricted attached-connection tests..."
"$DRIVER" --poll --restricted \
  --host "$HOST" --port "$PORT" \
  --authport "$AUTHPORT" --user "$Q_USER" --pass "$Q_PASS" \
  "$RFL_DIR"/push/04_restricted.rfl "$RFL_DIR"/push/05_trusted.rfl
