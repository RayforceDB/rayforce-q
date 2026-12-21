# Build targets for rayforce-q
#
#   make test       # build the rayfall test driver and run the .rfl suite
#   make recheck    # re-run the suite against an already-built core
#   make rayforce   # build a rayforce binary with the Q IPC client+server in
#   make check-binary  # run the checks on ./rayforce (after `make rayforce`)
#   make lint       # clang-format the sources
#   make check-core-ref   # RAYFORCE_REF takes a branch, a tag and a commit hash
#   make release VERSION=X.Y.Z   # open the pull request into dev that sets the version
#   make ship       # open the dev -> master pull request; its merge releases
#
#   RAYFORCE_LOCAL_PATH=/path/to/core make test   # use a local core checkout
#
# Variables:
#   RAYFORCE_GITHUB      core git URL (default: public repo)
#   RAYFORCE_REF         branch, tag or full commit hash (40 hex digits) to
#                        check out (optional; default: the core's default branch);
#                        a hash needs a server that serves commits by hash
#   RAYFORCE_LOCAL_PATH  rsync this checkout instead of cloning
#   RAY_VERSION          version `(.sys.build)` reports. Default: RAYFORCE_REF
#                        when it is a vX.Y.Z tag, else the newest vX.Y.Z tag of
#                        the core's repository (what the core's own Makefile
#                        picks in a full clone); 0.0.0 if no tag can be read

UNAME_S := $(shell uname -s)
ROOT    := $(shell pwd)
CORE    := $(ROOT)/test/tmp/rayforce-c

RAYFORCE_GITHUB ?= https://github.com/RayforceDB/rayforce.git
RAYFORCE_REF ?=
RAYFORCE_LOCAL_PATH ?=

CC ?= cc
CFLAGS  = -std=c17 -O2 -fPIC -I$(ROOT) -I$(CORE)/include -I$(CORE)/src \
          -Wno-unused-function
ifeq ($(UNAME_S),Linux)
  DEAD_STRIP = -Wl,--gc-sections
  LIBS = -lm -lpthread
else
  DEAD_STRIP = -Wl,-dead_strip
  LIBS = -lm
endif

# The test driver links the reusable client (q.c), the reusable server
# (q_server.c), and the shipped `.q.*` verb glue (embed/rayforce_q.c)
DRIVER_SRCS = q.c q_server.c embed/rayforce_q.c test/driver.c

FMT_SRCS = q.c q.h q_server.c q_server.h embed/rayforce_q.c test/driver.c test/connect_errno.c

pull_core:
	@rm -rf $(CORE)
	@mkdir -p $(ROOT)/test/tmp
	@if [ -n "$(RAYFORCE_LOCAL_PATH)" ]; then \
		echo "📂 Copying rayforce core from $(RAYFORCE_LOCAL_PATH)..."; \
		rsync -a --exclude='.git' --exclude='tmp' --exclude='build*' \
			--exclude='*.o' --exclude='*.so' --exclude='*.a' --exclude='*.dylib' \
			"$(RAYFORCE_LOCAL_PATH)/" "$(CORE)/"; \
	else \
		echo "⬇️  Cloning rayforce core from $(RAYFORCE_GITHUB)..."; \
		if printf '%s' "$(RAYFORCE_REF)" | grep -Eq '^([0-9a-f]{40}|[0-9a-f]{64})$$'; then \
			git init -q "$(CORE)" && \
			git -C "$(CORE)" fetch -q --depth 1 $(RAYFORCE_GITHUB) "$(RAYFORCE_REF)" && \
			git -C "$(CORE)" checkout -q FETCH_HEAD; \
		else \
			git clone $(if $(RAYFORCE_REF),--branch $(RAYFORCE_REF)) \
				--depth 1 $(RAYFORCE_GITHUB) "$(CORE)"; \
		fi; \
	fi

# RAYFORCE_REF must reach a branch, a tag and a commit hash (needs network)
check-core-ref:
	@./test/core_ref.sh

.PHONY: check-core-ref

# Discard the unused codec so this test only needs core headers.
.PHONY: check-connect
check-connect:
	@mkdir -p test/tmp
	@$(CC) $(CFLAGS) -ffunction-sections -fdata-sections $(DEAD_STRIP) \
		-o test/tmp/connect_errno test/connect_errno.c
	@./test/tmp/connect_errno

test: pull_core
	@$(MAKE) check-connect
	@echo "🔨 Building librayforce.a..."
	@$(MAKE) -C $(CORE) lib
	@echo "🔧 Building test/driver (client + --serve)..."
	@$(CC) $(CFLAGS) -o test/driver $(DRIVER_SRCS) $(CORE)/librayforce.a $(LIBS)
	@CORE_SRC=$(CORE)/src ./test/run.sh ./test/driver test/rfl

# Re-run the suite against an already-built core (fast; no clone/rebuild).
# Requires a prior `make test`. Used by the pre-commit hook.
recheck:
	@test -f $(CORE)/librayforce.a || { echo "no core build — run 'make test' first" >&2; exit 1; }
	@test ! -d $(CORE)/src/q || { echo "core was used by 'make rayforce' — run 'make clean && make test'" >&2; exit 1; }
	@$(MAKE) check-connect
	@$(CC) $(CFLAGS) -o test/driver $(DRIVER_SRCS) $(CORE)/librayforce.a $(LIBS)
	@CORE_SRC=$(CORE)/src ./test/run.sh ./test/driver test/rfl

# Build a rayforce binary with the Q IPC client AND the Q-protocol server compiled in.
rayforce: pull_core
	@echo "🔧 Embedding Q IPC into the rayforce binary..."
	@mkdir -p $(CORE)/src/q
	@cp q.c q.h q_server.c q_server.h embed/rayforce_q.c $(CORE)/src/q/
	@sed -e 's@ray_runtime_t\* rt = ray_runtime_create(argc, argv);@& extern void q_env_register(void); extern int q_serve_active(void); if (rt) q_env_register();@' \
	     -e 's@        else if (strcmp(argv\[i\], "--") == 0)@        else if (strcmp(argv[i], "-q") == 0 || strcmp(argv[i], "--q-serve") == 0) { if (i + 1 < argc) i++; } &@' \
	     -e 's@rc != 0 && !interactive && port > 0@rc != 0 \&\& !interactive \&\& (port > 0 || q_serve_active())@' \
	     -e 's@!interactive && !(port > 0)@!interactive \&\& !(port > 0 || q_serve_active())@' \
	     -e 's@server_only = poll && port > 0@server_only = poll \&\& (port > 0 || q_serve_active())@' \
	     -e 's@} else if (poll && port > 0) {@} else if (poll \&\& (port > 0 || q_serve_active())) {@' \
	     -e 's@rc != 0 && !interactive && serve)@rc != 0 \&\& !interactive \&\& (serve || q_serve_active()))@' \
	     -e 's@!interactive && !serve)@!interactive \&\& !(serve || q_serve_active()))@' \
	     -e 's@server_only = poll && serve @server_only = poll \&\& (serve || q_serve_active()) @' \
	     -e 's@} else if (poll && serve) {@} else if (poll \&\& (serve || q_serve_active())) {@' \
	     -e 's@set plain auth password\\n@set q/native IPC password\\n@' \
	     -e 's@set restricted auth password\\n@set restricted q/native IPC password\\n  -q, --q-serve [HOST:]PORT  serve Rayfall over the q wire (loopback unless HOST given)\\n@' \
	     -e 's@if (poll) ray_runtime_set_poll(poll);@if (poll) { ray_runtime_set_poll(poll); extern int64_t q_serve_from_args(ray_poll_t*, int, char**); if (q_serve_from_args(poll, argc, argv) < 0) { rc = 2; goto done; } }@' \
		$(CORE)/src/app/main.c > $(CORE)/src/app/main.c.q && \
		mv $(CORE)/src/app/main.c.q $(CORE)/src/app/main.c
	@# Core <= 3.5 gates on `port > 0`, core >= 3.6 on a `serve` flag. A core has
	@# exactly one of the two forms, so exactly 4 sites must be patched either way.
	@n="$$(grep -c 'q_serve_active())' $(CORE)/src/app/main.c)"; \
	test "$$n" -eq 4 || \
		{ echo "main.c: the -q keep-alive patch hit $$n sites, expected 4 (the 'port > 0' or the 'serve' form); this core's src/app/main.c needs new sed anchors" >&2; exit 1; }
	@ver='$(RAY_VERSION)'; ref='$(RAYFORCE_REF)'; \
	if [ -z "$$ver" ] && [ -z "$(RAYFORCE_LOCAL_PATH)" ] && printf '%s' "$$ref" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$$'; then \
		ver=$${ref#v}; \
	fi; \
	if [ -z "$$ver" ]; then \
		ver=$$(git ls-remote --tags --refs "$(or $(RAYFORCE_LOCAL_PATH),$(RAYFORCE_GITHUB))" 'v[0-9]*.[0-9]*.[0-9]*' 2>/dev/null | \
			sed 's@.*refs/tags/v@@' | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$$' | \
			sort -t. -k1,1n -k2,2n -k3,3n | tail -n 1); \
	fi; \
	[ -n "$$ver" ] || echo "warning: no core version tag readable, the binary will report 0.0.0" >&2; \
	$(MAKE) -C $(CORE) release $${ver:+RAY_VERSION=$$ver}
	@cp $(CORE)/rayforce ./rayforce
	@if [ "$(UNAME_S)" = "Darwin" ]; then codesign --force --sign - ./rayforce >/dev/null 2>&1 || true; fi
	@echo './rayforce is ready'

check-binary:
	@./test/binary.sh ./rayforce

lint:
	clang-format -i $(addprefix ./,$(FMT_SRCS))

clean:
	@rm -rf test/tmp test/driver rayforce *.o

# Step 1 of a release: open the pull request into dev that sets VERSION=X.Y.Z.
release:
	@./scripts/release-pr.sh "$(VERSION)"

# Step 2, once dev carries the version: open the dev -> master pull request.
# Its merge builds the binary, tags the commit and creates the GitHub release.
ship:
	@git fetch --quiet origin dev
	@v="$$(git show origin/dev:VERSION)"; \
	if git ls-remote --exit-code --tags origin "refs/tags/$$v" > /dev/null; then \
	  echo "dev is at $$v, which is released; run 'make release VERSION=...' and merge its pull request first" >&2; exit 1; \
	fi; \
	gh pr create --base master --head dev --title "$$v" \
	  --body "Releases $$v: the merge builds the q-enabled binary, tags the commit and creates the GitHub release from the changelog section. Merge with a merge commit, not a squash."

.PHONY: pull_core core_lib driver test recheck rayforce check-binary lint hooks clean release ship
