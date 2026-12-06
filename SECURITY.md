# Security policy

## Supported versions

Only the latest release of `rayforce-q` gets security fixes. A fix ships as a new
release; older versions are not patched.

## Reporting a vulnerability

Report it privately through GitHub:
<https://github.com/RayforceDB/rayforce-q/security/advisories/new>

Please do not open a public issue or pull request for it, and do not post it in the chat.

In scope is anything a peer can do to a process over the q wire: memory unsafety in the
decoder or the server, and a restricted connection doing what it should be refused.

Include the version (or commit), the core version it was built against, the platform, and
the smallest input or script that shows the problem. A maintainer answers in the advisory
thread, and the reporter is credited in the advisory and the changelog unless they ask
not to be.

A problem in the RayforceDB core itself belongs to <https://github.com/RayforceDB/rayforce>.
