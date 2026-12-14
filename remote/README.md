# Remote workspace prototype

This branch contains a remote-execution prototype wired into 3code's Nim tool dispatcher when the remote environment variables are configured.

## Run the NAS agent (Linux)

Install .NET 10 on the NAS, then from this directory:

```sh
export THREECODE_AGENT_TOKEN="$(openssl rand -hex 32)"
# Shell is disabled unless explicitly enabled for a trusted deployment.
export THREECODE_ALLOW_SHELL=false
export THREECODE_WORKSPACE=/path/to/your/checkout
# Direct WS listener. For WSS, keep this internal and terminate TLS at Nginx.
dotnet run --project ThreeCode.RemoteAgent --urls http://0.0.0.0:5000
```

The agent exposes WebSocket `/agent` over either WS or WSS, depending on how it is deployed, and authenticates exclusively with an `Authorization: Bearer ...` header; query tokens are rejected. For a direct trusted-network connection use `ws://`; for encrypted remote access use `wss://`, typically by terminating TLS at Nginx and proxying to the agent's internal WS listener. Requests are capped at 1 MiB and file/tool responses at 4 MiB. Workspace-relative `read`, `write`, `patch`, `delete`, and multi-file `apply_patch` reject symlink/reparse-point traversal. Mutations acquire cross-process lock files in `THREECODE_LOCK_DIRECTORY` (all agent instances that share a workspace must share this directory), and request ids are persisted in `THREECODE_MUTATION_STORE`, scoped by a SHA-256 digest of the client bearer token, so duplicate mutation ids survive agent restarts for the configured TTL.

Shell is disabled by default. Setting `THREECODE_ALLOW_SHELL=true` is necessary but not sufficient: commands must also exactly match `THREECODE_SHELL_ALLOWLIST_JSON` (a JSON array of exact command strings) or have a valid one-shot approval in `THREECODE_SHELL_APPROVALS`. Run the agent under a dedicated low-privilege account and OS/container isolation. `write`, `patch`, and `apply_patch` return unified-style diffs; multi-file `apply_patch` validates all operations while holding every target lock before committing changes and attempts rollback if a commit step fails. Set `THREECODE_AUDIT_LOG=/path/audit.log` for metadata-only audit records; tokens and file contents are not logged. Requests are JSON `{ "id": "...", "tool": "shell|read|write|patch|delete|apply_patch", "args": {...} }`; responses contain the same `id`, `ok`, and either `result` or `error`.

## Integration smoke test

With the service running, set the URL and the same token in a second shell:

```sh
# Direct WS:
export THREECODE_AGENT_URL=ws://127.0.0.1:5000/agent
export THREECODE_AGENT_TOKEN=...
dotnet run --project ThreeCode.RemoteAgent.Tests

# Or WSS through Nginx:
# export THREECODE_AGENT_URL=wss://nas.example.com/agent
```

The smoke test checks write/read consistency, patching, multi-file add/update/delete, diff output, ranged reads, shell rejection/allowlisting, unsupported tools, path traversal, symlink rejection, and duplicate mutation request ids. Cross-process locking, restart persistence, and token-isolated deduplication require the multi-instance/restart checks described below; a single smoke-test invocation does not prove those properties.

## Avalonia client

```sh
dotnet run --project ThreeCode.Client
```

This manual client accepts both `ws://` and `wss://`, sends the bearer token in the WebSocket Authorization header, supports `shell`, `read`, `write`, `patch`, and raw `json <tool> <args-json>` requests (including `apply_patch`), and renders returned diffs. The Nim 3code action dispatcher separately routes model-generated `bash`, `read`, `write`, `patch`, and V4A `apply_patch` calls through the remote backend when configured.

## Security / limitations

For `ws://`, restrict access to a trusted LAN/VPN because the bearer token and traffic are not transport-encrypted. For Internet or untrusted-network access, use `wss://`. Use a dedicated low-privilege account, limit the workspace, and keep the lock directory and mutation store on storage shared by every agent instance that serves the same workspace. The service has metadata audit logging, request/response size limits, persistent client-scoped mutation request-id deduplication, cross-process file locks, shell allowlisting/one-shot approvals, and diff-returning mutations; it does not provide reconnect/replay recovery for an interrupted client connection. Configure the 3code process with:

```sh
# Direct trusted-network WS:
export THREECODE_REMOTE_URL=ws://nas.lan:5000/agent
export THREECODE_REMOTE_TOKEN=...

# Or WSS exposed by Nginx:
# export THREECODE_REMOTE_URL=wss://nas.example.com/agent
```

The remote URL may be either `ws://` or `wss://`. Because `ws` 0.6.0 does not expose custom client handshake headers, `src/threecode/remote.nim` performs the WebSocket HTTP upgrade itself and sets the Bearer Authorization header; it does not place credentials in the URL. The RemoteAgent rejects query-token authentication.

### Nginx WSS example

Run RemoteAgent internally on WS, for example `http://127.0.0.1:5000`, then terminate TLS at Nginx:

```nginx
location /agent {
    proxy_pass http://127.0.0.1:5000;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_set_header Authorization $http_authorization;
    proxy_read_timeout 300s;
    proxy_send_timeout 300s;
}
```

Configure the Nginx server block with your normal TLS certificate and expose it as `wss://nas.example.com/agent`. The `Authorization` header must be forwarded unchanged.
