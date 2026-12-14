using System.Diagnostics;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Collections.Concurrent;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();
var token = Environment.GetEnvironmentVariable("THREECODE_AGENT_TOKEN");
var root = Path.GetFullPath(Environment.GetEnvironmentVariable("THREECODE_WORKSPACE") ?? Environment.CurrentDirectory);
var audit = Environment.GetEnvironmentVariable("THREECODE_AUDIT_LOG");
var allowShell = string.Equals(Environment.GetEnvironmentVariable("THREECODE_ALLOW_SHELL"), "true", StringComparison.OrdinalIgnoreCase);
const int MutationCacheLimit = 10_000;
var mutationTtl = TimeSpan.FromMinutes(15);
var auditLock = new object();
var lockDirectory = Path.GetFullPath(Environment.GetEnvironmentVariable("THREECODE_LOCK_DIRECTORY") ?? Path.Combine(root, ".threecode-agent-locks"));
var mutationStore = Path.GetFullPath(Environment.GetEnvironmentVariable("THREECODE_MUTATION_STORE") ?? Path.Combine(root, ".threecode-agent-mutations.json"));
var mutationScope = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(token ?? "")));
var approvalStore = Path.GetFullPath(Environment.GetEnvironmentVariable("THREECODE_SHELL_APPROVALS") ?? Path.Combine(root, ".threecode-shell-approvals.json"));
if (string.IsNullOrWhiteSpace(token)) throw new InvalidOperationException("Set THREECODE_AGENT_TOKEN to a long random secret.");
void Audit(string id, string tool, string path, string status, long elapsedMs) {
    if (string.IsNullOrWhiteSpace(audit)) return;
    try {
        static string Field(string value) => (value ?? "").Replace("\r", " ").Replace("\n", " ").Replace("\t", " ");
        var line = $"{DateTimeOffset.UtcNow:O} id={Field(id)} tool={Field(tool)} path={Field(path)} status={Field(status)} elapsedMs={elapsedMs}{Environment.NewLine}";
        lock (auditLock) File.AppendAllText(audit, line);
    } catch { /* audit failure must not change the tool result */ }
}
app.UseWebSockets();
app.MapGet("/health", () => Results.Ok(new { status = "ok" }));
app.Map("/agent", async context => {
    if (!context.WebSockets.IsWebSocketRequest) { context.Response.StatusCode = 400; return; }
    var headerToken = context.Request.Headers["Authorization"].ToString();
    var queryToken = context.Request.Query["token"].ToString();
    if (!string.Equals(headerToken, "Bearer " + token, StringComparison.Ordinal)) { context.Response.StatusCode = 401; return; }
    if (!string.IsNullOrEmpty(queryToken)) { context.Response.StatusCode = 400; return; }
    using var ws = await context.WebSockets.AcceptWebSocketAsync();
    var buffer = new byte[64 * 1024];
    while (ws.State == WebSocketState.Open) {
        using var ms = new MemoryStream(); WebSocketReceiveResult frame;
        do { frame = await ws.ReceiveAsync(buffer, context.RequestAborted); if (frame.MessageType == WebSocketMessageType.Close) { await ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "", CancellationToken.None); return; } ms.Write(buffer, 0, frame.Count); if (ms.Length > 1024 * 1024) throw new InvalidDataException("Request exceeds 1 MiB."); } while (!frame.EndOfMessage);
        JsonDocument request;
        try { request = JsonDocument.Parse(ms.ToArray()); } catch { await Send(ws, new { id = "", ok = false, error = "Invalid JSON" }, context.RequestAborted); continue; }
        using (request) {
            var doc = request.RootElement; var id = Get(doc, "id"); var tool = Get(doc, "tool"); var args = doc.TryGetProperty("args", out var a) ? a : default;
            if (string.IsNullOrWhiteSpace(id)) { await Send(ws, new { id = "", ok = false, error = "A non-empty request id is required" }, context.RequestAborted); continue; }
            var mutation = tool is "write" or "patch" or "delete" or "apply_patch";
            if (mutation && tool == "apply_patch") {
                try { ValidatePatch(root, args); }
                catch (Exception ex) { await Send(ws, new { id, ok = false, error = ex.Message }, context.RequestAborted); continue; }
            }
            if (mutation) {
                var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                var scopedId = mutationScope + ":" + id;
                try {
                    await WithStoreLock(mutationStore, () => {
                        var entries = LoadStore(mutationStore);
                        PruneStore(entries, now - (long)mutationTtl.TotalMilliseconds);
                        if (entries.ContainsKey(scopedId)) throw new InvalidOperationException("Duplicate mutation request id rejected");
                        if (entries.Count >= MutationCacheLimit) throw new InvalidOperationException("Mutation request cache is full; retry later");
                        entries[scopedId] = now; SaveStore(mutationStore, entries);
                    }, context.RequestAborted);
                } catch (Exception ex) { await Send(ws, new { id, ok = false, error = ex.Message }, context.RequestAborted); continue; }
            }
            var started = Stopwatch.GetTimestamp();
            try {
                object result;
                if (mutation) {
                    var targets = tool == "apply_patch" ? GetPatchPaths(root, args) : new[] { SafePath(root, Get(args, "path")) };
                    result = await ExecuteWithFileLocks(tool, args, root, allowShell, approvalStore, id, lockDirectory, targets, context.RequestAborted);
                } else result = await Execute(tool, args, root, allowShell, approvalStore, mutationScope, id, context.RequestAborted);
                await Send(ws, new { id, ok = true, result }, context.RequestAborted);
                Audit(id, tool, Get(args, "path"), "ok", (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }
            catch (OperationCanceledException) {
                await Send(ws, new { id, ok = false, error = "Execution timed out or was cancelled" }, CancellationToken.None);
                Audit(id, tool, Get(args, "path"), "cancelled", (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }
            catch (Exception ex) {
                await Send(ws, new { id, ok = false, error = ex.Message }, context.RequestAborted);
                Audit(id, tool, Get(args, "path"), "error", (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }
        }
    }
});
app.Run();

static string Get(JsonElement e, string key) => e.ValueKind == JsonValueKind.Object && e.TryGetProperty(key, out var v) ? v.GetString() ?? "" : "";
static string SafePath(string root, string relative) {
    if (string.IsNullOrWhiteSpace(relative) || Path.IsPathRooted(relative)) throw new InvalidOperationException("A non-empty workspace-relative path is required.");
    var full = Path.GetFullPath(Path.Combine(root, relative));
    if (!full.StartsWith(root + Path.DirectorySeparatorChar, StringComparison.Ordinal) || full == root) throw new InvalidOperationException("Path escapes workspace.");
    // Reject symlinks/reparse points in every existing component. A lexical
    // prefix check alone lets a link inside the workspace escape it.
    var current = root;
    foreach (var part in Path.GetRelativePath(root, full).Split(Path.DirectorySeparatorChar, StringSplitOptions.RemoveEmptyEntries)) {
        current = Path.Combine(current, part);
        if (File.Exists(current) || Directory.Exists(current)) {
            var attrs = File.GetAttributes(current);
            if ((attrs & FileAttributes.ReparsePoint) != 0) throw new InvalidOperationException("Symlink/reparse paths are not allowed.");
        }
    }
    return full;
}
static string[] GetPatchPaths(string root, JsonElement args) {
    if (!args.TryGetProperty("ops", out var ops) || ops.ValueKind != JsonValueKind.Array) throw new InvalidOperationException("ops array is required");
    return ops.EnumerateArray().Select(op => SafePath(root, Get(op, "path"))).Distinct(OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal).ToArray();
}
static async Task<object> ExecuteWithFileLocks(string tool, JsonElement args, string root, bool allowShell, string approvalStore, string id, string lockDirectory, string[] paths, CancellationToken ct) {
    Directory.CreateDirectory(lockDirectory);
    var locks = new List<FileStream>();
    try {
        foreach (var path in paths.OrderBy(path => path, StringComparer.Ordinal)) {
            var name = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(path)));
            var lockPath = Path.Combine(lockDirectory, name + ".lock");
            while (true) {
                ct.ThrowIfCancellationRequested();
                try { locks.Add(new FileStream(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None)); break; }
                catch (IOException) { await Task.Delay(50, ct); }
            }
        }
        return await Execute(tool, args, root, allowShell, approvalStore, "", id, ct);
    } finally { foreach (var held in locks.AsEnumerable().Reverse()) held.Dispose(); }
}
static void ValidatePatch(string root, JsonElement args) {
    if (!args.TryGetProperty("ops", out var ops) || ops.ValueKind != JsonValueKind.Array || ops.GetArrayLength() == 0) throw new InvalidOperationException("non-empty ops array is required");
    var paths = new HashSet<string>(OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal);
    foreach (var op in ops.EnumerateArray()) {
        var path = SafePath(root, Get(op, "path"));
        if (!paths.Add(path)) throw new InvalidOperationException("Duplicate path in apply_patch: " + Get(op, "path"));
        var kind = Get(op, "kind");
        if (kind is not ("add" or "update" or "delete")) throw new InvalidOperationException("Unsupported apply_patch operation: " + kind);
        if (kind == "add" && (File.Exists(path) || Directory.Exists(path))) throw new InvalidOperationException("Add target already exists: " + Get(op, "path"));
        if (kind is "update" or "delete" && !File.Exists(path)) throw new InvalidOperationException("Target does not exist: " + Get(op, "path"));
        if (kind == "update" && (!op.TryGetProperty("edits", out var edits) || edits.ValueKind != JsonValueKind.Array || edits.GetArrayLength() == 0)) throw new InvalidOperationException("Update edits are required");
    }
}
static async Task WithStoreLock(string path, Action action, CancellationToken ct) {
    var lockPath = path + ".lock"; Directory.CreateDirectory(Path.GetDirectoryName(path)!);
    while (true) {
        ct.ThrowIfCancellationRequested();
        try { using var held = new FileStream(lockPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None); action(); return; }
        catch (IOException) { await Task.Delay(50, ct); }
    }
}
static async Task ApproveShell(string storePath, string scope, string id, string command, CancellationToken ct) {
    if (string.IsNullOrWhiteSpace(command)) throw new ArgumentException("command is required");
    // Production can use an exact-command allowlist for commands that are
    // continuously approved. Everything else requires a one-shot approval.
    var allowlistJson = Environment.GetEnvironmentVariable("THREECODE_SHELL_ALLOWLIST_JSON");
    if (!string.IsNullOrWhiteSpace(allowlistJson)) {
        try {
            var allowlist = JsonSerializer.Deserialize<string[]>(allowlistJson) ?? Array.Empty<string>();
            if (allowlist.Contains(command, StringComparer.Ordinal)) return;
        } catch (JsonException) { throw new InvalidOperationException("THREECODE_SHELL_ALLOWLIST_JSON must be a JSON array of exact command strings."); }
    }
    var hash = Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(scope + "\\n" + command)));
    var approved = false;
    await WithStoreLock(storePath, () => {
        var entries = LoadStore(storePath);
        if (entries.TryGetValue(hash, out var expiry) && expiry >= DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()) { entries.Remove(hash); SaveStore(storePath, entries); approved = true; }
    }, ct);
    if (!approved) throw new InvalidOperationException("Shell command is not allowlisted and has no valid one-shot approval.");
}
static Dictionary<string,long> LoadStore(string path) {
    try { return JsonSerializer.Deserialize<Dictionary<string,long>>(File.ReadAllText(path)) ?? new(); } catch { return new(); }
}
static void PruneStore(Dictionary<string,long> values, long cutoff) {
    foreach (var key in values.Where(pair => pair.Value < cutoff).Select(pair => pair.Key).ToArray()) values.Remove(key);
}
static void SaveStore(string path, Dictionary<string,long> values) {
    Directory.CreateDirectory(Path.GetDirectoryName(path)!);
    var temp = path + ".tmp";
    File.WriteAllText(temp, JsonSerializer.Serialize(values));
    File.Move(temp, path, true);
}
static string Diff(string before, string after, string path) {
    if (before == after) return "";
    static string[] Lines(string text) => text.Length == 0 ? Array.Empty<string>() : text.Replace("\r\n", "\n").Split('\n');
    var oldLines = Lines(before); var newLines = Lines(after);
    var prefix = 0; while (prefix < oldLines.Length && prefix < newLines.Length && oldLines[prefix] == newLines[prefix]) prefix++;
    var suffix = 0; while (suffix < oldLines.Length-prefix && suffix < newLines.Length-prefix && oldLines[^(suffix+1)] == newLines[^(suffix+1)]) suffix++;
    var oldChanged = oldLines.Length-prefix-suffix; var newChanged = newLines.Length-prefix-suffix;
    var contextBefore = Math.Min(3, prefix); var contextAfter = Math.Min(3, suffix);
    var oldStart = prefix-contextBefore; var newStart = prefix-contextBefore;
    var oldHunkCount = contextBefore+oldChanged+contextAfter; var newHunkCount = contextBefore+newChanged+contextAfter;
    var sb = new StringBuilder(); sb.AppendLine($"--- a/{path}"); sb.AppendLine($"+++ b/{path}");
    sb.AppendLine($"@@ -{oldStart+1},{oldHunkCount} +{newStart+1},{newHunkCount} @@");
    for (var i=oldStart;i<prefix;i++) sb.Append(' ').AppendLine(oldLines[i]);
    for (var i=prefix;i<prefix+oldChanged;i++) sb.Append('-').AppendLine(oldLines[i]);
    for (var i=prefix;i<prefix+newChanged;i++) sb.Append('+').AppendLine(newLines[i]);
    for (var i=0;i<contextAfter;i++) sb.Append(' ').AppendLine(oldLines[oldLines.Length-suffix+i]);
    return sb.ToString();
}
static void CheckSize(string path, long maxBytes) {
    if (File.Exists(path) && new FileInfo(path).Length > maxBytes) throw new InvalidOperationException("File exceeds the 4 MiB tool limit.");
}
static async Task<object> Execute(string tool, JsonElement args, string root, bool allowShell, string approvalStore, string scope, string id, CancellationToken ct) {
    var path = Get(args, "path");
    switch (tool) {
        case "read": { var p = SafePath(root, path); CheckSize(p, 4 * 1024 * 1024); var text = await File.ReadAllTextAsync(p, ct); var lines = text.Replace("\r\n", "\n").Split('\n'); var offset = args.TryGetProperty("offset", out var o) && o.TryGetInt32(out var oi) ? Math.Max(1, oi) : 1; var limit = args.TryGetProperty("limit", out var l) && l.TryGetInt32(out var li) ? Math.Max(0, li) : 0; var start = Math.Min(lines.Length, offset - 1); var count = limit > 0 ? Math.Min(limit, lines.Length - start) : lines.Length - start; return new { path, content = string.Join("\n", lines.Skip(start).Take(count)) }; }
        case "write": { var p = SafePath(root, path); var content = Get(args, "content"); if (Encoding.UTF8.GetByteCount(content) > 4 * 1024 * 1024) throw new InvalidOperationException("Content exceeds the 4 MiB tool limit."); var before = File.Exists(p) ? await File.ReadAllTextAsync(p, ct) : ""; Directory.CreateDirectory(Path.GetDirectoryName(p)!); await File.WriteAllTextAsync(p, content, ct); return new { path, bytes = new FileInfo(p).Length, diff = Diff(before, content, path) }; }
        case "patch": { var p = SafePath(root, path); CheckSize(p, 4 * 1024 * 1024); var before = await File.ReadAllTextAsync(p, ct); var content = before; if (!args.TryGetProperty("edits", out var edits) || edits.ValueKind != JsonValueKind.Array || edits.GetArrayLength() == 0) throw new InvalidOperationException("edits is required"); foreach (var edit in edits.EnumerateArray()) { var search = Get(edit, "search"); var replace = Get(edit, "replace"); if (search.Length == 0) throw new InvalidOperationException("empty search is not allowed"); var at = content.IndexOf(search, StringComparison.Ordinal); if (at < 0) throw new InvalidOperationException("search block did not match"); content = content[..at] + replace + content[(at + search.Length)..]; } if (Encoding.UTF8.GetByteCount(content) > 4 * 1024 * 1024) throw new InvalidOperationException("Content exceeds the 4 MiB tool limit."); await File.WriteAllTextAsync(p, content, ct); return new { path, bytes = new FileInfo(p).Length, edits = edits.GetArrayLength(), diff = Diff(before, content, path) }; }
        case "delete": { var p = SafePath(root, path); if (File.Exists(p)) File.Delete(p); return new { path, deleted = true }; }
        case "apply_patch": {
            if (!args.TryGetProperty("ops", out var ops) || ops.ValueKind != JsonValueKind.Array) throw new InvalidOperationException("ops array is required");
            var staged = new List<(string Kind, string Relative, string Target, bool Existed, string Before, string After)>();
            foreach (var op in ops.EnumerateArray()) {
                var kind = Get(op, "kind"); var relative = Get(op, "path"); var target = SafePath(root, relative);
                var existed = File.Exists(target);
                if (existed) CheckSize(target, 4 * 1024 * 1024);
                string before = existed ? await File.ReadAllTextAsync(target, ct) : "";
                string after = before;
                if (kind == "add") {
                    if (existed || Directory.Exists(target)) throw new InvalidOperationException("Add target already exists: " + relative);
                    after = Get(op, "body");
                } else if (kind == "update") {
                    if (!existed) throw new InvalidOperationException("Update target does not exist: " + relative);
                    if (!op.TryGetProperty("edits", out var edits) || edits.ValueKind != JsonValueKind.Array || edits.GetArrayLength() == 0) throw new InvalidOperationException("Update edits array is required");
                    foreach (var edit in edits.EnumerateArray()) {
                        var search = Get(edit, "search"); var replace = Get(edit, "replace");
                        if (search.Length == 0) throw new InvalidOperationException("Empty update hunk");
                        var at = after.IndexOf(search, StringComparison.Ordinal);
                        if (at < 0) throw new InvalidOperationException("Update hunk did not match: " + relative);
                        after = after[..at] + replace + after[(at + search.Length)..];
                    }
                } else if (kind == "delete") {
                    if (!existed) throw new InvalidOperationException("Delete target does not exist: " + relative);
                    after = "";
                } else throw new InvalidOperationException("Unsupported apply_patch operation: " + kind);
                if (kind != "delete" && Encoding.UTF8.GetByteCount(after) > 4 * 1024 * 1024) throw new InvalidOperationException("Patched file exceeds 4 MiB: " + relative);
                staged.Add((kind, relative, target, existed, before, after));
            }
            var applied = new List<(string Kind, string Relative, string Target, bool Existed, string Before, string After)>();
            try {
                foreach (var change in staged) {
                    // Record the original state before mutating so rollback also
                    // covers a write/delete that throws after partially changing it.
                    applied.Add(change);
                    if (change.Kind == "delete") File.Delete(change.Target);
                    else { Directory.CreateDirectory(Path.GetDirectoryName(change.Target)!); await File.WriteAllTextAsync(change.Target, change.After, ct); }
                }
            } catch {
                foreach (var change in applied.AsEnumerable().Reverse()) {
                    try {
                        if (change.Existed) { Directory.CreateDirectory(Path.GetDirectoryName(change.Target)!); await File.WriteAllTextAsync(change.Target, change.Before, CancellationToken.None); }
                        else if (File.Exists(change.Target)) File.Delete(change.Target);
                    } catch { }
                }
                throw;
            }
            var changes = staged.Select(change => (object)new { path = change.Relative, kind = change.Kind, diff = Diff(change.Before, change.After, change.Relative) }).ToList();
            return new { changes };
        }
        case "shell": {
            if (!allowShell) throw new InvalidOperationException("Remote shell is disabled; set THREECODE_ALLOW_SHELL=true only on a trusted deployment.");
            var command = Get(args, "command");
            await ApproveShell(approvalStore, scope, id, command, ct); if (string.IsNullOrWhiteSpace(command)) throw new ArgumentException("command is required");
            var seconds = args.TryGetProperty("timeoutSeconds", out var t) && t.TryGetInt32(out var n) ? Math.Clamp(n, 1, 300) : 60;
            var psi = OperatingSystem.IsWindows() ? new ProcessStartInfo("cmd.exe", "/c " + command) : new ProcessStartInfo("/bin/sh");
            if (!OperatingSystem.IsWindows()) { psi.ArgumentList.Add("-lc"); psi.ArgumentList.Add(command); } else { psi.ArgumentList.Add(command); }
            psi.WorkingDirectory = root; psi.RedirectStandardOutput = true; psi.RedirectStandardError = true; psi.UseShellExecute = false;
            using var process = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start shell.");
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct); timeout.CancelAfter(TimeSpan.FromSeconds(seconds));
            var stdout = process.StandardOutput.ReadToEndAsync(timeout.Token); var stderr = process.StandardError.ReadToEndAsync(timeout.Token);
            try { await process.WaitForExitAsync(timeout.Token); } catch (OperationCanceledException) { try { process.Kill(true); } catch {} throw; }
            return new { stdout = await stdout, stderr = await stderr, exitCode = process.ExitCode };
        }
        default: throw new InvalidOperationException("Unsupported tool: " + tool);
    }
}
static async Task Send(WebSocket ws, object value, CancellationToken ct) { var json = JsonSerializer.SerializeToUtf8Bytes(value); if (json.Length > 4 * 1024 * 1024) throw new InvalidDataException("Response exceeds 4 MiB."); await ws.SendAsync(json, WebSocketMessageType.Text, true, ct); }
