using System.Net.WebSockets;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;

var endpoint = Environment.GetEnvironmentVariable("THREECODE_AGENT_URL");
var token = Environment.GetEnvironmentVariable("THREECODE_AGENT_TOKEN");
if (string.IsNullOrWhiteSpace(endpoint) || string.IsNullOrWhiteSpace(token)) { Console.WriteLine("Set THREECODE_AGENT_URL (e.g. wss://localhost:5001/agent) and THREECODE_AGENT_TOKEN; integration checks skipped."); return; }
using var ws = new ClientWebSocket();
if (string.Equals(Environment.GetEnvironmentVariable("THREECODE_TEST_ALLOW_SELF_SIGNED"), "true", StringComparison.OrdinalIgnoreCase)) ws.Options.RemoteCertificateValidationCallback = (_, _, _, _) => true;
ws.Options.SetRequestHeader("Authorization", "Bearer " + token); await ws.ConnectAsync(new Uri(endpoint), CancellationToken.None);
async Task<JsonDocument> Call(string tool, object args) => await CallWithId(Guid.NewGuid().ToString("N"), tool, args);
async Task<JsonDocument> CallWithId(string id, string tool, object args) => await CallOn(ws, id, tool, args);
async Task<JsonDocument> CallOn(ClientWebSocket socket, string id, string tool, object args) {
    var bytes = JsonSerializer.SerializeToUtf8Bytes(new { id, tool, args }); await socket.SendAsync(bytes, WebSocketMessageType.Text, true, CancellationToken.None);
    var buffer = new byte[1024 * 1024]; using var ms = new MemoryStream(); WebSocketReceiveResult frame;
    do { frame = await socket.ReceiveAsync(buffer, CancellationToken.None); ms.Write(buffer, 0, frame.Count); } while (!frame.EndOfMessage);
    var response = JsonDocument.Parse(ms.ToArray()); if (response.RootElement.GetProperty("id").GetString() != id) throw new Exception("Response correlation id mismatch"); return response;
}
var persistenceProbeId = Environment.GetEnvironmentVariable("THREECODE_PERSISTENCE_PROBE_ID");
if (!string.IsNullOrWhiteSpace(persistenceProbeId)) {
    var expectDuplicate = string.Equals(Environment.GetEnvironmentVariable("THREECODE_EXPECT_DUPLICATE"), "true", StringComparison.OrdinalIgnoreCase);
    using var probe = await CallWithId(persistenceProbeId, "write", new { path = ".threecode-persistence-probe.txt", content = token });
    Check(probe, !expectDuplicate);
    Console.WriteLine(expectDuplicate ? "PASS: persisted mutation id rejected after restart" : "PASS: mutation id persistence probe seeded");
    return;
}
var file = ".threecode-remote-test-" + Guid.NewGuid().ToString("N") + ".txt";
try {
    using (var r = await Call("write", new { path = file, content = "workspace-consistency" })) Check(r, true);
    using (var r = await Call("read", new { path = file })) { Check(r, true); if (r.RootElement.GetProperty("result").GetProperty("content").GetString() != "workspace-consistency") throw new Exception("Read differs from write"); }
    using (var r = await Call("patch", new { path = file, edits = new[] { new { search = "workspace", replace = "nas" } } })) Check(r, true);
    var patchA = ".threecode-patch-a-" + Guid.NewGuid().ToString("N") + ".txt";
    var patchB = ".threecode-patch-b-" + Guid.NewGuid().ToString("N") + ".txt";
    using (var r = await Call("apply_patch", new { ops = new object[] { new { kind = "add", path = patchA, body = "alpha\none" }, new { kind = "add", path = patchB, body = "beta\ntwo" } } })) { Check(r, true); if (!r.RootElement.GetProperty("result").GetProperty("changes")[0].GetProperty("diff").GetString()!.Contains("@@")) throw new Exception("Unified diff missing"); }
    using (var r = await Call("apply_patch", new { ops = new object[] { new { kind = "update", path = patchA, edits = new[] { new { search = "one", replace = "updated" } } }, new { kind = "delete", path = patchB } } })) Check(r, true);
    using (var r = await Call("read", new { path = patchA })) { Check(r, true); if (!r.RootElement.GetProperty("result").GetProperty("content").GetString()!.Contains("updated")) throw new Exception("Multi-file update failed"); }
    using (var r = await Call("read", new { path = patchB })) Check(r, false);
    using (var r = await Call("delete", new { path = patchA })) Check(r, true);
    using (var r = await Call("read", new { path = file, offset = 1, limit = 1 })) { Check(r, true); if (r.RootElement.GetProperty("result").GetProperty("content").GetString() != "nas-consistency") throw new Exception("Patch/read mismatch"); }
    var shellEnabled = string.Equals(Environment.GetEnvironmentVariable("THREECODE_ALLOW_SHELL"), "true", StringComparison.OrdinalIgnoreCase);
    var shellAllowlist = Environment.GetEnvironmentVariable("THREECODE_SHELL_ALLOWLIST_JSON") ?? "";
    var shellApproved = shellEnabled && shellAllowlist.Contains("printf remote-ok", StringComparison.Ordinal);
    using (var r = await Call("shell", new { command = "printf remote-ok" })) { Check(r, shellApproved); if (shellApproved && r.RootElement.GetProperty("result").GetProperty("stdout").GetString() != "remote-ok") throw new Exception("Shell output mismatch"); }
    using (var r = await Call("shell", new { command = "printf definitely-not-approved" })) Check(r, false);
    using (var r = await Call("shell", new { command = "sleep 10", timeoutSeconds = 1 })) Check(r, false);
    using (var r = await Call("missing-tool", new { })) Check(r, false);
    using (var r = await Call("read", new { path = "../outside" })) Check(r, false);
    using (var r = await CallWithId("duplicate-write", "write", new { path = file, content = "first" })) Check(r, true);
    using (var r = await CallWithId("duplicate-write", "write", new { path = file, content = "second" })) Check(r, false);
    var endpoint2 = Environment.GetEnvironmentVariable("THREECODE_AGENT_URL_2");
    if (!string.IsNullOrWhiteSpace(endpoint2)) {
        using var ws2 = new ClientWebSocket();
        if (string.Equals(Environment.GetEnvironmentVariable("THREECODE_TEST_ALLOW_SELF_SIGNED"), "true", StringComparison.OrdinalIgnoreCase)) ws2.Options.RemoteCertificateValidationCallback = (_, _, _, _) => true;
        ws2.Options.SetRequestHeader("Authorization", "Bearer " + token); await ws2.ConnectAsync(new Uri(endpoint2), CancellationToken.None);
        var lockedFile = ".threecode-lock-test-" + Guid.NewGuid().ToString("N") + ".txt";
        using (var seed = await Call("write", new { path = lockedFile, content = "start" })) Check(seed, true);
        var a = CallOn(ws, Guid.NewGuid().ToString("N"), "patch", new { path = lockedFile, edits = new[] { new { search = "start", replace = "agent-one" } } });
        var b = CallOn(ws2, Guid.NewGuid().ToString("N"), "patch", new { path = lockedFile, edits = new[] { new { search = "start", replace = "agent-two" } } });
        await Task.WhenAll(a, b);
        using var ra = await a; using var rb = await b;
        var successes = (ra.RootElement.GetProperty("ok").GetBoolean() ? 1 : 0) + (rb.RootElement.GetProperty("ok").GetBoolean() ? 1 : 0);
        if (successes != 1) throw new Exception("Cross-agent file lock did not serialize conflicting patches");
        using (var cleanup = await Call("delete", new { path = lockedFile })) Check(cleanup, true);
    }
    var link = ".threecode-link-" + Guid.NewGuid().ToString("N");
    try { File.CreateSymbolicLink(link, Path.GetFullPath("remote")); using var r = await Call("read", new { path = link + "/README.md" }); Check(r, false); } finally { try { File.Delete(link); } catch {} }
    Console.WriteLine("PASS: write/read, patch, multi-file add/update/delete, unified diff, shell gating, timeout, duplicate ids and path safety");
} finally { try { using var ignored = await Call("write", new { path = file, content = "" }); } catch {} }
static void Check(JsonDocument d, bool expected) { if (d.RootElement.GetProperty("ok").GetBoolean() != expected) throw new Exception("Unexpected response: " + d.RootElement); }
