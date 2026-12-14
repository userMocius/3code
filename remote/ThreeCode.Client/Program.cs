using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Avalonia;
using Avalonia.Controls;
using Avalonia.Controls.ApplicationLifetimes;
using Avalonia.Layout;
using Avalonia.Media;
using Avalonia.Styling;

AppBuilder.Configure<App>().UsePlatformDetect().WithInterFont().LogToTrace().StartWithClassicDesktopLifetime(args);

sealed class App : Application {
    public override void OnFrameworkInitializationCompleted() {
        if (ApplicationLifetime is IClassicDesktopStyleApplicationLifetime desktop) desktop.MainWindow = new MainWindow();
        base.OnFrameworkInitializationCompleted();
    }
}
sealed class MainWindow : Window {
    readonly TextBox url = new() { Text = Environment.GetEnvironmentVariable("THREECODE_AGENT_URL") ?? "ws://localhost:5000/agent", Watermark = "ws://NAS:5000/agent or wss://nas.example.com/agent" };
    readonly TextBox token = new() { PasswordChar = '●', Watermark = "Bearer token" };
    readonly TextBox output = new() { IsReadOnly = true, AcceptsReturn = true, TextWrapping = TextWrapping.Wrap };
    ClientWebSocket? socket;
    public MainWindow() {
        Title = "3code Remote Agent"; Width = 900; Height = 700; MinWidth = 640; MinHeight = 480;
        var connect = new Button { Content = "Connect" }; var input = new TextBox { Watermark = "shell <cmd> | read <path> | write <path> <content> | patch <path> <search> => <replace> | json <tool> <args-json>" };
        var send = new Button { Content = "Run" }; connect.Click += async (_, _) => await Connect(); send.Click += async (_, _) => await Send(input.Text ?? ""); input.KeyDown += async (_, e) => { if (e.Key == Avalonia.Input.Key.Enter) await Send(input.Text ?? ""); };
        Content = new StackPanel { Margin = new Avalonia.Thickness(16), Spacing = 8, Children = {
            new TextBlock { Text = "3code · Remote workspace", FontSize = 24, FontWeight = FontWeight.Bold },
            new TextBlock { Text = "Connect to your authenticated NAS executor. Tools execute only in its configured workspace." },
            url, token, connect, new Border { BorderBrush = Brushes.Gray, BorderThickness = new Avalonia.Thickness(1), Padding = new Avalonia.Thickness(8), Child = output, VerticalAlignment = VerticalAlignment.Stretch },
            new StackPanel { Orientation = Orientation.Horizontal, Spacing = 8, Children = { input, send } }
        }};
    }
    async Task Connect() {
        try {
            var endpoint = new Uri(url.Text!);
            if (!string.Equals(endpoint.Scheme, "ws", StringComparison.OrdinalIgnoreCase) && !string.Equals(endpoint.Scheme, "wss", StringComparison.OrdinalIgnoreCase)) throw new ArgumentException("Remote agent URL must use ws:// or wss://");
            socket?.Dispose(); socket = new ClientWebSocket(); socket.Options.SetRequestHeader("Authorization", "Bearer " + token.Text); await socket.ConnectAsync(endpoint, CancellationToken.None); Log("Connected via " + endpoint.Scheme);
        } catch (Exception ex) { Log("Connect error: " + ex.Message); }
    }
    async Task Send(string line) {
        if (socket?.State != WebSocketState.Open) { Log("Not connected"); return; }
        try {
            var split = line.IndexOf(' '); if (split < 0) { Log("Use: shell/read/write/patch/json"); return; }
            var tool = line[..split]; var rest = line[(split + 1)..]; object args = tool switch {
                "shell" => new { command = rest },
                "read" => new { path = rest },
                "write" => WriteArgs(rest),
                "patch" => PatchArgs(rest),
                "json" => JsonArgs(rest, out tool),
                _ => throw new ArgumentException("Tool must be shell, read, write, patch, or json")
            };
            var id = Guid.NewGuid().ToString("N"); await socket.SendAsync(JsonSerializer.SerializeToUtf8Bytes(new { id, tool, args }), WebSocketMessageType.Text, true, CancellationToken.None);
            var buffer = new byte[65536]; using var ms = new MemoryStream(); WebSocketReceiveResult result;
            do { result = await socket.ReceiveAsync(buffer, CancellationToken.None); ms.Write(buffer, 0, result.Count); } while (!result.EndOfMessage);
            using var response = JsonDocument.Parse(ms.ToArray());
            var root = response.RootElement;
            if (!root.GetProperty("ok").GetBoolean()) Log("Error: " + root.GetProperty("error").GetString());
            else if (root.GetProperty("result").TryGetProperty("diff", out var diff) && !string.IsNullOrEmpty(diff.GetString())) Log(diff.GetString()!);
            else if (root.GetProperty("result").TryGetProperty("changes", out var changes)) {
                var text = string.Join(Environment.NewLine, changes.EnumerateArray().Select(c => c.TryGetProperty("diff", out var d) ? d.GetString() : c.ToString())); Log(text);
            } else Log(root.GetProperty("result").ToString());
        } catch (Exception ex) { Log("Request error: " + ex.Message); }
    }
    static object WriteArgs(string value) { var i = value.IndexOf(' '); if (i < 1) throw new ArgumentException("write needs <path> <content>"); return new { path = value[..i], content = value[(i + 1)..] }; }
    static object PatchArgs(string value) {
        var i = value.IndexOf(' '); var arrow = value.IndexOf(" => ", StringComparison.Ordinal);
        if (i < 1 || arrow <= i) throw new ArgumentException("patch needs <path> <search> => <replace>");
        return new { path = value[..i], edits = new[] { new { search = value[(i + 1)..arrow], replace = value[(arrow + 4)..] } } };
    }
    static object JsonArgs(string value, out string tool) {
        var i = value.IndexOf(' '); if (i < 1) throw new ArgumentException("json needs <tool> <args-json>");
        tool = value[..i]; return JsonSerializer.Deserialize<JsonElement>(value[(i + 1)..]);
    }
    void Log(string text) => output.Text += $"[{DateTime.Now:T}] {text}{Environment.NewLine}";
}
