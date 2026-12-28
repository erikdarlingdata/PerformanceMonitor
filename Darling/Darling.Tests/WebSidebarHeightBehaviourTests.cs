/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #8631: the web dashboard's sidebar at desktop window sizes, drawn by a real headless Chrome or Edge. The shipped index.html shell
/// (its scripts removed) and the shipped stylesheets are loaded in an iframe of the exact window size, filled with its page links,
/// forty servers and a few views (<c>web-sidebar-height-probe.js</c>), and every entry is checked for being fully inside the viewport
/// and inside every scroll region that clips it, with no scrolling. One browser run draws all the sizes. Skipped when no Chrome or
/// Edge is installed.
/// </summary>
public sealed class WebSidebarHeightBehaviourTests
{
    private static readonly (int Width, int Height)[] Sizes = { (1920, 1080), (1280, 720) };

    private static readonly Lazy<Dictionary<string, JsonElement>> Drawn = new(Draw);

    private static string? FindBrowser()
    {
        var candidates = new List<string>();
        foreach (var root in new[] { Environment.GetEnvironmentVariable("ProgramFiles"), Environment.GetEnvironmentVariable("ProgramFiles(x86)") })
        {
            if (string.IsNullOrEmpty(root)) continue;
            candidates.Add(Path.Combine(root, "Google", "Chrome", "Application", "chrome.exe"));
            candidates.Add(Path.Combine(root, "Microsoft", "Edge", "Application", "msedge.exe"));
        }

        var onPath = (Environment.GetEnvironmentVariable("PATH") ?? "").Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries);
        foreach (var name in new[] { "google-chrome", "google-chrome-stable", "chromium", "chromium-browser", "microsoft-edge" })
        {
            candidates.AddRange(onPath.Select(d => Path.Combine(d, name)));
        }

        return candidates.FirstOrDefault(File.Exists);
    }

    private static Dictionary<string, JsonElement> Draw()
    {
        var browser = FindBrowser();
        if (browser is null)
        {
            Assert.Skip("No Chrome or Edge is installed, so the sidebar cannot be drawn.");
            return new();
        }

        var wwwroot = PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot");
        var dir = Path.Combine(Path.GetTempPath(), "pm-sidebar-8631-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        /* #10736: the result comes back to this process, so the wait is on the page's own report and not on how long a browser takes to start.
           The browser used to be waited on for 60 s with --dump-dom, and a cold first launch on a busy runner can take longer than that before
           it has drawn anything. The wrapper page sends its result to a loopback listener when every iframe has reported. */
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var traffic = new Traffic();
        var reported = traffic.Reported;
        var accepting = Task.Run(() => AcceptReportAsync(listener, traffic));
        Process? proc = null;
        try
        {
            var shell = Regex.Replace(File.ReadAllText(Path.Combine(wwwroot, "index.html")), @"<script[\s\S]*?</script>", "");
            var probe = File.ReadAllText(PathTo("Darling", "Darling.Tests", "web-sidebar-height-probe.js"));
            var baseHref = new Uri(wwwroot.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar) + Path.DirectorySeparatorChar).AbsoluteUri;
            shell = shell.Replace("<head>", "<head><base href=\"" + baseHref + "\">").Replace("</body>", "<script>" + probe + "</script></body>");
            File.WriteAllText(Path.Combine(dir, "page.html"), shell);

            var frames = string.Concat(Sizes.Select(s => $"<iframe src=\"page.html?{s.Width}x{s.Height}\" style=\"width:{s.Width}px;height:{s.Height}px;border:0;display:block\"></iframe>"));
            /* #13008: each frame posts its result once, as it loads, so the wrapper listens before the first frame exists. */
            var origin = "http://127.0.0.1:" + port;
            var wrapper = "<!doctype html><body><script>var got=[];window.addEventListener('message',function(e){got.push(e.data);"
                + "new Image().src='" + origin + FramePath + "?'+got.length;"
                + "if(got.length===" + Sizes.Length + "){new Image().src='" + origin + ReportPath + "?'+encodeURIComponent('['+got.join(',')+']');}});</script>" + frames + "</body>";
            File.WriteAllText(Path.Combine(dir, "wrapper.html"), wrapper);

            var psi = new ProcessStartInfo(browser) { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
            /* #10853: on a Windows account that runs elevated with UAC on, Chrome and Edge otherwise hand off to a de-elevated copy of themselves
               and the started process exits with code 0 at once, which the wait below reads as a browser that drew nothing. --do-not-de-elevate
               keeps the started process as the browser that draws and reports.
               #13960: when Chrome's separate network process dies while the page loads, Chrome starts a new one but the page never draws. Kept
               inside the browser process, there is no such process to lose. */
            foreach (var arg in new[] { "--headless=new", "--disable-gpu", "--no-first-run", "--no-default-browser-check", "--do-not-de-elevate", "--enable-features=NetworkServiceInProcess2", "--user-data-dir=" + Path.Combine(dir, "profile"), new Uri(Path.Combine(dir, "wrapper.html")).AbsoluteUri })
            {
                psi.ArgumentList.Add(arg);
            }

            proc = Process.Start(psi)!;
            var error = new StringBuilder();
            var readingError = CollectLinesAsync(proc.StandardError, error);
            _ = proc.StandardOutput.ReadToEndAsync();

            /* The browser stays open once it has drawn, so the report ends the wait and the browser is killed afterwards. A browser that exits
               without reporting fails at once with its stderr. The delay arm is only a backstop for a browser that never starts or never draws:
               a normal run, however slow its first launch, ends on the report. */
            Task.WhenAny(reported.Task, proc.WaitForExitAsync(), Task.Delay(HangBackstop)).GetAwaiter().GetResult();
            if (!reported.Task.IsCompleted)
            {
                var exited = proc.HasExited;
                if (exited) Task.WaitAny(readingError, Task.Delay(2000));
                Assert.Fail((exited
                    ? "the browser exited without drawing the sidebar"
                    : "the browser drew nothing for the sidebar in " + HangBackstop.TotalMinutes + " minutes (a hang, not a slow start)")
                    + $". connections: {Volatile.Read(ref traffic.Connections)}, frame messages: {Volatile.Read(ref traffic.FrameMessages)} of {Sizes.Length}, stderr: {Tail(error)}");
            }

            using var doc = JsonDocument.Parse(Uri.UnescapeDataString(reported.Task.Result));
            return doc.RootElement.EnumerateArray().ToDictionary(e => e.GetProperty("size").GetString()!, e => e.Clone());
        }
        finally
        {
            if (proc is not null)
            {
                try { proc.Kill(entireProcessTree: true); } catch (InvalidOperationException) { }
                proc.WaitForExit(10000);
                proc.Dispose();
            }

            listener.Stop();
            try { accepting.Wait(5000); } catch (AggregateException) { }
            try { Directory.Delete(dir, recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
        }
    }

    /// <summary>The longest a browser is given to start and draw. A hang backstop, not a bound a slow start is meant to meet.</summary>
    private static readonly TimeSpan HangBackstop = TimeSpan.FromMinutes(5);

    private const string ReportPath = "/pm-sidebar-report";

    /// <summary>The wrapper page requests this once for each frame message it receives, so a hang can say how many arrived.</summary>
    private const string FramePath = "/pm-sidebar-frame";

    /// <summary>What the browser sent to the loopback listener.</summary>
    private sealed class Traffic
    {
        public int Connections;
        public int FrameMessages;
        public readonly TaskCompletionSource<string> Reported = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>Collects lines as they come, so the output of a browser that still runs can be read.</summary>
    private static async Task CollectLinesAsync(StreamReader from, StringBuilder into)
    {
        while (await from.ReadLineAsync() is { } line)
        {
            lock (into) into.AppendLine(line);
        }
    }

    private static string Tail(StringBuilder text)
    {
        lock (text)
        {
            var all = text.ToString().Trim();
            return all.Length == 0 ? "(empty)" : all[^Math.Min(600, all.Length)..];
        }
    }

    /// <summary>Accepts connections on <paramref name="listener"/> until it is stopped, each served on its own task: a browser may open a connection it
    /// never sends on, and that one must not hold up the report behind it.</summary>
    private static async Task AcceptReportAsync(TcpListener listener, Traffic traffic)
    {
        while (true)
        {
            TcpClient client;
            try
            {
                client = await listener.AcceptTcpClientAsync();
            }
            catch (Exception ex) when (ex is ObjectDisposedException or SocketException or InvalidOperationException)
            {
                return;
            }

            Interlocked.Increment(ref traffic.Connections);
            _ = Task.Run(() => ServeAsync(client, traffic));
        }
    }

    /// <summary>Reads one request line. The request whose path is the report completes <see cref="Traffic.Reported"/> with its query string (the
    /// wrapper page's JSON, percent-encoded), and a frame message is counted. Any request gets an empty reply.</summary>
    private static async Task ServeAsync(TcpClient client, Traffic traffic)
    {
        using (client)
        {
            try
            {
                var stream = client.GetStream();
                var buffer = new byte[16384];
                var used = 0;
                while (used < buffer.Length)
                {
                    var n = await stream.ReadAsync(buffer.AsMemory(used));
                    if (n == 0) break;
                    used += n;
                    if (Encoding.ASCII.GetString(buffer, 0, used).Contains("\r\n", StringComparison.Ordinal)) break;
                }

                var parts = Encoding.ASCII.GetString(buffer, 0, used).Split("\r\n")[0].Split(' ');
                if (parts.Length >= 2 && parts[1].StartsWith(ReportPath + "?", StringComparison.Ordinal))
                {
                    traffic.Reported.TrySetResult(parts[1][(ReportPath.Length + 1)..]);
                }
                else if (parts.Length >= 2 && parts[1].StartsWith(FramePath + "?", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref traffic.FrameMessages);
                }

                await stream.WriteAsync(Encoding.ASCII.GetBytes("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"));
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException)
            {
            }
        }
    }

    private static JsonElement At(int width, int height)
    {
        var all = Drawn.Value;
        var r = all[$"{width}x{height}"];
        Assert.Equal(width, r.GetProperty("innerWidth").GetInt32());
        Assert.Equal(height, r.GetProperty("innerHeight").GetInt32());
        Assert.Equal(18, r.GetProperty("pageLinks").GetInt32());
        return r;
    }

    /// <summary>A 1080-high window has room for every page link and the server list's five rows, so no page link sits behind a scroll.</summary>
    [Fact]
    public void ATallWindow_ShowsEveryPageLink_AndFiveServerRows_WithoutScrolling()
    {
        var r = At(1920, 1080);
        Assert.True(r.GetProperty("pageLinksVisible").GetInt32() == 18, "page links inside the viewport at 1920x1080: " + r);
        Assert.True(r.GetProperty("serversVisible").GetInt32() >= 5, "server rows inside the viewport at 1920x1080: " + r);
        Assert.True(r.GetProperty("viewsHeadingVisible").GetBoolean(), "the Views heading at 1920x1080: " + r);
    }

    /// <summary>A 720-high window cannot hold every link: the search box, five server rows and Alert History (the sixth link) still show.</summary>
    [Fact]
    public void AShortWindow_KeepsTheSearchBox_FiveServerRows_AndAlertHistoryInView()
    {
        var r = At(1280, 720);
        Assert.True(r.GetProperty("searchVisible").GetBoolean(), "the search box at 1280x720: " + r);
        Assert.True(r.GetProperty("serversVisible").GetInt32() >= 5, "server rows inside the viewport at 1280x720: " + r);
        Assert.True(r.GetProperty("alertHistoryVisible").GetBoolean(), "the Alert History link at 1280x720: " + r);
        Assert.True(r.GetProperty("viewsHeadingVisible").GetBoolean(), "the Views heading at 1280x720: " + r);
    }
}
