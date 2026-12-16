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
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11715 phase 3: the reads behind the first open of the Web pages Overview, Wait Stats and Queries, each timed on the first request of a fresh
/// process after a cold store restart, held to the same budget as the MCP tools (<see cref="DarlingFirstCallBudgetHarness.BudgetMs"/>), in the
/// same pass and the same report.
///
/// <para>The child starts the real <see cref="DarlingWebHostService"/> from a <c>darling.json</c> (the store, the dashboard on a free loopback port,
/// tokenless loopback), the way the service starts it, so the request meets the production pipeline: the Host guard, the response compression, the
/// statement sweep, <see cref="ReadAdmission"/> and an empty <see cref="ReadResultCache"/>. That is closer to production than a TestServer over
/// <c>DarlingWebEndpoints.MapAll</c>, which would skip the host's own start and its pipeline order. The clock runs from the request to the whole
/// response body, with the browser's compression accepted. It does not run a whole page with the browser's concurrency, and it does not time the
/// day click on the calendar (<c>get_daily_summary</c>).</para>
///
/// <para>The page list is data, built the way the page's JavaScript builds each read (<c>server-tabs.js</c>, <c>overview-strips.js</c>,
/// <c>sql-waits.js</c>, <c>sql-queries.js</c>, <c>util.js</c> readTool and buildQuery): the default range of 24 hours and the plot-sized
/// <c>points</c> ask of a rate chart. The wait trends, the latch and spinlock trends read the names the page's own answers hold, so the parent asks
/// those three reads once through the real host before the first cold step.</para>
/// </summary>
/* #1776 own-store: the live part runs inside DarlingFirstCallBudgetHarness's pass on its seeded database; the tests below touch no store. #11715 phase 3. */
[Collection("darling-config-env")]
public sealed class DarlingFirstCallBudgetHarnessPages
{
    internal const string PathEnv = "PM_FIRSTCALL_PAGE_PATH";
    private const string ChildMethod = "*" + nameof(DarlingFirstCallBudgetHarnessPages) + "." + nameof(PageReadChildBody);

    /// <summary>The page's default range, hours (the server page opens on the last 24 hours).</summary>
    internal const int Hours = 24;

    /// <summary>The browser window the plot-sized <c>points</c> ask is estimated for: a 1920 px wide window (trend-points.js plotWidthFor).</summary>
    internal const double WindowPx = 1920;

    /// <summary>One read of a page's first open: the page it belongs to, the read, what tells two reads of one tool apart, and the request path with its query.</summary>
    internal sealed record PageRead(string Page, string Read, string Detail, string Path)
    {
        public string Label => Page + ": " + Read + (Detail.Length == 0 ? "" : " (" + Detail + ")");
    }

    /// <summary>What the page's own answers decide: the server, the clock, and the names its pickers check by default.</summary>
    internal sealed record PageFacts(string Server, DateTime NowUtc, IReadOnlyList<string> WaitTypes, IReadOnlyList<string> Latches, IReadOnlyList<string> Spinlocks);

    /* ═══════════════════════════ the page list, built the way the JavaScript builds it ═══════════════════════════ */

    /// <summary>util.js buildQuery: null and empty values are skipped, every key and value goes through encodeURIComponent.</summary>
    internal static string BuildQuery(IEnumerable<(string Key, string? Value)> parameters)
    {
        var parts = parameters.Where(p => !string.IsNullOrEmpty(p.Value)).Select(p => Uri.EscapeDataString(p.Key) + "=" + Uri.EscapeDataString(p.Value!)).ToList();
        return parts.Count == 0 ? "" : "?" + string.Join("&", parts);
    }

    /// <summary>trend-points.js plotWidthFor for a panel not on the page yet: the window less the page chrome, the card padding and the plot margins, over a full-width panel.</summary>
    internal static double PlotPx(double windowPx) => Math.Max(120, Math.Max(320, windowPx - 300) - 32 - 80);

    /// <summary>trend-points.js pointsForPlot: one point per 2 px of plot.</summary>
    internal static int PlotPoints(double plotPx) => plotPx > 0 ? (int)Math.Max(1, Math.Round(plotPx / 2, MidpointRounding.AwayFromZero)) : 0;

    /// <summary>multi-picker.js topWaitDefaults: the pickers' first check, from the waits heaviest first.</summary>
    internal static List<string> TopWaitDefaults(IReadOnlyList<string> available, int max)
    {
        var have = new HashSet<string>(available, StringComparer.Ordinal);
        var picked = new List<string>();
        void Add(string w)
        {
            if (picked.Count < max && have.Contains(w) && !picked.Contains(w)) picked.Add(w);
        }

        foreach (var w in new[] { "THREADPOOL", "RESOURCE_SEMAPHORE", "RESOURCE_SEMAPHORE_QUERY_COMPILE" }) Add(w);
        foreach (var w in new[] { "SOS_SCHEDULER_YIELD", "CXPACKET", "CXCONSUMER", "PAGEIOLATCH_SH", "PAGEIOLATCH_EX", "WRITELOG" }) Add(w);
        foreach (var w in available.Where(w => w.StartsWith("PAGELATCH_", StringComparison.OrdinalIgnoreCase))) Add(w);
        foreach (var w in available) Add(w);
        return picked;
    }

    /// <summary>The names under <paramref name="arrayKey"/> of an answer, by <paramref name="nameKey"/>; none for an answer without the array (an <c>empty</c> status).</summary>
    internal static List<string> NamesOf(string answer, string arrayKey, string nameKey)
    {
        try
        {
            using var doc = JsonDocument.Parse(answer);
            if (doc.RootElement.ValueKind != JsonValueKind.Object || !doc.RootElement.TryGetProperty(arrayKey, out var rows) || rows.ValueKind != JsonValueKind.Array) return [];
            return rows.EnumerateArray()
                .Select(r => r.ValueKind == JsonValueKind.Object && r.TryGetProperty(nameKey, out var n) && n.ValueKind == JsonValueKind.String ? n.GetString()! : null)
                .Where(n => !string.IsNullOrEmpty(n)).Select(n => n!).ToList();
        }
        catch (JsonException)
        {
            return [];
        }
    }

    private static string Read(string tool, params (string Key, string? Value)[] parameters) => "/api/read/" + tool + BuildQuery(parameters);

    /// <summary>
    /// Every read of the first open of the three pages, in the order the pages ask for them (the longest first, as server-tabs.js does), with the two
    /// chrome reads every page makes. <paramref name="only"/> keeps the reads whose tool name is listed (PM_FIRSTCALL_ONLY).
    /// </summary>
    internal static List<PageRead> Plan(PageFacts f, string[]? only)
    {
        var hours = Hours.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var server = ("server", (string?)f.Server);
        var window = ("hours", (string?)hours);
        var points = ("points", (string?)PlotPoints(PlotPx(WindowPx)).ToString(System.Globalization.CultureInfo.InvariantCulture));
        var reads = new List<PageRead>();
        void Add(string page, string tool, string detail, string path) => reads.Add(new PageRead(page, tool, detail, path));

        /* Every page: the server page's data-start note and the catalog its range picker reads. */
        Add("Every page", "server-data-start", "", "/api/server-data-start" + BuildQuery([server]));
        Add("Every page", "catalog", "", "/api/catalog" + BuildQuery([server]));

        /* Overview: the daily summary first (the slowest), the two stat panels, the strips' six reads, the baseline, the findings. */
        const string overview = "Overview";
        Add(overview, "get_daily_summary_range", "", Read("get_daily_summary_range", server, ("days_back", "31")));
        Add(overview, "get_server_summary", "", Read("get_server_summary", server));
        Add(overview, "get_server_properties", "", Read("get_server_properties", server));
        Add(overview, "get_cpu_utilization", "", Read("get_cpu_utilization", server, window));
        Add(overview, "get_server_trend", "total_waits", Read("get_server_trend", server, window, ("metric", "total_waits")));
        Add(overview, "get_blocking_trend", "", Read("get_blocking_trend", server, window));
        Add(overview, "get_deadlock_trend", "", Read("get_deadlock_trend", server, window));
        Add(overview, "get_memory_trend", "", Read("get_memory_trend", server, window));
        Add(overview, "get_file_io_trend", "", Read("get_file_io_trend", server, window));
        Add(overview, "get_overview_baselines", "", Read("get_overview_baselines", server,
            ("window_start", f.NowUtc.AddHours(-Hours).ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture))));
        Add(overview, "get_analysis_findings", "", Read("get_analysis_findings", server, window));

        /* Wait Stats: the grid, a trend for each default-checked wait, the waiting tasks, the latch and spinlock tables and their named trends. */
        const string waits = "Wait Stats";
        Add(waits, "get_wait_stats", "", Read("get_wait_stats", server, window, ("limit", "20")));
        foreach (var wait in TopWaitDefaults(f.WaitTypes, 10))
            Add(waits, "get_wait_trend", wait, Read("get_wait_trend", server, ("wait_type", wait), window, points));
        Add(waits, "get_waiting_tasks", "", Read("get_waiting_tasks", server, window, ("limit", "30")));
        Add(waits, "get_latch_stats", "", Read("get_latch_stats", server, window, ("top", "10")));
        Add(waits, "get_spinlock_stats", "", Read("get_spinlock_stats", server, window, ("top", "10")));
        if (f.Latches.Count > 0)
            Add(waits, "get_server_trend", "latch", Read("get_server_trend", server, ("metric", "latch"), window, ("names", string.Join(",", f.Latches.Take(5))), points));
        if (f.Spinlocks.Count > 0)
            Add(waits, "get_server_trend", "spinlock", Read("get_server_trend", server, ("metric", "spinlock"), window, ("names", string.Join(",", f.Spinlocks.Take(5))), points));

        /* Queries: the active-query strip and grid, the three duration trends, the ranked tables, Query Store, the heat map (10 minute bins over 24 hours), corrections, long queries. */
        const string queries = "Queries";
        Add(queries, "get_active_queries", "snapshot list", Read("get_active_queries", server, window, ("limit", "500"), ("snapshots_only", "true")));
        Add(queries, "get_active_queries", "grid", Read("get_active_queries", server, window, ("limit", "50")));
        Add(queries, "get_query_duration_trend", "", Read("get_query_duration_trend", server, window, points));
        Add(queries, "get_procedure_duration_trend", "", Read("get_procedure_duration_trend", server, window, points));
        Add(queries, "get_query_store_duration_trend", "", Read("get_query_store_duration_trend", server, window));
        Add(queries, "get_top_queries_by_cpu", "", Read("get_top_queries_by_cpu", server, window, ("top", "20"), ("detail", "full")));
        Add(queries, "get_top_procedures_by_cpu", "", Read("get_top_procedures_by_cpu", server, window, ("top", "20"), ("detail", "full")));
        Add(queries, "get_query_store_top", "", Read("get_query_store_top", server, window, ("top", "20")));
        Add(queries, "get_query_store_regressions", "", Read("get_query_store_regressions", server, window, ("limit", "50")));
        Add(queries, "get_query_store_clutter", "", Read("get_query_store_clutter", server, window, ("limit", "50")));
        Add(queries, "get_query_heatmap", "", Read("get_query_heatmap", server, window, ("limit", "1000"), ("bucket_minutes", "10")));
        Add(queries, "get_plan_corrections", "", Read("get_plan_corrections", server, window, ("limit", "50")));
        Add(queries, "get_long_query_completions", "", Read("get_long_query_completions", server, window, ("limit", "30")));

        return only is { Length: > 0 } ? reads.Where(r => only.Contains(r.Read, StringComparer.Ordinal)).ToList() : reads;
    }

    /* ═══════════════════════════ the parent's part of the pass ═══════════════════════════ */

    /// <summary>
    /// Times each page read on the first request of a fresh Web host after a cold store restart: the page facts first (through the real host, before
    /// the first cold step, so no child finds a page this read warmed), then one child per read.
    /// </summary>
    internal static async Task<List<DarlingFirstCallBudgetHarness.Row>> RunAsync(
        DarlingSeeded seeded, DateTime end, string? restart, string root, string[]? only, DarlingSpeedBudgetTopUp topUp,
        Dictionary<string, Func<Task<DarlingFirstCallBudgetHarness.Row>>> again, DarlingFirstCallStatementCapture.Readiness capture, CancellationToken ct)
    {
        var server = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy).ServerName;
        var facts = await ResolveFactsAsync(seeded.ConnectionString, server, Path.Combine(root, "pages-facts"), ct);
        var rows = new List<DarlingFirstCallBudgetHarness.Row>();
        foreach (var read in Plan(facts, only))
        {
            async Task<DarlingFirstCallBudgetHarness.Row> TimeOnce()
            {
                var watch = Stopwatch.StartNew();
                if (await topUp.TopUpIfDueAsync(seeded.ConnectionString, end, ct))
                    Console.WriteLine(System.FormattableString.Invariant($"Top-up {topUp.Runs} before {read.Label} took {watch.Elapsed.TotalSeconds:0.0} s."));

                var timed = await DarlingFirstCallBudgetHarness.RunCapturedCallAsync(restart, seeded.ConnectionString, capture,
                    () => DarlingFirstCallBudgetHarness.RunChildAsync(
                        read.Read, read.Label, new Dictionary<string, JsonNode?>(), [], seeded.ConnectionString, root, ct,
                        ChildMethod, new Dictionary<string, string> { [PathEnv] = read.Path }), ct);
                return await DarlingFirstCallBudgetHarness.WithBackgroundWorkAsync(seeded.ConnectionString, timed with { Page = read.Page }, ct);
            }

            rows.Add(await TimeOnce());
            again[read.Label] = TimeOnce;
        }

        return rows;
    }

    private static async Task<PageFacts> ResolveFactsAsync(string store, string server, string folder, CancellationToken ct)
    {
        await using var running = await RunningWebHost.StartAsync(store, folder, ct);
        async Task<string> Get(string tool, params (string, string?)[] parameters)
        {
            using var response = await running.Http.GetAsync(Read(tool, parameters), ct);
            return await response.Content.ReadAsStringAsync(ct);
        }

        var s = ("server", (string?)server);
        var h = ("hours", (string?)Hours.ToString(System.Globalization.CultureInfo.InvariantCulture));
        var waits = NamesOf(await Get("get_wait_stats", s, h, ("limit", "20")), "waits", "wait_type");
        var latches = NamesOf(await Get("get_latch_stats", s, h, ("top", "10")), "latches", "latch_class");
        var spinlocks = NamesOf(await Get("get_spinlock_stats", s, h, ("top", "10")), "spinlocks", "spinlock_name");
        return new PageFacts(server, DateTime.UtcNow, waits, latches, spinlocks);
    }

    /* ═══════════════════════════ the host and the child ═══════════════════════════ */

    /// <summary>
    /// The real <see cref="DarlingWebHostService"/> over a store, started the way the service starts it (its config from <c>DARLING_CONFIG</c>), on a
    /// free loopback port with tokenless loopback, and an HTTP client that accepts compression as a browser does.
    /// </summary>
    private sealed class RunningWebHost : IAsyncDisposable
    {
        private readonly DarlingWebHostService _host;
        private readonly string? _previousConfig;

        private RunningWebHost(DarlingWebHostService host, HttpClient http, string? previousConfig)
        {
            _host = host;
            Http = http;
            _previousConfig = previousConfig;
        }

        public HttpClient Http { get; }

        public static async Task<RunningWebHost> StartAsync(string connectionString, string folder, CancellationToken ct)
        {
            Directory.CreateDirectory(folder);
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            int port;
            try { port = ((IPEndPoint)listener.LocalEndpoint).Port; }
            finally { listener.Stop(); }

            var configPath = Path.Combine(folder, "darling.json");
            File.WriteAllText(configPath, JsonSerializer.Serialize(new
            {
                postgres = new { managed = false, connectionString },
                web = new { enabled = true, port, allowTokenlessLoopback = true },
            }));
            var previous = Environment.GetEnvironmentVariable("DARLING_CONFIG");
            Environment.SetEnvironmentVariable("DARLING_CONFIG", configPath);

            var log = new CapturingTestLogger();
            var host = new DarlingWebHostService(
                new ComposeStoreRolesLiveTests.TypedLogger<DarlingWebHostService>(log), new WebRuntimeState(), new CollectorRuntimeState(), new WebTlsCertificateState(),
                registryState: new MonitoredServerRegistryState(), readAdmission: new ReadAdmission());
            try
            {
                await host.StartAsync(ct);
                var deadline = DateTime.UtcNow.AddSeconds(120);
                while (!await ComposeStoreRolesLiveTests.IsListeningAsync(port, ct))
                {
                    if (DateTime.UtcNow > deadline) throw new InvalidOperationException($"the web host never listened on port {port}: {log.Joined}");
                    await Task.Delay(100, ct);
                }

                var handler = new SocketsHttpHandler { AutomaticDecompression = DecompressionMethods.All };
                var http = new HttpClient(handler, disposeHandler: true) { BaseAddress = new Uri($"http://127.0.0.1:{port}/"), Timeout = TimeSpan.FromMinutes(2) };
                return new RunningWebHost(host, http, previous);
            }
            catch
            {
                await host.StopAsync(CancellationToken.None);
                host.Dispose();
                Environment.SetEnvironmentVariable("DARLING_CONFIG", previous);
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            Http.Dispose();
            await _host.StopAsync(CancellationToken.None);
            _host.Dispose();
            Environment.SetEnvironmentVariable("DARLING_CONFIG", _previousConfig);
        }
    }

    /// <summary>The body each page-read child process runs. A normal run skips it: nothing sets <see cref="PathEnv"/>.</summary>
    [Fact]
    public async Task PageReadChildBody()
    {
        var path = Environment.GetEnvironmentVariable(PathEnv);
        Assert.SkipWhen(string.IsNullOrEmpty(path), "runs only as the child of the #11715 Darling first-call pass");
        var ct = TestContext.Current.CancellationToken;
        var tool = Environment.GetEnvironmentVariable("PM_FIRSTCALL_TOOL")!;
        var resultFile = Environment.GetEnvironmentVariable(DarlingFirstCallBudgetHarness.ResultEnv)!;
        using var facts = JsonDocument.Parse(await File.ReadAllTextAsync(Environment.GetEnvironmentVariable("PM_FIRSTCALL_FACTS")!, ct));
        var label = facts.RootElement.GetProperty("label").GetString()!;

        DarlingFirstCallBudgetHarness.Row row;
        try
        {
            row = await TimeOneRequestAsync(tool, label, path!, ct);
        }
        catch (Exception ex)
        {
            row = new DarlingFirstCallBudgetHarness.Row(tool, label, 0, "crashed", 0,
                DarlingFirstCallBudgetHarness.Truncate(ex.GetType().Name + ": " + ex.Message.Split('\n')[0], 400), null, false);
        }

        await File.WriteAllTextAsync(resultFile, JsonSerializer.Serialize(row, new JsonSerializerOptions { PropertyNameCaseInsensitive = true }), ct);
    }

    private static async Task<DarlingFirstCallBudgetHarness.Row> TimeOneRequestAsync(string tool, string label, string path, CancellationToken ct)
    {
        await using var running = await RunningWebHost.StartAsync(
            Environment.GetEnvironmentVariable(DarlingFirstCallBudgetHarness.StoreEnv)!, Environment.GetEnvironmentVariable(DarlingFirstCallBudgetHarness.ConfigEnv)!, ct);

        var startedUtc = DateTime.UtcNow;
        var watch = Stopwatch.StartNew();
        string? error = null;
        string text = "";
        HttpStatusCode? code = null;
        try
        {
            using var response = await running.Http.GetAsync(path.TrimStart('/'), ct);
            code = response.StatusCode;
            text = await response.Content.ReadAsStringAsync(ct);
        }
        catch (Exception ex)
        {
            error = DarlingFirstCallBudgetHarness.Truncate(ex.GetType().Name + ": " + ex.Message.Split('\n')[0], 400);
        }

        watch.Stop();
        var endedUtc = DateTime.UtcNow;
        if (code is null) return new DarlingFirstCallBudgetHarness.Row(tool, label, watch.Elapsed.TotalMilliseconds, "exception", 0, error, null, false, [], startedUtc, endedUtc);
        if ((int)code is < 200 or > 299)
            return new DarlingFirstCallBudgetHarness.Row(tool, label, watch.Elapsed.TotalMilliseconds, "http_" + (int)code, Encoding.UTF8.GetByteCount(text),
                $"HTTP {(int)code}: " + DarlingFirstCallBudgetHarness.Truncate(text, 160), null, false, [], startedUtc, endedUtc);

        var shape = DarlingFirstCallBudgetHarness.Analyze(text, isError: false);
        return new DarlingFirstCallBudgetHarness.Row(tool, label, watch.Elapsed.TotalMilliseconds, shape.Status, Encoding.UTF8.GetByteCount(text), null,
            shape.Message is null ? null : DarlingFirstCallBudgetHarness.Truncate(shape.Message, 160), shape.ArraysEmpty, [], startedUtc, endedUtc);
    }

    /* ═══════════════════════════ tests of the page list and its rows ═══════════════════════════ */

    private static readonly DateTime Now = new(2026, 12, 15, 12, 0, 0, DateTimeKind.Utc);

    private static PageFacts Facts(params string[] waits) =>
        new("Busy 1", Now, waits, ["ACCESS_METHODS_DATASET_PARENT", "B", "C", "D", "E", "F"], ["LOCK_HASH"]);

    [Fact]
    public void TheQueryString_SkipsEmptyValuesAndEncodesTheRest_AsThePageDoes()
    {
        Assert.Equal("?server=Busy%201&names=a%2Cb%3Ac", BuildQuery([("server", "Busy 1"), ("skip", null), ("empty", ""), ("names", "a,b:c")]));
        Assert.Equal("", BuildQuery([("a", null)]));
    }

    [Fact]
    public void TheDefaultWaitChecks_PutTheSuspectsFirst_ThenThePageLatchesThenTheHeaviest()
    {
        var all = new[] { "LCK_M_X", "WRITELOG", "PAGELATCH_EX", "CXPACKET", "A", "B" };
        Assert.Equal(["CXPACKET", "WRITELOG", "PAGELATCH_EX", "LCK_M_X"], TopWaitDefaults(all, 4));
        Assert.Equal(["THREADPOOL", "WRITELOG"], TopWaitDefaults(["WRITELOG", "THREADPOOL"], 10));
    }

    [Fact]
    public void ThePlotAsk_IsOnePointPerTwoPixelsOfTheEstimatedPanel()
    {
        Assert.Equal(1508, PlotPx(1920));
        Assert.Equal(754, PlotPoints(PlotPx(1920)));
        Assert.Equal(0, PlotPoints(0));
    }

    [Fact]
    public void TheOverviewPlan_HasTheDailySummaryFirstTheSixStripReadsTheBaselineAndTheFindingsAtTwentyFourHours()
    {
        var overview = Plan(Facts(), null).Where(r => r.Page == "Overview").ToList();
        Assert.Equal("get_daily_summary_range", overview[0].Read);
        Assert.Equal("/api/read/get_daily_summary_range?server=Busy%201&days_back=31", overview[0].Path);
        Assert.Contains(overview, r => r.Path == "/api/read/get_server_trend?server=Busy%201&hours=24&metric=total_waits");
        Assert.Contains(overview, r => r.Path == "/api/read/get_overview_baselines?server=Busy%201&window_start=2026-12-14T12%3A00%3A00.000Z");
        Assert.Contains(overview, r => r.Path == "/api/read/get_analysis_findings?server=Busy%201&hours=24");
        Assert.Equal(11, overview.Count);
        Assert.Equal(2, Plan(Facts(), null).Count(r => r.Page == "Every page"));
    }

    [Fact]
    public void TheWaitStatsPlan_ReadsATrendForEachDefaultCheckedWait_AndNamedTrendsForTheFirstFiveNames()
    {
        var waits = Plan(Facts("A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L"), null).Where(r => r.Page == "Wait Stats").ToList();
        Assert.Equal(10, waits.Count(r => r.Read == "get_wait_trend"));
        Assert.Contains(waits, r => r.Path == "/api/read/get_wait_trend?server=Busy%201&wait_type=A&hours=24&points=754");
        Assert.Contains(waits, r => r.Path == "/api/read/get_server_trend?server=Busy%201&metric=latch&hours=24&names=ACCESS_METHODS_DATASET_PARENT%2CB%2CC%2CD%2CE&points=754");
        Assert.Contains(waits, r => r.Path == "/api/read/get_server_trend?server=Busy%201&metric=spinlock&hours=24&names=LOCK_HASH&points=754");
        Assert.Contains(waits, r => r.Path == "/api/read/get_waiting_tasks?server=Busy%201&hours=24&limit=30");

        /* A store with no waits and no latches draws no trend, as the page does. */
        var bare = Plan(new PageFacts("S", Now, [], [], []), null).Where(r => r.Page == "Wait Stats").Select(r => r.Read).ToList();
        Assert.DoesNotContain("get_wait_trend", bare);
        Assert.DoesNotContain("get_server_trend", bare);
    }

    [Fact]
    public void TheQueriesPlan_AsksTheHeatMapForTenMinuteBinsAndTheRateTrendsForTheirPlotPoints()
    {
        var queries = Plan(Facts(), null).Where(r => r.Page == "Queries").ToList();
        Assert.Contains(queries, r => r.Path == "/api/read/get_query_heatmap?server=Busy%201&hours=24&limit=1000&bucket_minutes=10");
        Assert.Contains(queries, r => r.Path == "/api/read/get_query_duration_trend?server=Busy%201&hours=24&points=754");
        Assert.Contains(queries, r => r.Path == "/api/read/get_query_store_duration_trend?server=Busy%201&hours=24");
        Assert.Contains(queries, r => r.Path == "/api/read/get_top_queries_by_cpu?server=Busy%201&hours=24&top=20&detail=full");
        Assert.Equal(2, queries.Count(r => r.Read == "get_active_queries"));
        Assert.Equal(queries.Count, queries.Select(r => r.Label).Distinct().Count());
    }

    [Fact]
    public void TheOnlyFilter_KeepsThePageReadsOfTheNamedTools_AndTheLabelsStayUniqueAcrossPages()
    {
        var all = Plan(Facts("A"), null);
        Assert.Equal(all.Count, all.Select(r => r.Label).Distinct().Count());
        var kept = Plan(Facts("A"), ["get_server_trend"]);
        Assert.All(kept, r => Assert.Equal("get_server_trend", r.Read));
        Assert.Equal(3, kept.Count);
    }

    [Fact]
    public void ANameList_IsReadFromTheAnswer_AndAnAnswerWithoutTheArrayHasNone()
    {
        Assert.Equal(["X", "Y"], NamesOf("""{"waits":[{"wait_type":"X"},{"wait_type":"Y"},{"other":1}]}""", "waits", "wait_type"));
        Assert.Empty(NamesOf("""{"status":"empty","message":"none"}""", "waits", "wait_type"));
        Assert.Empty(NamesOf("not json", "waits", "wait_type"));
    }

    [Fact]
    public void ThePageRows_AreLabelledWithTheirPage_CountedAsPageMisses_AndClassifiedHollowLikeAnyRow()
    {
        var slow = new DarlingFirstCallBudgetHarness.Row("get_server_summary", "Overview: get_server_summary", 2600, "data", 900, null, null, false, Page: "Overview");
        var hollow = new DarlingFirstCallBudgetHarness.Row("get_wait_stats", "Wait Stats: get_wait_stats", 40, "data", 20, null, null, true, Page: "Wait Stats");
        var tool = new DarlingFirstCallBudgetHarness.Row("get_cpu_utilization", "get_cpu_utilization", 30, "data", 500, null, null, false);
        var (markdown, json) = DarlingFirstCallBudgetHarness.BuildReport([slow, hollow, tool], [], [], cold: true, 1.0, "owner");

        Assert.Contains("Web page reads", markdown);
        Assert.Contains("Page misses: 1.", markdown);
        Assert.Contains("| Overview: get_server_summary | 2600 | MISS |", markdown);
        Assert.Contains("Hollow, a gap in the seed: Wait Stats: get_wait_stats", markdown);
        using var doc = JsonDocument.Parse(json);
        var pages = doc.RootElement.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("Page").GetString()).ToList();
        Assert.Contains("Overview", pages);
        Assert.Contains(pages, p => p is null);
    }
}
