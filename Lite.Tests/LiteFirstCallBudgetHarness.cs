/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11715, the speed budget: every served Lite MCP read tool, called once with only its required arguments, on the first call of a fresh
/// process, against the seeded 7-day store (<see cref="LiteSpeedBudgetStore"/>). The budget is <see cref="BudgetMs"/> milliseconds.
///
/// <para>The parent fact seeds a fresh data root, lists the tools the way a client sees them with the writes off (a client's own tools/list
/// against the real <see cref="McpHostService"/>, never a hand-written list), and starts one child process per tool: this same test
/// executable, filtered to <see cref="ChildBodyName"/>, with the tool and the store in environment variables. The child opens the store the
/// way Lite opens it at start, starts the real host on a loopback port over it, fills the tool's required arguments from
/// <see cref="Recipes"/> (keyed by parameter name, each value read from the seeded store), and times ONE <c>tools/call</c> over HTTP, so the
/// request, the argument binding, the call-tool filters, the tool and the serialized answer are all inside the timer. A child is a new
/// process, so the JIT, the DuckDB buffers and every cache are cold, as for a client's first call after Lite starts.</para>
///
/// <para>The parent fails only when a child crashed (no result, or its result names an exception outside the call) or when a served
/// tool has a required parameter with no recipe, so a new tool cannot drop out of the pass. A call over the budget is a MISS in the table and
/// does not fail the fact: this pass only reports (#11715 part 1). It runs only when <c>PM_TIMING_HARNESS</c> is <c>1</c>, and writes
/// <c>first-call-budget.json</c> and <c>first-call-budget.md</c> into the folder <c>PM_TIMING_OUT</c> names when it is set.</para>
/// </summary>
[Collection("timing")]
public sealed class LiteFirstCallBudgetHarness
{
    internal const double BudgetMs = 2000;
    private const string ChildBodyName = "FirstCallChildBody";
    private const string ToolEnv = "PM_FIRSTCALL_TOOL";
    private const string StoreEnv = "PM_FIRSTCALL_STORE";
    private const string ServerEnv = "PM_FIRSTCALL_SERVER";
    private const string ServerIdEnv = "PM_FIRSTCALL_SERVER_ID";
    private const string WindowEndEnv = "PM_FIRSTCALL_WINDOW_END";
    private const string ConfigEnv = "PM_FIRSTCALL_CONFIG";
    private const string ResultEnv = "PM_FIRSTCALL_RESULT";
    private static readonly TimeSpan ChildLimit = TimeSpan.FromMinutes(3);

    /// <summary>One tool's first call.</summary>
    internal sealed record Row(string Tool, double Ms, string Status, long Bytes, string? Error, string? Note, bool Live = false, double WallMs = 0, double CopyMs = 0, double BootMs = 0, double SetupMs = 0, Row? Retry = null);

    /// <summary>One timing over the bar, or a call that failed (#11715). A live row is not held to the budget, so it is never re-timed.</summary>
    internal static bool MissedOnce(Row r) => !r.Live && (r.Ms > BudgetMs || r.Status is "timeout" or "crashed" || r.Error is not null);

    /// <summary>
    /// A miss is a row over the bar on its first call AND on its one re-time (#11715): a single row can spike on a shared runner with no code change,
    /// a slow read is slow every time. A row with no re-time is judged on its first call alone.
    /// </summary>
    internal static bool IsMiss(Row r) => MissedOnce(r) && (r.Retry is null || IsMiss(r.Retry));

    /// <summary>The rows whose child crashed, first calls and re-times alike (#11875): a re-time that crashed gave no second timing, so the pass must fail on it.</summary>
    internal static string[] CrashedRows(IEnumerable<Row> rows)
    {
        var crashed = new List<string>();
        foreach (var r in rows)
        {
            if (r.Status == "crashed") crashed.Add($"{r.Tool}: {r.Error}");
            if (r.Retry is { Status: "crashed" }) crashed.Add($"{r.Tool} (re-time): {r.Retry.Error}");
        }

        return [.. crashed];
    }

    /// <summary>A row that is not a timing (#11875): the call errored, timed out or crashed, so its milliseconds say nothing.</summary>
    internal static bool IsNotATiming(Row r) => r.Status is "timeout" or "crashed" or "exception" or "error" || r.Error is not null;

    /// <summary>
    /// After the timed pass, times every row that missed once more (#11715), the same way it was timed the first time: <paramref name="again"/> returns a
    /// fresh child on a fresh copy of the store with the same arguments, or null for a row it has no call for. A row under the bar is never re-timed.
    /// </summary>
    internal static async Task<List<Row>> RetimeMissesAsync(IReadOnlyList<Row> rows, Func<Row, Task<Row>?> again)
    {
        var result = new List<Row>(rows.Count);
        foreach (var row in rows)
        {
            var retry = MissedOnce(row) ? again(row) : null;
            result.Add(retry is null ? row : row with { Retry = await retry });
        }

        return result;
    }

    /* ═══════════════════════════ the parent ═══════════════════════════ */

    [Fact]
    public async Task EveryServedReadTool_FirstCallInAFreshProcess_IsTimedAgainstTheSeededStore()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Set PM_TIMING_HARNESS=1 to run the #11715 first-call pass.");
        var ct = TestContext.Current.CancellationToken;

        var root = Path.Combine(Path.GetTempPath(), "pm-firstcall-" + Guid.NewGuid().ToString("N")[..8]);
        /* #11715: the store is seeded ONCE, into this template folder, and every child runs on its own copy of the folder (see RunChildAsync), so
           the seed's minutes are paid once and not per tool, and each child still opens a file no process has read, as a first call after a start does. */
        var dataRoot = Path.Combine(root, "template");
        Directory.CreateDirectory(dataRoot);
        var rows = new List<Row>();
        var noRecipe = new List<string>();
        try
        {
            /* The pass's own start is the end of the seeded window: the archive cut follows the real clock, so a far-off end would misplace the archived day. A seed that throws fails the pass. */
            var end = DateTime.UtcNow;
            var seedStarted = Stopwatch.StartNew();
            var seeded = await LiteSpeedBudgetStore.SeedAsync(dataRoot, end, ct);
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"Seeded the template store once in {seedStarted.Elapsed.TotalSeconds:0} s (insert {seeded.InsertSeconds:0} s, archive {seeded.ArchiveSeconds:0} s). Each tool runs on a copy of it."));

            var tools = await ListServedToolsAsync(root, ct);
            Assert.True(tools.Count > 60, $"only {tools.Count} tools are served with the writes off: the listing is wrong");

            /* PM_FIRSTCALL_ONLY (a comma list of tool names) narrows a run to those tools, for re-timing one read. Unset, the pass covers every served tool. */
            var only = Environment.GetEnvironmentVariable("PM_FIRSTCALL_ONLY")?.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            /* The plan is fixed before the first child runs, so a cancelled pass can say how many of how many tools it got through. */
            var plan = new List<string>();
            foreach (var (tool, required) in tools.OrderBy(t => FreshOnly.Contains(t.Key) ? 0 : 1).ThenBy(t => t.Key, StringComparer.Ordinal))
            {
                if (only is { Length: > 0 } && !only.Contains(tool, StringComparer.Ordinal)) continue;
                var missing = required.Where(p => !Recipes.ContainsKey(p.Name)).Select(p => p.Name).ToArray();
                if (missing.Length > 0)
                {
                    noRecipe.Add($"{tool}: {string.Join(", ", missing)}");
                    continue;
                }

                plan.Add(tool);
            }

            try
            {
                foreach (var tool in plan)
                {
                    var probePlan = Environment.GetEnvironmentVariable("PM_PROBE_PLAN")?.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
                    if (probePlan is { Length: > 0 })
                    {
                        for (var i = 0; i < probePlan.Length; i++)
                        {
                            var item = probePlan[i].Split(':');
                            s_probeCores = item[0];
                            s_probeToggle = item.Length > 1 ? item[1] : "none";
                            s_probeTry = $"try{i + 1}-cores{item[0]}-{s_probeToggle}";
                            var r = await RunChildAsync(tool, root, seeded, end, ct);
                            Console.WriteLine("KEEP: " + s_probeTry + " " + ProgressLine(i + 1, probePlan.Length, r));
                        }

                        continue;
                    }

                    var row = await RunChildAsync(tool, root, seeded, end, ct);
                    rows.Add(row);
                    /* #11715: one line per tool as its child returns, so a pass the step timeout cancels shows how far it got and which tool was slow. */
                    Console.WriteLine(ProgressLine(rows.Count, plan.Count, row));
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                /* The step timeout sends Ctrl+C: keep what was timed so far (#11715), then let the cancel fail the test as before. */
                Report(rows, noRecipe, plan.Count, partial: true);
                throw;
            }

            /* #11715: a tool that missed is timed once more, and misses only if it misses both times. */
            var timed = await RetimeMissesAsync(rows, r => RunChildAsync(r.Tool, root, seeded, end, ct));
            rows.Clear();
            rows.AddRange(timed);
            Console.WriteLine($"Re-timed {rows.Count(r => r.Retry is not null)} tools that missed the first time.");
            Report(rows, noRecipe, plan.Count, partial: false);
            var crashed = CrashedRows(rows);
            Assert.True(noRecipe.Count == 0, "a served tool has a required parameter with no recipe in Recipes (add one, keyed by the parameter name):" + Environment.NewLine + string.Join(Environment.NewLine, noRecipe));
            Assert.True(crashed.Length == 0, "a child process crashed:" + Environment.NewLine + string.Join(Environment.NewLine, crashed));
        }
        finally
        {
            try { Directory.Delete(root, recursive: true); }
            catch (IOException) { /* best-effort cleanup of the temp store */ }
            catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
        }
    }

    /// <summary>
    /// Tools that list only a collection the store holds as current (#11715): get_running_jobs hides a snapshot older than three missed cycles, 10 minutes at the
    /// shipped cadence (RunningJobsCurrency.Cutoff), and a full pass runs for about 20 minutes after the seed. They run first, so the seeded snapshot is current.
    /// </summary>
    private static readonly HashSet<string> FreshOnly = new(StringComparer.Ordinal) { "get_running_jobs" };

    /// <summary>Starts the real host over an empty store and asks it for its tools, with the writes off: the names and each one's required parameters.</summary>
    private static async Task<Dictionary<string, List<(string Name, string Type)>>> ListServedToolsAsync(string root, CancellationToken ct)
    {
        var folder = Path.Combine(root, "listing");
        Directory.CreateDirectory(folder);
        using var duck = new DuckDbInitializer(Path.Combine(folder, "monitor.duckdb"));
        await duck.InitializeAsync();
        await using var running = await RunningHost.StartAsync(duck, folder);
        var result = new Dictionary<string, List<(string Name, string Type)>>(StringComparer.Ordinal);
        foreach (var tool in await running.Client.ListToolsAsync(cancellationToken: ct))
        {
            var required = RequiredOf(tool.JsonSchema);
            result[tool.Name] = required;
        }

        return result;
    }

    /// <summary>
    /// The paths of one child run, with nothing left in them by an earlier run of the same tool (#11875). The config folder holds the servers.json the
    /// child's ServerManager saved when it added the seeded server, so a second child over the same folder loads that server and its own AddServer is
    /// refused as "already monitored" (ServerManager.AddServer, #4789): the re-time threw before its timed call and reported 0 ms, crashed, every time.
    /// A result file from the first run would also be read back as the second run's answer if the second child wrote none.
    /// </summary>
    internal static (string ResultFile, string ConfigDir, string CopyDir) PrepareRunPaths(string root, string tool)
    {
        var resultFile = Path.Combine(root, "result-" + tool + ".json");
        var configDir = Path.Combine(root, "config-" + tool);
        var copyDir = Path.Combine(root, "copy-" + tool);
        if (File.Exists(resultFile)) File.Delete(resultFile);
        if (Directory.Exists(configDir)) Directory.Delete(configDir, recursive: true);
        Directory.CreateDirectory(configDir);
        return (resultFile, configDir, copyDir);
    }

    private static string s_probeTry = "";
    private static string s_probeCores = "0";
    private static string s_probeToggle = "none";

    private static async Task<Row> RunChildAsync(string tool, string root, LiteSpeedBudgetStore.Seeded seeded, DateTime end, CancellationToken ct)
    {
        var (resultFile, configDir, copyDir) = PrepareRunPaths(root, tool);
        var copyWatch = Stopwatch.StartNew();
        CopyFolder(Path.GetDirectoryName(seeded.StorePath)!, copyDir);
        var copyMs = copyWatch.Elapsed.TotalMilliseconds;
        seeded = seeded with { StorePath = Path.Combine(copyDir, Path.GetFileName(seeded.StorePath)) };

        var host = Environment.ProcessPath!;
        var psi = new ProcessStartInfo { FileName = host, RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
        if (string.Equals(Path.GetFileNameWithoutExtension(host), "dotnet", StringComparison.OrdinalIgnoreCase))
            psi.ArgumentList.Add(typeof(LiteFirstCallBudgetHarness).Assembly.Location);
        psi.ArgumentList.Add("-method");
        psi.ArgumentList.Add("*" + nameof(LiteFirstCallBudgetHarness) + "." + ChildBodyName);
        psi.Environment["PM_TIMING_HARNESS"] = "1";
        psi.Environment[ToolEnv] = tool;
        psi.Environment[StoreEnv] = seeded.StorePath;
        psi.Environment[ServerEnv] = seeded.StorageName;
        psi.Environment[ServerIdEnv] = seeded.ServerId.ToString(CultureInfo.InvariantCulture);
        psi.Environment[WindowEndEnv] = end.ToString("o", CultureInfo.InvariantCulture);
        psi.Environment[ConfigEnv] = configDir;
        psi.Environment[ResultEnv] = resultFile;
        psi.Environment["PM_PROBE_TRY"] = s_probeTry;
        psi.Environment["PM_PROBE_CORES"] = s_probeCores;
        psi.Environment["PM_PROBE_TOGGLE"] = s_probeToggle;

        try
        {
            /* The wall time runs from the process start to its exit, so the process start and the test discovery show beside the timed call. */
            var wall = Stopwatch.StartNew();
            var row = await RunChildProcessAsync(psi, tool, resultFile, ct);
            return row with { WallMs = wall.Elapsed.TotalMilliseconds, CopyMs = copyMs };
        }
        finally
        {
            /* The copy is this child's own: remove it so the folder does not hold a copy of the store for every tool at once. */
            try { Directory.Delete(copyDir, recursive: true); }
            catch (IOException) { /* best-effort, the root is removed at the end */ }
            catch (UnauthorizedAccessException) { /* best-effort */ }
        }
    }

    private static async Task<Row> RunChildProcessAsync(ProcessStartInfo psi, string tool, string resultFile, CancellationToken ct)
    {
        using var child = Process.Start(psi)!;
        var stdout = child.StandardOutput.ReadToEndAsync(CancellationToken.None);
        var stderr = child.StandardError.ReadToEndAsync(CancellationToken.None);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(ChildLimit);
        try
        {
            await child.WaitForExitAsync(limit.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            child.Kill(true);
            return new Row(tool, ChildLimit.TotalMilliseconds, "timeout", 0, $"the call did not answer in {ChildLimit.TotalMinutes:0} minutes and the child was stopped", null);
        }
        catch (OperationCanceledException)
        {
            /* The pass itself was cancelled: do not leave this child running over its copy. */
            child.Kill(true);
            throw;
        }

        var output = await stdout + await stderr;
        if (!File.Exists(resultFile))
        {
            var tail = string.Join(" | ", output.Split('\n').Select(l => l.Trim()).Where(l => l.Length > 0).TakeLast(6));
            return new Row(tool, 0, "crashed", 0, $"no result file, exit {child.ExitCode}: {Truncate(tail, 400)}", null);
        }

        return JsonSerializer.Deserialize<Row>(await File.ReadAllTextAsync(resultFile, ct), JsonOptions)!;
    }

    /// <summary>Copies the seeded folder (the store file and the archive files beside it) for one child.</summary>
    private static void CopyFolder(string source, string target)
    {
        Directory.CreateDirectory(target);
        foreach (var file in Directory.GetFiles(source))
            File.Copy(file, Path.Combine(target, Path.GetFileName(file)));
        foreach (var folder in Directory.GetDirectories(source))
            CopyFolder(folder, Path.Combine(target, Path.GetFileName(folder)));
    }

    private static readonly JsonSerializerOptions JsonOptions = new() { PropertyNameCaseInsensitive = true, WriteIndented = true };

    private static string Truncate(string value, int max) => value.Length <= max ? value : value[..max];

    /// <summary>The line printed as each child returns: tool, the timed call, the child's whole wall time, the copy before it, the status.</summary>
    internal static string ProgressLine(int done, int planned, Row r) =>
        string.Create(CultureInfo.InvariantCulture, $"[{done}/{planned}] {r.Tool}: call {r.Ms:0} ms, child wall {r.WallMs:0} ms, copy {r.CopyMs:0} ms, boot {r.BootMs:0} ms, setup {r.SetupMs:0} ms, {r.Status}{(r.Error is null ? "" : " (" + Truncate(r.Error, 120) + ")")}");

    private static void Report(List<Row> rows, List<string> noRecipe, int planned, bool partial)
        => WriteReport(rows, noRecipe, planned, partial, Environment.GetEnvironmentVariable("PM_TIMING_OUT"));

    internal static void WriteReport(List<Row> rows, List<string> noRecipe, int planned, bool partial, string? outDir)
    {
        var sorted = rows.OrderByDescending(r => r.Ms).ToList();
        bool Miss(Row r) => IsMiss(r);
        var misses = sorted.Count(Miss);
        var live = sorted.Count(r => r.Live);
        var hollow = sorted.Where(IsHollow).Select(r => r.Tool).ToList();
        var table = new StringBuilder();
        if (partial)
        {
            table.AppendLine($"PARTIAL: the pass was cancelled after {rows.Count} of {planned} tools. The rows below are the ones that finished.");
            table.AppendLine();
        }

        table.AppendLine($"First call of each served Lite MCP read tool, fresh process, seeded 7-day store. Budget {BudgetMs:0} ms.");
        table.AppendLine();
        table.AppendLine($"Tools called: {rows.Count}. Misses: {misses}. Re-timed once because the first call missed: {rows.Count(r => r.Retry is not null)}. Live, not held to the budget: {live}. Tools with no recipe: {noRecipe.Count}. Answers with no data (Status empty, unavailable, not_collected, precondition or invalid, not counted as misses): {hollow.Count}.");
        if (hollow.Count > 0)
        {
            table.AppendLine();
            table.AppendLine("Answers with no data: " + string.Join(", ", hollow));
        }

        table.AppendLine();
        table.AppendLine("| Tool | ms | Child wall ms | Copy ms | Budget | Status | Bytes | Note |");
        table.AppendLine("|---|---:|---:|---:|---|---|---:|---|");
        foreach (var r in sorted)
        {
            var note = r.Error is not null ? r.Error : r.Note ?? "";
            if (r.Retry is not null)
            {
                var retryText = IsNotATiming(r.Retry)
                    ? string.Create(CultureInfo.InvariantCulture, $"re-time gave no timing, status {r.Retry.Status}{(r.Retry.Error is null ? "" : ": " + Truncate(r.Retry.Error, 200))}")
                    : string.Create(CultureInfo.InvariantCulture, $"re-timed once: {r.Retry.Ms:0} ms{(IsMiss(r.Retry) ? ", a miss both times" : ", under the bar, not a miss")}");
                note = (note.Length > 0 ? note + ". " : "") + "over the bar on the first call, " + retryText;
            }
            table.AppendLine(string.Create(CultureInfo.InvariantCulture, $"| {r.Tool} | {r.Ms:0} | {r.WallMs:0} | {r.CopyMs:0} | {(r.Live ? "live, not held to the budget" : Miss(r) ? "MISS" : "ok")} | {r.Status} | {r.Bytes} | {note.Replace('|', '/').Replace('\n', ' ')} |"));
        }

        foreach (var n in noRecipe) table.AppendLine($"| {n} | | | | NO RECIPE | | | |");
        var text = table.ToString();
        Console.WriteLine(text);
        if (outDir is { Length: > 0 })
        {
            Directory.CreateDirectory(outDir);
            File.WriteAllText(Path.Combine(outDir, "first-call-budget.md"), text);
            File.WriteAllText(Path.Combine(outDir, "first-call-budget.json"),
                JsonSerializer.Serialize(new { budget_ms = BudgetMs, partial, planned, tools = rows.Count, misses, live, hollow = hollow.Count, hollow_tools = hollow, no_recipe = noRecipe, rows = sorted }, JsonOptions));
        }
    }

    /// <summary>
    /// An answer that says there was no data (#11715): a time over the budget on it proves nothing about the read, so it is named on the
    /// summary line. It is not a miss. Some are right for the seeded server (it is not Azure, has no availability group), the rest are a gap in the seed.
    /// </summary>
    internal static bool IsHollow(Row r) => r.Status is "empty" or "unavailable" or "not_collected" or "precondition" or "invalid";

    /* ═══════════════════════════ the child ═══════════════════════════ */

    /// <summary>The body each child process runs. A normal run skips it: nothing sets <see cref="ToolEnv"/>.</summary>
    [Fact]
    public async Task FirstCallChildBody()
    {
        var tool = Environment.GetEnvironmentVariable(ToolEnv);
        Assert.SkipWhen(string.IsNullOrEmpty(tool), "runs only as the child of the #11715 first-call pass");
        var resultFile = Environment.GetEnvironmentVariable(ResultEnv)!;
        var ct = TestContext.Current.CancellationToken;
        /* Boot: the process start to this body (the runtime, the test discovery over the whole assembly). Setup: this body to the timed call (the store open, the host, the tool list). Both are outside the timer. */
        var bootMs = (DateTime.Now - Process.GetCurrentProcess().StartTime).TotalMilliseconds;
        SinceBodyStart.Restart();
        if (int.TryParse(Environment.GetEnvironmentVariable("PM_PROBE_CORES"), out var cores) && cores > 0)
            Process.GetCurrentProcess().ProcessorAffinity = (IntPtr)((1L << cores) - 1);

        Row row;
        try
        {
            row = await TimeOneCallAsync(tool!, ct);
            PerformanceMonitorLite.Analysis.PerfProbe.Dump(Environment.GetEnvironmentVariable("PM_PROBE_TRY") ?? "");
        }
        catch (Exception ex)
        {
            row = new Row(tool!, 0, "crashed", 0, Truncate(ex.GetType().Name + ": " + ex.Message.Split('\n')[0], 400), null);
        }

        row = row with { BootMs = bootMs, SetupMs = SetupMs };
        await File.WriteAllTextAsync(resultFile, JsonSerializer.Serialize(row, JsonOptions), ct);
    }

    /* Child only: the clock from the start of the body, and the time it read just before the timed call. */
    private static readonly Stopwatch SinceBodyStart = new();
    private static double SetupMs;

    private static async Task<Row> TimeOneCallAsync(string tool, CancellationToken ct)
    {
        var storePath = Environment.GetEnvironmentVariable(StoreEnv)!;
        var serverName = Environment.GetEnvironmentVariable(ServerEnv)!;
        var serverId = int.Parse(Environment.GetEnvironmentVariable(ServerIdEnv)!, CultureInfo.InvariantCulture);
        var windowEnd = DateTime.Parse(Environment.GetEnvironmentVariable(WindowEndEnv)!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).ToUniversalTime();
        var configDir = Environment.GetEnvironmentVariable(ConfigEnv)!;

        /* The store is opened through the initializer over monitor.duckdb, as MainWindow opens it at start. */
        using var duck = new DuckDbInitializer(storePath);
        /* #11715: the copy was built by InitializeAsync in the seed, so the child takes it over (the test seam InitializeAsync's own comment names)
           instead of running InitializeAsync again: that rerun checkpoints and rebuilds every index of the 7-day store, 7 of a child's 9 seconds, and
           only warms pages. The timed call is still the first call in a fresh process against a copy no process has used. */
        PreinitializedDuckDb.Adopt(duck);
        await using var running = await RunningHost.StartAsync(duck, configDir, serverName);

        var listed = (await running.Client.ListToolsAsync(cancellationToken: ct)).FirstOrDefault(t => t.Name == tool)
            ?? throw new InvalidOperationException($"{tool} is not served by the host");
        var required = RequiredOf(listed.JsonSchema);
        var facts = await StoreFacts.ReadAsync(duck, serverId, windowEnd, tool, ct);
        var args = new Dictionary<string, object?>(StringComparer.Ordinal);
        var fallbacks = new List<string>();
        foreach (var (name, type) in required)
        {
            var (value, fromStore) = Recipes[name](facts);
            if (!fromStore) fallbacks.Add(name);
            args[name] = Coerce(value, type);
        }

        /* An optional parameter the tool needs to answer at all (#11715): a tool whose only required input is not in its schema, such as a database. */
        if (OptionalArgs.TryGetValue(tool, out var optional))
        {
            foreach (var (name, value) in optional(facts))
                args[name] = value;
        }

        SetupMs = SinceBodyStart.Elapsed.TotalMilliseconds;
        var watch = Stopwatch.StartNew();
        CallToolResult? result = null;
        string? error = null;
        try
        {
            result = await running.Client.CallToolAsync(tool, args, cancellationToken: ct);
        }
        catch (Exception ex)
        {
            error = Truncate(ex.GetType().Name + ": " + ex.Message.Split('\n')[0], 400);
        }

        watch.Stop();
        var ms = watch.Elapsed.TotalMilliseconds;
        var note = fallbacks.Count > 0 ? "recipe fallback, the store had no value for: " + string.Join(", ", fallbacks) : null;
        if (result is null)
            return new Row(tool, ms, "exception", 0, error, note);

        var text = string.Concat(result.Content.OfType<TextContentBlock>().Select(b => b.Text));
        var live = ms > LiveFloorMs && NamesFailedLiveFetch(text);
        if (live) note = (note is null ? "" : note + ". ") + "waited on a live call to the monitored server, which the seeded server does not have";
        var status = StatusOf(text, result.IsError == true);
        if (MessageOf(text) is { } message) note = (note is null ? "" : note + ". ") + Truncate(message, 160);
        return new Row(tool, ms, status, Encoding.UTF8.GetByteCount(text), null, note, live);
    }

    /// <summary>A call that spent more than this on a failed live fetch is shown as live, not held to the budget: the seeded server has no SQL Server behind it, so that wait is not the store's.</summary>
    private const double LiveFloorMs = 1000;

    /// <summary>
    /// Whether the answer says the live fetch from the monitored server failed. The two reads that go live are analyze_query_store_plan (its
    /// error carries the SqlClient connect failure) and get_query_store_regressions (its note names the live plan fetch). The wording is theirs,
    /// so a read that rewords it falls back to a plain miss, which is the safe way to be wrong.
    /// </summary>
    private static bool NamesFailedLiveFetch(string text) =>
        text.Contains("network-related or instance-specific", StringComparison.OrdinalIgnoreCase)
        || text.Contains("live fetch", StringComparison.OrdinalIgnoreCase)
        || text.Contains("live plan fetch", StringComparison.OrdinalIgnoreCase);

    /// <summary>The answer's own <c>message</c> when it carries one (an empty, unavailable or error answer says why), so the table shows what a status stands for.</summary>
    private static string? MessageOf(string text)
    {
        try
        {
            using var doc = JsonDocument.Parse(text);
            return doc.RootElement.ValueKind == JsonValueKind.Object && doc.RootElement.TryGetProperty("message", out var m) && m.ValueKind == JsonValueKind.String
                ? m.GetString()
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string StatusOf(string text, bool isError)
    {
        if (isError) return "error";
        try
        {
            using var doc = JsonDocument.Parse(text);
            if (doc.RootElement.ValueKind == JsonValueKind.Object && doc.RootElement.TryGetProperty("status", out var s) && s.ValueKind == JsonValueKind.String)
                return s.GetString()!;
            return doc.RootElement.ValueKind == JsonValueKind.Object ? "data" : doc.RootElement.ValueKind.ToString().ToLowerInvariant();
        }
        catch (JsonException)
        {
            return "text";
        }
    }

    private static List<(string Name, string Type)> RequiredOf(JsonElement schema)
    {
        var required = new List<(string Name, string Type)>();
        if (schema.ValueKind == JsonValueKind.Object && schema.TryGetProperty("required", out var names) && names.ValueKind == JsonValueKind.Array)
        {
            foreach (var name in names.EnumerateArray().Select(n => n.GetString()!))
            {
                var type = "string";
                if (schema.TryGetProperty("properties", out var props) && props.TryGetProperty(name, out var prop) && prop.TryGetProperty("type", out var t))
                    type = t.ValueKind == JsonValueKind.Array ? t.EnumerateArray().Select(x => x.GetString()).FirstOrDefault(x => x != "null") ?? "string" : t.GetString() ?? "string";
                required.Add((name, type));
            }
        }

        return required;
    }

    private static object? Coerce(string value, string type) => type switch
    {
        "integer" => long.Parse(value, CultureInfo.InvariantCulture),
        "number" => double.Parse(value, CultureInfo.InvariantCulture),
        "boolean" => bool.Parse(value),
        _ => value,
    };

    /* ═══════════════════════════ the recipes ═══════════════════════════ */

    /// <summary>
    /// What a required parameter is filled with, keyed by the PARAMETER NAME (not the tool), so a new tool that asks for a known name is covered.
    /// Each reads its value from the seeded store (<see cref="StoreFacts"/>) and says whether it found one: a value the store did not have is a
    /// fixed fallback and the row's note says so, so a seed that lacks a shape shows in the table. A required parameter with a name that is not
    /// here fails the parent fact (see its remarks).
    /// </summary>
    private static readonly Dictionary<string, Func<StoreFacts, (string Value, bool FromStore)>> Recipes = new(StringComparer.Ordinal)
    {
        ["query_hash"] = f => f.Pick("query_hash", "0x0000000000000000"),
        ["database_name"] = f => f.Pick("database_name", "master"),
        ["plan_id"] = f => f.Pick("plan_id", "1"),
        ["plan_handle"] = f => f.Pick("plan_handle", "0x05000000000000000000000000000000000000000000000000"),
        ["counter_name"] = f => f.Pick("counter_name", "Batch Requests/sec"),
        ["wait_type"] = f => f.Pick("wait_type", "CXPACKET"),
        ["plan_xml"] = f => f.PlanXml(),
        /* The one valid area of find_hotspots and analyze_window is tempdb (their descriptions). */
        ["area"] = _ => ("tempdb", true),
        ["start_utc"] = f => (f.WindowEnd.AddHours(-4).ToString("yyyy-MM-ddTHH:mm:ss'Z'", CultureInfo.InvariantCulture), true),
        ["end_utc"] = f => (f.WindowEnd.ToString("yyyy-MM-ddTHH:mm:ss'Z'", CultureInfo.InvariantCulture), true),
        /* find_tools is a search over the served tool list, so any plain word is a real query. */
        ["query"] = _ => ("memory", true),
        ["server_name"] = f => (f.ServerName, true),
    };

    /// <summary>
    /// Arguments a tool is called with beside its required ones, keyed by TOOL, for a tool that answers <c>invalid</c> without them (#11715): its
    /// schema marks nothing required, but the read needs a database or a rule. The values come from the seeded store like a recipe's.
    /// </summary>
    private static readonly Dictionary<string, Func<StoreFacts, Dictionary<string, object?>>> OptionalArgs = new(StringComparer.Ordinal)
    {
        /* get_object_usage reads one database of the usage snapshots: the one the store holds the most of. */
        ["get_object_usage"] = f => new() { ["database_name"] = f.Pick("usage_database", "SeedDb000").Value },
        /* test_query_tag_rule with no saved rule tests a draft, and the built-in text_tag rule needs no pattern or tag. */
        ["test_query_tag_rule"] = _ => new() { ["field"] = "text_tag" },
    };

    /// <summary>The values the recipes read from the seeded store, read once per child before the timer starts.</summary>
    private sealed class StoreFacts
    {
        private readonly Dictionary<string, string> _values = new(StringComparer.Ordinal);

        public DateTime WindowEnd { get; private init; }
        public string ServerName { get; private init; } = "";

        public (string Value, bool FromStore) Pick(string key, string fallback) =>
            _values.TryGetValue(key, out var v) ? (v, true) : (fallback, false);

        public (string Value, bool FromStore) PlanXml()
        {
            var path = Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", "key_lookup_plan.sqlplan");
            return File.Exists(path) ? (File.ReadAllText(path), true) : ("<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"/>", false);
        }

        public static async Task<StoreFacts> ReadAsync(DuckDbInitializer duck, int serverId, DateTime windowEnd, string tool, CancellationToken ct)
        {
            var facts = new StoreFacts { WindowEnd = windowEnd, ServerName = Environment.GetEnvironmentVariable(ServerEnv)! };
            using var readLock = duck.AcquireReadLock();
            using var connection = duck.CreateConnection();
            await connection.OpenAsync(ct);

            /* The query the store holds the most history of, so query_trend has a real series to read. A table or column the store lacks leaves the value out. */
            await facts.TryReadAsync(connection, ct,
                $"SELECT query_hash, database_name, plan_handle FROM query_stats WHERE server_id = {serverId} AND query_hash IS NOT NULL GROUP BY ALL ORDER BY count(*) DESC LIMIT 1",
                "query_hash", "database_name", "plan_handle");
            /* analyze_query_store_plan takes its database and plan id as a pair from query_store_stats. */
            await facts.TryReadAsync(connection, ct,
                $"SELECT plan_id, database_name FROM query_store_stats WHERE server_id = {serverId} AND plan_id IS NOT NULL GROUP BY ALL ORDER BY count(*) DESC LIMIT 1",
                "plan_id", tool == "analyze_query_store_plan" ? "database_name" : "_database_name");
            await facts.TryReadAsync(connection, ct,
                $"SELECT counter_name FROM perfmon_stats WHERE server_id = {serverId} GROUP BY ALL ORDER BY count(*) DESC LIMIT 1", "counter_name");
            await facts.TryReadAsync(connection, ct,
                $"SELECT wait_type FROM wait_stats WHERE server_id = {serverId} GROUP BY ALL ORDER BY sum(delta_wait_time_ms) DESC NULLS LAST LIMIT 1", "wait_type");
            await facts.TryReadAsync(connection, ct,
                $"SELECT database_name FROM object_usage_snapshots WHERE server_id = {serverId} GROUP BY ALL ORDER BY count(*) DESC LIMIT 1", "usage_database");
            if (!facts._values.ContainsKey("plan_handle"))
            {
                await facts.TryReadAsync(connection, ct,
                    $"SELECT plan_handle FROM procedure_stats WHERE server_id = {serverId} AND plan_handle IS NOT NULL LIMIT 1", "plan_handle");
            }

            return facts;
        }

        private async Task TryReadAsync(DuckDB.NET.Data.DuckDBConnection connection, CancellationToken ct, string sql, params string[] keys)
        {
            try
            {
                using var command = connection.CreateCommand();
                command.CommandText = sql;
                using var reader = await command.ExecuteReaderAsync(ct);
                if (!await reader.ReadAsync(ct)) return;
                for (var i = 0; i < keys.Length; i++)
                {
                    if (!reader.IsDBNull(i))
                        _values[keys[i]] = Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture)!;
                }
            }
            catch (DuckDB.NET.Data.DuckDBException)
            {
                /* The store has no such table or column: the recipe falls back and the row says so. */
            }
        }
    }

    /* ═══════════════════════════ the host ═══════════════════════════ */

    /// <summary>The real <see cref="McpHostService"/> (its registration, call-tool filters and pipeline) over a store, on a loopback port, with a real MCP client over HTTP.</summary>
    private sealed class RunningHost : IAsyncDisposable
    {
        private readonly McpHostService _service;

        private RunningHost(McpHostService service, McpClient client)
        {
            _service = service;
            Client = client;
        }

        public McpClient Client { get; }

        public static async Task<RunningHost> StartAsync(DuckDbInitializer duck, string configDir, string? serverName = null)
        {
            var servers = new ServerManager(configDir);
            if (serverName is not null)
            {
                servers.AddServer(new ServerConnection { ServerName = serverName, DisplayName = serverName });

                /* The seeded server has no SQL Server behind it, and a live read (analyze_query_store_plan, the plan fill of
                   get_query_store_regressions) must fail fast, not wait out a connect. Its host is the seed's storage name, which keys every
                   row, so it cannot be repointed at a loopback port. Measured on the test machine: an unresolvable name waits 15.8 s, and a
                   loopback port with nothing listening waits 2.0 s in a raw TCP connect and 14.6 s in SqlClient (Windows retries a refused
                   connect). So the host is left unconfirmed instead: a second manager over the same servers.json, with no record of confirmed
                   hosts, makes the resolver refuse the connection string before any network call, as it does for a user who has not confirmed
                   a host. */
                servers = new ServerManager(configDir, hostBindingsPath: Path.Combine(configDir, "no-confirmed-hosts", ServerHostBindings.FileName));
            }

            int port;
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            try { port = ((IPEndPoint)listener.LocalEndpoint).Port; }
            finally { listener.Stop(); }

            var service = new McpHostService(
                new LocalDataService(duck),
                servers,
                new MuteRuleService(new DuckDbMuteRuleStore(duck), new AppLoggerAdapter<MuteRuleService>()),
                duck,
                port,
                new DuckDbInvestigationStore(duck),
                bearerToken: null,
                allowTokenlessLoopback: true);
            await service.StartAsync(CancellationToken.None);

            /* The listener comes up after StartAsync returns: wait until the port accepts a connection. */
            for (var attempt = 0; attempt < 200; attempt++)
            {
                try
                {
                    using var probe = new TcpClient();
                    await probe.ConnectAsync(IPAddress.Loopback, port);
                    break;
                }
                catch (SocketException)
                {
                    await Task.Delay(50);
                }
            }

            var transport = new HttpClientTransport(new HttpClientTransportOptions
            {
                Endpoint = new Uri($"http://localhost:{port}/"),
                TransportMode = HttpTransportMode.StreamableHttp,
            });
            var client = await McpClient.CreateAsync(transport);
            return new RunningHost(service, client);
        }

        public async ValueTask DisposeAsync()
        {
            await Client.DisposeAsync();
            await _service.StopAsync(CancellationToken.None);
            _service.Dispose();
        }
    }
}
