/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Calls every served Lite MCP read tool over three stores that hold the same rows: A all live, B with the oldest day in the archive files, C with
/// the oldest six days there. It reports each answer that differs. It prints <c>KEEP: </c> lines, and writes the differing answers to the folder
/// <c>PM_ARCHIVE_COMPARE_OUT</c> names when it is set.
/// </summary>
[Collection(LiteSpeedBudgetStoreCollection.Name)]
public sealed class ArchiveAnswerComparisonTests
{
    private static readonly string? OutDir = Environment.GetEnvironmentVariable("PM_ARCHIVE_COMPARE_OUT");

    private sealed record Difference(string Path, string Left, string Right);

    private sealed record Finding(string Tool, string Args, string Store, List<Difference> Differences);

    [Fact]
    public async Task EveryReadTool_AnswersTheSame_OverLiveRowsAndOverArchivedRows()
    {
        var ct = TestContext.Current.CancellationToken;
        var root = Path.Combine(Path.GetTempPath(), "pm-archive-compare-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(root);
        if (OutDir is not null)
        {
            Directory.CreateDirectory(OutDir);
            /* The app log says which path a plan regression read took. */
            AppLogger.SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Debug);
            AppLogger.Initialize(OutDir);
        }

        /* The archive cut follows the real clock, so the window ends close to now, at a minute between 10 and 50. */
        var now = DateTime.UtcNow;
        var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        if (end.Minute < 10) end = end.AddMinutes(-(end.Minute + 11));
        else if (end.Minute > 50) end = end.AddMinutes(50 - end.Minute);

        try
        {
            var archivedDays = new[] { 0, 1, 6 };
            var labels = new[] { "A", "B", "C" };
            var stores = new List<DuckDbInitializer>();
            var hosts = new List<LiteFirstCallBudgetHarness.RunningHost>();
            var summary = new List<string>();
            try
            {
                LiteSpeedBudgetStore.Seeded? first = null;
                for (var i = 0; i < 3; i++)
                {
                    var seeded = await LiteSpeedBudgetStore.SeedAsync(Path.Combine(root, labels[i]), end, 0.02, ct, archivedDays[i]);
                    first ??= seeded;
                    summary.Add($"store {labels[i]}: {seeded.ArchiveFileCount} archive files, {seeded.ArchivePasses} passes, archive {seeded.ArchiveSeconds:0} s");
                    var duck = new DuckDbInitializer(seeded.StorePath);
                    stores.Add(duck);
                    await duck.InitializeAsync();
                    var config = Path.Combine(root, "config-" + labels[i]);
                    Directory.CreateDirectory(config);
                    hosts.Add(await LiteFirstCallBudgetHarness.RunningHost.StartAsync(duck, config, seeded.StorageName));
                }

                Export(stores[0], end);
                await CompareAsync(hosts.Select(h => h.Client).ToArray(), stores[0], first!, end, summary, ct);
            }
            finally
            {
                foreach (var h in hosts) await h.DisposeAsync();
                foreach (var s in stores) s.Dispose();
            }
        }
        finally
        {
            try { Directory.Delete(root, recursive: true); }
            catch (IOException) { /* best-effort cleanup of the temp stores */ }
            catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
        }
    }

    private static async Task CompareAsync(McpClient[] clients, DuckDbInitializer liveStore, LiteSpeedBudgetStore.Seeded seeded, DateTime end, List<string> summary, CancellationToken ct)
    {
        var tools = (await clients[0].ListToolsAsync(cancellationToken: ct))
            /* get_slow_mcp_calls lists this run's own calls. analyze_server writes findings, so it goes last. */
            .Where(t => t.Name != "get_slow_mcp_calls")
            .OrderBy(t => t.Name == "analyze_server" ? 1 : 0).ThenBy(t => t.Name, StringComparer.Ordinal).ToList();
        var facts = ReadFacts(liveStore, seeded.ServerId);
        var findings = new List<Finding>();
        var errors = new List<string>();
        var noData = new List<string>();
        var volatileNames = new SortedSet<string>(StringComparer.Ordinal);
        int calls = 0, withData = 0;

        foreach (var tool in tools)
        {
            var toolData = 0;
            string? database = null;
            string lastStatus = "";
            var queue = new Queue<Dictionary<string, object?>>(ArgumentSets(tool, facts, end));
            var databaseSetsAdded = false;
            while (queue.TryDequeue(out var args))
            {
                calls++;
                var argText = string.Join(" ", args.Where(a => a.Key != "plan_xml").Select(a => a.Key + "=" + a.Value));
                var answers = await CallAllAsync(clients, tool.Name, args, ct);
                lastStatus = StatusOf(answers[0]);
                if (lastStatus == "error") errors.Add($"{tool.Name} {argText}: {Cut(answers[0], 160)}");
                if (HasData(answers[0]))
                {
                    toolData++;
                    withData++;
                    database ??= Regex.Match(answers[0], "\"database_name\":\\s*\"(SeedDb[^\"]+)\"") is { Success: true } m ? m.Groups[1].Value : null;
                }

                if (answers[1] != answers[0] || answers[2] != answers[0])
                {
                    var again = await CallAllAsync(clients, tool.Name, args, ct);
                    var volatilePaths = Diff(answers[0], again[0]).Select(d => d.Path).ToHashSet(StringComparer.Ordinal);
                    foreach (var path in volatilePaths) volatileNames.Add(tool.Name + Regex.Replace(path, @"\[\d+\]", "[]"));
                    for (var i = 1; i < 3; i++)
                    {
                        var repeated = Diff(again[0], again[i]).Select(d => d.Path).ToHashSet(StringComparer.Ordinal);
                        var real = Diff(answers[0], answers[i]).Where(d => repeated.Contains(d.Path) && !volatilePaths.Contains(d.Path)).ToList();
                        if (real.Count == 0) continue;
                        findings.Add(new Finding(tool.Name, argText, i == 1 ? "B" : "C", real));
                        Save($"{tool.Name}-{calls}-A.json", argText + "\n" + answers[0]);
                        Save($"{tool.Name}-{calls}-{(i == 1 ? "B" : "C")}.json", argText + "\n" + answers[i]);
                    }
                }

                if (Totals.Contains(tool.Name)) Save($"total-{tool.Name}-{calls}.json", argText + "\n" + answers[0]);

                if (queue.Count == 0 && !databaseSetsAdded && database is not null && Has(tool, "database_name") && !args.ContainsKey("database_name"))
                {
                    databaseSetsAdded = true;
                    foreach (var set in DatabaseSets(tool, database, facts, end)) queue.Enqueue(set);
                }
            }

            if (toolData == 0) noData.Add($"{tool.Name}({lastStatus})");
        }

        var lines = new List<string>
        {
            string.Create(CultureInfo.InvariantCulture, $"end {end:yyyy-MM-dd HH:mm}, {tools.Count} tools, {calls} calls, {withData} with data on A, {findings.Count} answers differ, {errors.Count} errors"),
        };
        lines.AddRange(summary);
        lines.Add("no data: " + string.Join(", ", noData));
        lines.AddRange(errors.Take(5).Select(e => "error: " + e));
        foreach (var group in findings.GroupBy(f => f.Tool))
        {
            /* One line a tool and kind of difference: the first field that differs, without its row numbers. */
            foreach (var kind in group.GroupBy(f => Regex.Replace(f.Differences[0].Path, @"\[\d+\]", "[]")).Take(3))
            {
                var f = kind.First();
                var d = f.Differences[0];
                lines.Add($"{f.Tool} x{kind.Count()} {f.Args} {d.Path} A={Cut(d.Left, 50)} {f.Store}={Cut(d.Right, 50)} ({f.Differences.Count} fields)");
            }
        }

        var all = new StringBuilder();
        foreach (var f in findings)
        {
            all.AppendLine($"{f.Tool} | {f.Args} | A against {f.Store} | {f.Differences.Count} fields");
            foreach (var d in f.Differences.DistinctBy(d => Regex.Replace(d.Path, @"\[\d+\]", "[]")).Take(12))
                all.AppendLine($"    {d.Path} A={Cut(d.Left, 80)} {f.Store}={Cut(d.Right, 80)}");
        }

        Save("differences.txt", all.ToString());
        Save("volatile.txt", string.Join("\n", volatileNames));
        Save("summary.txt", string.Join("\n", lines));
        Console.WriteLine();
        foreach (var line in lines.Take(58)) Console.WriteLine("KEEP: " + Cut(line, line.StartsWith("no data", StringComparison.Ordinal) ? 1500 : 330));
        Assert.True(withData > 200, $"only {withData} calls answered with data: the comparison proves nothing");
    }

    /// <summary>The tools whose answers are checked against the rows themselves.</summary>
    private static readonly HashSet<string> Totals = new(StringComparer.Ordinal)
    {
        "get_wait_stats", "get_top_queries_by_cpu", "get_top_procedures_by_cpu", "get_query_store_top", "get_file_io_stats", "get_cpu_utilization", "get_memory_stats",
        "get_blocking_stats", "get_blocked_process_reports", "get_deadlocks", "get_perfmon_stats", "get_object_usage", "get_daily_summary",
    };

    /// <summary>Store A's rows of the tables behind <see cref="Totals"/>, one CSV a table, without the long texts.</summary>
    private static void Export(DuckDbInitializer store, DateTime end)
    {
        if (OutDir is null) return;
        Save("end.txt", Utc(end));
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        foreach (var table in new[]
                 {
                     "wait_stats", "query_stats", "procedure_stats", "query_store_stats", "file_io_stats", "cpu_utilization_stats", "memory_stats", "blocked_process_reports",
                     "deadlocks", "perfmon_stats", "object_usage_deltas", "object_usage_snapshots",
                 })
        {
            using var command = connection.CreateCommand();
            command.CommandText = "COPY (SELECT COLUMNS(c -> NOT regexp_matches(c, '(_xml|_text|_graph)$')) FROM " + table + ") TO '" +
                                  Path.Combine(OutDir, "rows-" + table + ".csv").Replace('\\', '/') + "' (HEADER, DELIMITER ',')";
            command.ExecuteNonQuery();
        }
    }

    private static void Save(string name, string text)
    {
        if (OutDir is not null) File.WriteAllText(Path.Combine(OutDir, name), text);
    }

    private static string Cut(string text, int max) => (text.Length <= max ? text : text[..max]).ReplaceLineEndings(" ");

    /* ═══════════════════════════ the calls ═══════════════════════════ */

    private static async Task<string[]> CallAllAsync(McpClient[] clients, string tool, Dictionary<string, object?> args, CancellationToken ct)
    {
        /* get_object_usage keeps its evidence by server and database, not by store, so it is asked one store at a time with the kept answers dropped. */
        if (tool == "get_object_usage")
        {
            var answers = new string[clients.Length];
            for (var i = 0; i < clients.Length; i++)
            {
                ClearObjectUsageCache();
                answers[i] = await CallAsync(clients[i], tool, args, ct);
            }

            return answers;
        }

        return await Task.WhenAll(clients.Select(c => CallAsync(c, tool, args, ct)));
    }

    private static void ClearObjectUsageCache()
    {
        var cache = typeof(McpObjectUsageTools).GetField("s_cache", BindingFlags.NonPublic | BindingFlags.Static)!.GetValue(null)!;
        var entries = (IDictionary)cache.GetType().GetField("_entries", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(cache)!;
        entries.Clear();
    }

    private static async Task<string> CallAsync(McpClient client, string tool, Dictionary<string, object?> args, CancellationToken ct)
    {
        try
        {
            var result = await client.CallToolAsync(tool, args, cancellationToken: ct);
            return string.Concat(result.Content.OfType<TextContentBlock>().Select(b => b.Text));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return JsonSerializer.Serialize(new { status = "error", message = ex.Message });
        }
    }

    private static bool Has(McpClientTool tool, string parameter) =>
        tool.JsonSchema.TryGetProperty("properties", out var p) && p.TryGetProperty(parameter, out _);

    private static string Utc(DateTime t) => t.ToString("yyyy-MM-ddTHH:mm:ss'Z'", CultureInfo.InvariantCulture);

    private static IEnumerable<Dictionary<string, object?>> ArgumentSets(McpClientTool tool, Dictionary<string, string> facts, DateTime end)
    {
        var required = Required(tool, facts, end);
        /* The middle of the span B archived, and the middle of the span C archived. */
        var asOfs = new[] { null, Utc(end.AddDays(-6.5)), Utc(end.AddDays(-4)) };

        if (tool.Name == "analyze_window")
        {
            foreach (var (from, to) in new[] { (-4d, 0d), (-24d, 0d), (-168d, -144d), (-120d, -96d), (-168d, 0d) })
                yield return new(required) { ["start_utc"] = Utc(end.AddHours(from)), ["end_utc"] = Utc(end.AddHours(to)) };
            yield break;
        }

        if (Has(tool, "summary_date"))
        {
            for (var day = 0; day <= 7; day++)
                yield return new(required) { ["summary_date"] = end.AddDays(-day).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) };
            yield break;
        }

        var (window, values) = Has(tool, "hours_back") ? ("hours_back", new[] { 1, 24, 48, 168 })
            : Has(tool, "days_back") ? ("days_back", new[] { 1, 2, 3, 7 })
            : Has(tool, "trend_hours_back") ? ("trend_hours_back", new[] { 1, 24, 48, 168 })
            : Has(tool, "window_hours") ? ("window_hours", new[] { 1, 24, 168 })
            : ("", new[] { 0 });
        foreach (var asOf in Has(tool, "as_of") ? asOfs : [null])
        {
            foreach (var value in values)
            {
                var set = new Dictionary<string, object?>(required);
                if (window.Length > 0) set[window] = value;
                if (asOf is not null) set["as_of"] = asOf;
                yield return set;
            }

            var cap = Has(tool, "limit") ? "limit" : Has(tool, "top") ? "top" : null;
            if (cap is null || window.Length == 0) continue;
            var capped = new Dictionary<string, object?>(required) { [window] = values[^1], [cap] = 100 };
            if (asOf is not null) capped["as_of"] = asOf;
            yield return capped;
        }
    }

    private static IEnumerable<Dictionary<string, object?>> DatabaseSets(McpClientTool tool, string database, Dictionary<string, string> facts, DateTime end)
    {
        foreach (var (hours, asOf) in new[] { (168, (string?)null), (24, Utc(end.AddDays(-4))), (48, Utc(end.AddDays(-5.5))) })
        {
            var set = Required(tool, facts, end);
            set["database_name"] = database;
            if (Has(tool, "hours_back")) set["hours_back"] = hours;
            if (Has(tool, "trend_hours_back")) set["trend_hours_back"] = hours;
            if (asOf is not null && Has(tool, "as_of")) set["as_of"] = asOf;
            yield return set;
        }
    }

    private static Dictionary<string, object?> Required(McpClientTool tool, Dictionary<string, string> facts, DateTime end)
    {
        var set = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (tool.Name == "get_object_usage") set["database_name"] = facts.GetValueOrDefault("usage_database");
        if (tool.Name == "test_query_tag_rule") set["field"] = "text_tag";
        if (!tool.JsonSchema.TryGetProperty("required", out var names)) return set;
        foreach (var name in names.EnumerateArray().Select(n => n.GetString()!))
        {
            set[name] = name switch
            {
                "area" => "tempdb",
                "query" => "memory",
                "plan_id" => tool.Name == "analyze_query_store_plan" ? facts["qs_plan_id"] : facts["plan_id"],
                "database_name" when tool.Name == "analyze_query_store_plan" => facts["qs_database"],
                "plan_xml" => File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", "key_lookup_plan.sqlplan")),
                "start_utc" => Utc(end.AddHours(-4)),
                "end_utc" => Utc(end),
                "server_name" => LiteSpeedBudgetStore.SeedStorageName,
                _ => facts.GetValueOrDefault(name),
            };
            if (name == "plan_id") set[name] = long.Parse((string)set[name]!, CultureInfo.InvariantCulture);
        }

        return set;
    }

    private static Dictionary<string, string> ReadFacts(DuckDbInitializer duck, int serverId)
    {
        var facts = new Dictionary<string, string>(StringComparer.Ordinal);
        using var readLock = duck.AcquireReadLock();
        using var connection = duck.CreateConnection();
        connection.Open();
        void Read(string sql, params string[] keys)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql.Replace("$id", serverId.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal);
            using var reader = command.ExecuteReader();
            if (!reader.Read()) return;
            for (var i = 0; i < keys.Length; i++)
                if (!reader.IsDBNull(i)) facts[keys[i]] = Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture)!;
        }

        Read("SELECT query_hash, database_name FROM query_stats WHERE server_id = $id AND query_hash IS NOT NULL GROUP BY ALL ORDER BY count(*) DESC, 1, 2 LIMIT 1", "query_hash", "database_name");
        Read("SELECT plan_id, database_name, plan_id FROM query_store_stats WHERE server_id = $id GROUP BY ALL ORDER BY count(*) DESC, 1, 2 LIMIT 1", "qs_plan_id", "qs_database", "plan_id");
        Read("SELECT plan_handle FROM procedure_stats WHERE server_id = $id AND plan_handle IS NOT NULL GROUP BY ALL ORDER BY count(*) DESC, 1 LIMIT 1", "plan_handle");
        Read("SELECT counter_name FROM perfmon_stats WHERE server_id = $id GROUP BY ALL ORDER BY count(*) DESC, 1 LIMIT 1", "counter_name");
        Read("SELECT wait_type FROM wait_stats WHERE server_id = $id GROUP BY ALL ORDER BY sum(delta_wait_time_ms) DESC NULLS LAST, 1 LIMIT 1", "wait_type");
        Read("SELECT database_name FROM object_usage_snapshots WHERE server_id = $id GROUP BY ALL ORDER BY count(*) DESC, 1 LIMIT 1", "usage_database");
        return facts;
    }

    /* ═══════════════════════════ the comparison ═══════════════════════════ */

    private static string StatusOf(string text)
    {
        try
        {
            using var doc = JsonDocument.Parse(text);
            return doc.RootElement.ValueKind == JsonValueKind.Object && doc.RootElement.TryGetProperty("status", out var s) && s.ValueKind == JsonValueKind.String ? s.GetString()! : "data";
        }
        catch (JsonException)
        {
            return "text";
        }
    }

    private static bool HasData(string text)
    {
        if (StatusOf(text) is "empty" or "unavailable" or "not_collected" or "precondition" or "invalid" or "error") return false;
        try
        {
            using var doc = JsonDocument.Parse(text);
            if (doc.RootElement.ValueKind != JsonValueKind.Object) return true;
            var arrays = doc.RootElement.EnumerateObject().Where(p => p.Value.ValueKind == JsonValueKind.Array).ToList();
            return arrays.Count == 0 || arrays.Any(a => a.Value.GetArrayLength() > 0);
        }
        catch (JsonException)
        {
            return text.Length > 0;
        }
    }

    private static List<Difference> Diff(string left, string right)
    {
        var result = new List<Difference>();
        if (left == right) return result;
        try
        {
            using var a = JsonDocument.Parse(left);
            using var b = JsonDocument.Parse(right);
            Walk("", a.RootElement, b.RootElement, result);
        }
        catch (JsonException)
        {
            result.Add(new Difference("(text)", left, right));
        }

        return result;
    }

    private static void Walk(string path, JsonElement a, JsonElement b, List<Difference> result)
    {
        if (a.ValueKind != b.ValueKind)
        {
            result.Add(new Difference(path, a.GetRawText(), b.GetRawText()));
            return;
        }

        switch (a.ValueKind)
        {
            case JsonValueKind.Object:
                var right = b.EnumerateObject().DistinctBy(p => p.Name).ToDictionary(p => p.Name, p => p.Value, StringComparer.Ordinal);
                foreach (var p in a.EnumerateObject())
                {
                    if (right.Remove(p.Name, out var other)) Walk(path + "." + p.Name, p.Value, other, result);
                    else result.Add(new Difference(path + "." + p.Name, p.Value.GetRawText(), "(absent)"));
                }

                foreach (var (name, value) in right) result.Add(new Difference(path + "." + name, "(absent)", value.GetRawText()));
                break;
            case JsonValueKind.Array:
                var (x, y) = (a.GetArrayLength(), b.GetArrayLength());
                if (x != y) result.Add(new Difference(path + ".length", x.ToString(CultureInfo.InvariantCulture), y.ToString(CultureInfo.InvariantCulture)));
                for (var i = 0; i < Math.Min(x, y); i++) Walk($"{path}[{i}]", a[i], b[i], result);
                break;
            case JsonValueKind.Number:
                /* A sum of doubles depends on the order the rows are added in, so the last digits are not a difference. */
                var (m, n) = (a.GetDouble(), b.GetDouble());
                if (Math.Abs(m - n) > 1e-9 * Math.Max(Math.Abs(m), Math.Abs(n))) result.Add(new Difference(path, a.GetRawText(), b.GetRawText()));
                break;
            default:
                if (a.GetRawText() != b.GetRawText()) result.Add(new Difference(path, a.GetRawText(), b.GetRawText()));
                break;
        }
    }
}
