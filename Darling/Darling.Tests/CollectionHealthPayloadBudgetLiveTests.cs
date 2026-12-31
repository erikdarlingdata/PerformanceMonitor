/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4198: get_collection_health has no row to drop (every collector on the server is one row, and a health
/// read must never hide a failing/stale/disabled/erroring one by leaving it off the page), so its default-size
/// cut is per-field instead. This seeds every SQL Server catalog collector - the realistic per-server shape -
/// mostly HEALTHY-and-boring, plus six deliberately NOT-boring rows that must never compact even though five
/// of the six band HEALTHY, and measures the tool method's own UTF-8 byte count. Its own file/seeding per the
/// #4198 common brief: not shared with any other lane's tonight.
/// </summary>
[Collection("live-postgres")]
public sealed class CollectionHealthPayloadBudgetLiveTests
{
    private const string ServerName = "darling-collection-health-budget-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    /// <summary>#12167: how many collectors write a did-not-look note today (the AWS API collectors on a host that is not an RDS endpoint).</summary>
    private const int DidNotLookCollectors = 7;

    /// <summary>#12167: how many of those also hold an older failed run and an older denied run: pg_log_events throws on a missing log-hash key before it checks the host, and pg_deadlocks and pg_plan_capture run their file-read route on any connect where the Aurora probe fails, so they can also be denied before the grant is made.</summary>
    private const int DidNotLookCollectorsWithAFailedRun = 3;

    /// <summary>The text of the older failed run on a mixed row.</summary>
    private const string FailedRunText = "Login failed for user 'darling_monitor'.";

    /// <summary>The text of the older denied run on a mixed row: a PostgreSQL permission sentence, because the three mixed rows stand in for PostgreSQL collectors. The failed run is newer, so this text stays out of the reply.</summary>
    private const string DeniedRunText = "permission denied for function pg_read_file";

    /// <summary>A did-not-look note about as long as the longest one a collector writes, built from the shared words so the gate that reads it matches.</summary>
    private static readonly string DidNotLookNote =
        "this target is not the kind of host this collector reads from, so no request was made to its source and no capture was attempted - "
        + CollectorHealthClassifier.DidNotLookNoteWords;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private readonly ITestOutputHelper _output;
    public CollectionHealthPayloadBudgetLiveTests(ITestOutputHelper output) => _output = output;

    [Fact]
    public async Task DefaultCall_StaysUnderBudget_AndNeverCompactsANonBoringCollector()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live get_collection_health budget test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterServerAsync(connection, ct);

            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            var sqlServerCollectors = CollectorCatalog.All
                .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer && !CollectorAddresses.IsNeededBy(d.Name))
                .Select(d => d.Name)
                .ToArray();
            Assert.True(sqlServerCollectors.Length > 30, "expected a realistic SQL Server catalog width");

            /* six collectors that must NEVER compact, five of them despite banding HEALTHY: */
            var neverCompact = new[] { "wait_stats", "memory_grant_stats", "query_store_health", "database_scoped_config", "plan_cache_stats", "tempdb_stats" };
            Assert.All(neverCompact, name => Assert.Contains(name, sqlServerCollectors));

            foreach (var name in sqlServerCollectors)
            {
                switch (name)
                {
                    case "wait_stats":
                        /* FAILING band: recent ERROR runs, never a success, so HealthStatus itself excludes it. */
                        for (var i = 0; i < 5; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 6), "ERROR", 120, null,
                                "Login failed for user 'darling_monitor'.", ct);
                        break;

                    case "memory_grant_stats":
                        /* WARNING band via a 30% error rate - HealthStatus alone would already exclude this
                           one, but it also exercises errors > 0 beside a fresh fresh success. */
                        for (var i = 0; i < 7; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 20 - 1), "SUCCESS", 80, 40, null, ct);
                        for (var i = 0; i < 3; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 30 - 2), "ERROR", 90, null, "Timeout expired.", ct);
                        break;

                    case "query_store_health":
                        /* HEALTHY band (a fresh success, 0 current errors) but PermissionDeniedCount > 0 from
                           an OLDER denial this window - the case HealthStatus alone would miss and the reason
                           IsCollectionHealthCompactEligible checks PermissionDeniedCount directly. */
                        await InsertLogRowAsync(connection, name, now.AddDays(-6), "PERMISSIONS", 50, null,
                            "permission denied for function pg_read_file", ct);
                        await InsertLogRowAsync(connection, name, now.AddDays(-6).AddHours(-1), "PERMISSIONS", 50, null,
                            "permission denied for function pg_read_file", ct);
                        for (var i = 0; i < 4; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 12), "SUCCESS", 60, 12, null, ct);
                        break;

                    case "database_scoped_config":
                        /* HEALTHY band, RowsStored = 0, and NOT an event collector - FormatOutputFinding's
                           "needs a look" reading, which a compact row must never hide. */
                        for (var i = 0; i < 8; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 18), "SUCCESS", 30, 0, null, ct);
                        break;

                    case "deadlocks":
                        /* Event collector at rest: RowsStored = 0 but IsEventCollector is true, so this one
                           SHOULD compact - the boring-empty case #1852/#3754 protect deliberately as healthy. */
                        for (var i = 0; i < 8; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 18), "SUCCESS", 15, 0, null, ct);
                        break;

                    case "plan_cache_stats":
                        /* #4198 follow-up: HEALTHY band (a fresh, productive success) but SessionMissingCount > 0
                           - runs whose XE session was missing. Classify() never takes the count as a parameter, so
                           nothing about HealthStatus hints at it; IsCollectionHealthCompactEligible checks it
                           directly, which is why this row must fail the predicate on session_missing ALONE. */
                        for (var i = 0; i < 2; i++)
                            await InsertLogRowAsync(connection, name, now.AddDays(-1).AddHours(-i), "SESSION_MISSING", 40, null, null, ct);
                        for (var i = 0; i < 6; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 24 - 1), "SUCCESS", 100 + i * 15, 50 + i * 5, null, ct);
                        break;

                    case "tempdb_stats":
                        /* #4198 follow-up: HEALTHY band (1/250 = 0.4% abandon rate, under the 0.5% WARNING
                           cutoff) but AbandonedCount > 0 - a cycle the wall-clock budget gave up on, storing
                           nothing and advancing no watermark. IsCollectionHealthCompactEligible checks the COUNT,
                           not the rate, so this row fails it on abandoned ALONE even though Classify() reads it
                           HEALTHY. */
                        await InsertLogRowAsync(connection, name, now.AddHours(-3), "ABANDONED", 120000, null, null, ct);
                        for (var i = 0; i < 249; i++)
                            await InsertLogRowAsync(connection, name, now.AddMinutes(-i * 15 - 5), "SUCCESS", 90, 20, null, ct);
                        break;

                    default:
                        /* The realistic majority: plainly healthy and productive. */
                        for (var i = 0; i < 6; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 24 - 1), "SUCCESS", 100 + i * 15, 50 + i * 5, null, ct);
                        break;
                }
            }

            var defaultJson = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName);
            var defaultBytes = Encoding.UTF8.GetByteCount(defaultJson);
            var fullJson = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true);
            var fullBytes = Encoding.UTF8.GetByteCount(fullJson);
            _output.WriteLine($"get_collection_health: default {defaultBytes:N0} bytes, full_detail=true {fullBytes:N0} bytes, budget {McpResponseBudget.DefaultBytes:N0}.");

            /* #4198 ruling item 6: a default call must land at 80% of the budget or less, to leave room for a
               larger fleet than this fixture's collectors. Expressed off McpResponseBudget.DefaultBytes, the
               same expression Lite's CollectionHealthPayloadBudgetToolTests uses, so the two SKUs' ceilings can
               never drift apart by one being hand-typed and the other derived. */
            var ceiling = McpResponseBudget.DefaultBytes * 4 / 5;
            Assert.True(defaultBytes <= ceiling,
                $"default get_collection_health is {defaultBytes:N0} bytes, over the {ceiling:N0}-byte (80% of {McpResponseBudget.DefaultBytes:N0}) ceiling.");
            Assert.True(defaultBytes < fullBytes, "the default call should be smaller than full_detail=true.");

            using var defaultDoc = JsonDocument.Parse(defaultJson);
            var defaultRows = defaultDoc.RootElement.GetProperty("collectors").EnumerateArray()
                .ToDictionary(r => r.GetProperty("collector").GetString()!, r => r);
            Assert.Equal(sqlServerCollectors.Length, defaultRows.Count);

            foreach (var name in neverCompact)
            {
                Assert.True(defaultRows[name].TryGetProperty("errors", out _), $"{name} must keep at least partial detail by default (it is not boring-healthy).");
                Assert.False(defaultRows[name].TryGetProperty("compact", out _), $"{name} must not be marked compact.");
                /* #4198's second tier: a row that needs a look gets partial_detail, never the full ~30-field
                   shape, and never the compact marker -- reusing `compact` here would teach a `compact != true`
                   scan to skip a row that needs a look, exactly what #4268's marker exists to prevent. */
                Assert.True(defaultRows[name].TryGetProperty("partial_detail", out var partial) && partial.GetBoolean(),
                    $"{name} must carry partial_detail: true.");
                Assert.False(defaultRows[name].TryGetProperty("avg_duration_ms", out _),
                    $"{name} is over budget by default and should not carry full-detail-only fields like avg_duration_ms.");
            }

            /* #4198 follow-up: a HEALTHY row failing the predicate on session-missing runs, abandoned cycles, or
               a denial that a later success cleared must still say WHY in the partial shape - not just that
               something needs a look. Each reason field is nonzero/non-null on the row whose only issue it is. */
            Assert.True(defaultRows["plan_cache_stats"].GetProperty("session_missing").GetInt64() > 0,
                "plan_cache_stats' only issue is session-missing runs; the partial row must say how many.");
            Assert.True(defaultRows["tempdb_stats"].GetProperty("abandoned").GetInt64() > 0,
                "tempdb_stats' only issue is abandoned cycles; the partial row must say how many.");
            Assert.Equal(JsonValueKind.String, defaultRows["query_store_health"].GetProperty("last_denied_at").ValueKind);

            Assert.True(defaultRows["deadlocks"].TryGetProperty("compact", out var deadlocksCompact) && deadlocksCompact.GetBoolean(),
                "an event collector resting at zero rows should compact.");
            Assert.True(defaultRows.Values.Count(r => r.TryGetProperty("compact", out _)) >= sqlServerCollectors.Length - neverCompact.Length,
                "every boring-healthy collector should compact.");

            using var fullDoc = JsonDocument.Parse(fullJson);

            /* #6180: full_detail asks for ~30 fields on every collector, which is past the response target on a store this size.
               It still answers within the target: the leading whole rows that fit, with the cut counted and the way to the rest named. */
            Assert.True(fullBytes <= McpResponseBudget.DefaultBytes,
                $"full_detail get_collection_health is {fullBytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");
            Assert.True(fullDoc.RootElement.GetProperty("truncated").GetBoolean(), "full_detail on this store is over the budget, so it must say it was cut.");
            Assert.Equal(defaultRows.Count, fullDoc.RootElement.GetProperty("collectors_total").GetInt32());
            Assert.Equal(fullDoc.RootElement.GetProperty("collectors").GetArrayLength(), fullDoc.RootElement.GetProperty("collectors_returned").GetInt32());
            Assert.True(fullDoc.RootElement.GetProperty("collectors_returned").GetInt32() < defaultRows.Count);
            Assert.Contains("without full_detail", fullDoc.RootElement.GetProperty("size_note").GetString(), StringComparison.Ordinal);
            Assert.False(defaultDoc.RootElement.GetProperty("truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, defaultDoc.RootElement.GetProperty("size_note").ValueKind);

            Assert.All(fullDoc.RootElement.GetProperty("collectors").EnumerateArray(), r =>
            {
                Assert.False(r.TryGetProperty("compact", out _), "full_detail=true must serve every field on every row.");
                Assert.False(r.TryGetProperty("partial_detail", out _), "full_detail=true must serve every field on every row, not the leaner shape.");
            });

            var note = defaultDoc.RootElement.GetProperty("collector_detail_note").GetString();
            Assert.Contains($"of {sqlServerCollectors.Length} collector", note, StringComparison.Ordinal);
            Assert.Contains($"{neverCompact.Length} need a look", note, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #5748, Darling's twin of Lite's <c>McpReadToolBudgetTests.CollectionHealthWorstCaseAnswersUnder75PercentOfTheBudget</c>:
    /// every SQL Server collector needs a look, so no row compacts and every one is a partial_detail row: the worst case for the
    /// number of non-compact rows, and each collector added moves it up by one row. Three rows also hold an older failed run and an
    /// older denied run, and they stand in for PostgreSQL collectors. A partial row leaves out every key whose value is null, false
    /// or 0, so the answer stays at or under 75% of the default budget (24,576 B). The fixture does not widen a row further: a long
    /// error text, a recovered note, or a denial on the other rows is not seeded here.
    /// </summary>
    [Fact]
    public async Task WorstCase_EveryCollectorNeedsALook_AnswersUnder75PercentOfTheBudget()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live get_collection_health budget test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterServerAsync(connection, ct);

            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            var sqlServerCollectors = CollectorCatalog.All
                .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer && !CollectorAddresses.IsNeededBy(d.Name))
                .Select(d => d.Name)
                .ToArray();

            /* #12167: seven rows are did-not-look collectors, on the longest names. Their newest run is a SUCCESS that stored nothing and
               carries the note, so each of those rows holds last_note, note_count and a zero-row finding. The first three, the longest
               names, keep a failed run and a denied run under that newest run. */
            var byNameLength = sqlServerCollectors.OrderByDescending(n => n.Length).ThenBy(n => n, StringComparer.Ordinal).ToArray();
            for (var rank = 0; rank < byNameLength.Length; rank++)
            {
                var name = byNameLength[rank];
                var didNotLook = rank < DidNotLookCollectors;
                var canFail = !didNotLook || rank < DidNotLookCollectorsWithAFailedRun;
                for (var s = 0; s < 10; s++)
                {
                    var failed = canFail && s % 6 == 0 && !(didNotLook && s == 0);
                    var denied = didNotLook && canFail && s == 7;
                    await InsertLogRowAsync(connection, name, now.AddMinutes(-5 * s), failed ? "ERROR" : denied ? "PERMISSIONS" : "SUCCESS", 100 + s,
                        failed || denied ? null : didNotLook ? 0 : 50 + s,
                        failed ? FailedRunText : denied ? DeniedRunText : didNotLook ? DidNotLookNote : null, ct);
                }
            }

            var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName);
            var bytes = Encoding.UTF8.GetByteCount(json);
            var breakdown = CollectionHealthBreakdown(json);
            _output.WriteLine(breakdown);

            /* The fixture only measures the did-not-look rows if the read carried their notes. */
            using var worstCaseDoc = JsonDocument.Parse(json);
            var notedRows = worstCaseDoc.RootElement.GetProperty("collectors").EnumerateArray()
                .Count(r => r.TryGetProperty("last_note", out var lastNote) && lastNote.GetString() == DidNotLookNote);
            Assert.True(notedRows == DidNotLookCollectors, $"{DidNotLookCollectors} rows should carry the did-not-look note, {notedRows} do.");

            /* The rows with a failed run are mixed: each also reports its errors and its last denied run. */
            var mixedRows = worstCaseDoc.RootElement.GetProperty("collectors").EnumerateArray()
                .Where(r => r.TryGetProperty("last_note", out var lastNote) && lastNote.GetString() == DidNotLookNote
                    && r.TryGetProperty("errors", out var errors) && errors.GetInt64() > 0)
                .ToArray();
            Assert.True(mixedRows.Length == DidNotLookCollectorsWithAFailedRun, $"{DidNotLookCollectorsWithAFailedRun} rows should carry the note and errors, {mixedRows.Length} do.");
            var deniedMixedRows = mixedRows.Count(r => r.TryGetProperty("last_denied_at", out _));
            Assert.True(deniedMixedRows == DidNotLookCollectorsWithAFailedRun, $"{DidNotLookCollectorsWithAFailedRun} mixed rows should carry last_denied_at, {deniedMixedRows} do.");

            Assert.True(bytes <= McpResponseBudget.DefaultBytes * 3 / 4,
                $"get_collection_health's worst case answered {bytes:N0} B, over 75% of the {McpResponseBudget.DefaultBytes:N0} B budget (#5748). {breakdown}");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#12204: a made-up error text longer than the 500-character preview, so a failing row is as wide as a partial row gets.</summary>
    private static readonly string LongFailedRunText = string.Concat(Enumerable.Repeat("a made up failure sentence with plain words ", 14));

    /// <summary>
    /// #12204: every SQL Server collector, by need. The collector that sorts first is healthy and compacts. The collector that sorts last and
    /// every other collector but four hold failing runs with <paramref name="failedText"/> (three of them also a denied run, and all of them a
    /// did-not-look note on the seven longest names), and those four only carry the did-not-look note. Returns the names of each group.
    /// </summary>
    private static async Task<(HashSet<string> Failing, HashSet<string> NeedsLook, HashSet<string> Healthy)> SeedByNeedAsync(
        NpgsqlConnection connection, string failedText, DateTime now, System.Threading.CancellationToken ct)
    {
        var ordered = CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer && !CollectorAddresses.IsNeededBy(d.Name))
            .Select(d => d.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();
        var healthy = ordered[0];
        var failingLast = ordered[^1];
        var others = ordered.Skip(1).SkipLast(1).OrderByDescending(n => n.Length).ThenBy(n => n, StringComparer.Ordinal).ToArray();

        var failing = new HashSet<string>(StringComparer.Ordinal) { failingLast };
        var needsLook = new HashSet<string>(StringComparer.Ordinal);
        for (var rank = 0; rank < others.Length; rank++)
        {
            var didNotLook = rank < DidNotLookCollectors;
            var canFail = !didNotLook || rank < DidNotLookCollectorsWithAFailedRun;
            (canFail ? failing : needsLook).Add(others[rank]);
            await SeedRunsAsync(connection, others[rank], didNotLook, canFail, failedText, now, ct);
        }

        await SeedRunsAsync(connection, failingLast, didNotLook: false, canFail: true, failedText, now, ct);
        for (var i = 0; i < 6; i++)
            await InsertLogRowAsync(connection, healthy, now.AddHours(-i * 24 - 1), "SUCCESS", 100 + i * 15, 50 + i * 5, null, ct);

        return (failing, needsLook, new HashSet<string>(StringComparer.Ordinal) { healthy });
    }

    /// <summary>The worst-case seed of one collector (#5748, #12167): ten runs five minutes apart, an ERROR run on the first and the seventh unless the collector only did not look.</summary>
    private static async Task SeedRunsAsync(
        NpgsqlConnection connection, string name, bool didNotLook, bool canFail, string failedText, DateTime now, System.Threading.CancellationToken ct)
    {
        for (var s = 0; s < 10; s++)
        {
            var failed = canFail && s % 6 == 0 && !(didNotLook && s == 0);
            var denied = didNotLook && canFail && s == 7;
            await InsertLogRowAsync(connection, name, now.AddMinutes(-5 * s), failed ? "ERROR" : denied ? "PERMISSIONS" : "SUCCESS", 100 + s,
                failed || denied ? null : didNotLook ? 0 : 50 + s,
                failed ? failedText : denied ? DeniedRunText : didNotLook ? DidNotLookNote : null, ct);
        }
    }

    /// <summary>
    /// #12204: a reply over the budget keeps the rows that need a look and names the rows it leaves off. Every collector but one holds failing
    /// runs with a long error text, so the reply is over 32,768 B and is cut. The collector that sorts first is healthy and the one that sorts
    /// last is failing. The reply stays inside the budget, says it was cut, counts and names every row once, and leaves a healthy row off before
    /// any row that needs a look.
    /// </summary>
    [Fact]
    public async Task OverBudget_KeepsTheRowsThatNeedALook_AndNamesTheRowsLeftOff()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live get_collection_health budget test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterServerAsync(connection, ct);
            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            var (failing, needsLook, healthy) = await SeedByNeedAsync(connection, LongFailedRunText, now, ct);

            var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName);
            var bytes = Encoding.UTF8.GetByteCount(json);
            _output.WriteLine($"over-budget get_collection_health: {bytes:N0} bytes, budget {McpResponseBudget.DefaultBytes:N0}.");
            Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"a cut reply is {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");

            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            Assert.True(root.GetProperty("truncated").GetBoolean(), "the seeded store is over the budget, so the reply must say it was cut.");

            var kept = root.GetProperty("collectors").EnumerateArray().Select(r => r.GetProperty("collector").GetString()!).ToArray();
            var omitted = root.GetProperty("collectors_omitted").EnumerateArray().Select(n => n.GetString()!).ToArray();
            _output.WriteLine($"kept {kept.Length}, left off {omitted.Length}, total {root.GetProperty("collectors_total").GetInt32()}.");

            Assert.NotEmpty(omitted);
            Assert.Equal(kept.Length, root.GetProperty("collectors_returned").GetInt32());
            Assert.Equal(root.GetProperty("collectors_total").GetInt32(), root.GetProperty("collectors_returned").GetInt32() + omitted.Length);
            Assert.Equal(failing.Count + needsLook.Count + healthy.Count, kept.Length + omitted.Length);
            Assert.Empty(kept.Intersect(omitted, StringComparer.Ordinal));
            Assert.Equal(omitted.Length, omitted.Distinct(StringComparer.Ordinal).Count());
            Assert.Equal(JsonValueKind.String, root.GetProperty("size_note").ValueKind);

            /* The healthy row that sorts first goes before every row that needs a look. A row with a failing run is left off only once every row
               that does not fail is gone, and a row that needs a look only once every healthy row is gone. */
            Assert.Contains(healthy.Single(), omitted);
            Assert.DoesNotContain(kept, n => healthy.Contains(n));
            Assert.True(!omitted.Any(failing.Contains) || kept.All(failing.Contains),
                "a row with a failing run is left off while a row that does not fail is kept.");
            Assert.True(!omitted.Any(needsLook.Contains) || !kept.Any(healthy.Contains),
                "a row that needs a look is left off while a healthy row is kept.");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12204: a full_detail reply is over the budget on any store this width, and its cut uses the same need, read from each row's state: the
    /// rows that need a look stay and only healthy rows are left off, though they sort first and last and the rows that need a look sort in between.
    /// </summary>
    [Fact]
    public async Task OverBudgetFullDetail_LeavesOffOnlyHealthyRows_AndNamesThem()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live get_collection_health budget test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterServerAsync(connection, ct);
            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            var sqlServerCollectors = CollectorCatalog.All
                .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer && !CollectorAddresses.IsNeededBy(d.Name))
                .Select(d => d.Name)
                .ToArray();

            /* Four collectors that need a look and that sort in the middle and late: a failing band, a denial a later success did not clear,
               a missing session and a zero-row snapshot that is not an event collector. Every other collector is healthy and compacts. */
            var needsLook = new[] { "wait_stats", "query_store_health", "plan_cache_stats", "database_scoped_config" };
            Assert.All(needsLook, name => Assert.Contains(name, sqlServerCollectors));
            foreach (var name in sqlServerCollectors)
            {
                switch (name)
                {
                    case "wait_stats":
                        for (var i = 0; i < 5; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 6), "ERROR", 120, null, FailedRunText, ct);
                        break;

                    case "query_store_health":
                        await InsertLogRowAsync(connection, name, now.AddDays(-6), "PERMISSIONS", 50, null, DeniedRunText, ct);
                        for (var i = 0; i < 4; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 12), "SUCCESS", 60, 12, null, ct);
                        break;

                    case "plan_cache_stats":
                        for (var i = 0; i < 2; i++)
                            await InsertLogRowAsync(connection, name, now.AddDays(-1).AddHours(-i), "SESSION_MISSING", 40, null, null, ct);
                        for (var i = 0; i < 6; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 24 - 1), "SUCCESS", 100 + i * 15, 50 + i * 5, null, ct);
                        break;

                    case "database_scoped_config":
                        for (var i = 0; i < 8; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 18), "SUCCESS", 30, 0, null, ct);
                        break;

                    default:
                        for (var i = 0; i < 6; i++)
                            await InsertLogRowAsync(connection, name, now.AddHours(-i * 24 - 1), "SUCCESS", 100 + i * 15, 50 + i * 5, null, ct);
                        break;
                }
            }

            var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true);
            var bytes = Encoding.UTF8.GetByteCount(json);
            _output.WriteLine($"over-budget full_detail get_collection_health: {bytes:N0} bytes, budget {McpResponseBudget.DefaultBytes:N0}.");
            Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"a cut reply is {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");

            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            Assert.True(root.GetProperty("truncated").GetBoolean(), "full_detail on this store is over the budget, so the reply must say it was cut.");
            var kept = root.GetProperty("collectors").EnumerateArray().Select(r => r.GetProperty("collector").GetString()!).ToArray();
            var omitted = root.GetProperty("collectors_omitted").EnumerateArray().Select(n => n.GetString()!).ToArray();

            Assert.NotEmpty(omitted);
            Assert.Equal(kept.Length, root.GetProperty("collectors_returned").GetInt32());
            Assert.Equal(sqlServerCollectors.Length, kept.Length + omitted.Length);
            Assert.Empty(kept.Intersect(omitted, StringComparer.Ordinal));
            Assert.All(needsLook, name => Assert.Contains(name, kept));
            Assert.Empty(omitted.Intersect(needsLook, StringComparer.Ordinal));

            /* #12837: the web page's read has no reply budget, so it lists every collector and every run it asked for. */
            var web = await WebReadAsync(postgres, "get_collection_health", ct);
            Assert.False(web.GetProperty("truncated").GetBoolean());
            Assert.Equal(sqlServerCollectors.Length, web.GetProperty("collectors").GetArrayLength());

            var mcpLog = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionLog(postgres, ServerName, hours_back: 168, limit: 200, full_text: true)).RootElement;
            var webLog = await WebReadAsync(postgres, "get_collection_log", ct);
            Assert.True(mcpLog.GetProperty("runs_returned").GetInt32() < webLog.GetProperty("runs_returned").GetInt32());
            Assert.Equal(webLog.GetProperty("runs_total").GetInt32(), webLog.GetProperty("runs_returned").GetInt32() + Math.Max(0, webLog.GetProperty("runs_total").GetInt32() - 200));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task<JsonElement> WebReadAsync(NpgsqlDataSource postgres, string read, System.Threading.CancellationToken ct)
    {
        var context = new Microsoft.AspNetCore.Http.DefaultHttpContext { RequestAborted = ct };
        context.Request.QueryString = new Microsoft.AspNetCore.Http.QueryString("?server=" + Uri.EscapeDataString(ServerName) + "&hours=168");
        return JsonDocument.Parse(await DarlingWebEndpoints.BuildReadDispatch()[read](context, postgres, null!)).RootElement;
    }

    /// <summary>
    /// #12204: a reply that fits carries no <c>collectors_omitted</c>, says it was not cut, counts every seeded row and lists its rows in
    /// collector-name order, the order the store reads them in.
    /// </summary>
    [Fact]
    public async Task AReplyThatFits_HasNoOmittedNames_AndKeepsNameOrder()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live get_collection_health budget test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterServerAsync(connection, ct);
            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            var (failing, needsLook, healthy) = await SeedByNeedAsync(connection, FailedRunText, now, ct);
            var names = failing.Concat(needsLook).Concat(healthy).ToArray();

            /* The store's own collector-name order, from the same database the read orders in. */
            var storeOrder = new List<string>();
            using (var order = new NpgsqlCommand("SELECT n FROM unnest($1::text[]) AS t(n) ORDER BY n", connection))
            {
                order.Parameters.AddWithValue(names);
                using var reader = await order.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                    storeOrder.Add(reader.GetString(0));
            }

            var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName);
            Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);

            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            Assert.False(root.GetProperty("truncated").GetBoolean());
            Assert.False(root.TryGetProperty("collectors_omitted", out _), "a reply that fits names no rows left off.");
            Assert.Equal(root.GetProperty("collectors_total").GetInt32(), root.GetProperty("collectors_returned").GetInt32());
            Assert.Equal(names.Length, root.GetProperty("collectors_total").GetInt32());

            var rows = root.GetProperty("collectors").EnumerateArray().ToArray();
            Assert.Equal(storeOrder.ToArray(), rows.Select(r => r.GetProperty("collector").GetString()!).ToArray());
            Assert.True(rows.Single(r => healthy.Contains(r.GetProperty("collector").GetString()!)).TryGetProperty("compact", out _),
                "the seeded healthy collector compacts, so it is a row of the healthy group.");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#12214: how many collectors fail with a long error text in the cut-order fixtures: few enough that those rows fit the budget on their own, with room left for some of the rows after them.</summary>
    private const int FailingRowsBeforeTheCut = 26;

    /// <summary>#12214: how one collector's runs are seeded for the cut-order tests.</summary>
    private enum CutRole
    {
        /// <summary>Succeeds with rows stored: the row compacts.</summary>
        Healthy,

        /// <summary>Fails with a long error text.</summary>
        Failing,

        /// <summary>Succeeds with nothing stored and a did-not-look note.</summary>
        DidNotLook,

        /// <summary>Succeeds with nothing stored and no note: a zero the finding explains when the collector's zero is its normal answer (#9086).</summary>
        ExplainedZero,

        /// <summary>Succeeded days ago and has not run since: a band other than HEALTHY with no error and no denial.</summary>
        Stopped,
    }

    private static string[] SqlServerCollectorNames() =>
        CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer && !CollectorAddresses.IsNeededBy(d.Name))
            .Select(d => d.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

    /// <summary>The seed of one collector in a cut-order fixture (#12214).</summary>
    private static async Task SeedRoleAsync(
        NpgsqlConnection connection, string collector, CutRole role, DateTime now, System.Threading.CancellationToken ct)
    {
        switch (role)
        {
            case CutRole.Failing:
                await SeedRunsAsync(connection, collector, didNotLook: false, canFail: true, LongFailedRunText, now, ct);
                break;

            case CutRole.DidNotLook:
                await SeedRunsAsync(connection, collector, didNotLook: true, canFail: false, LongFailedRunText, now, ct);
                break;

            case CutRole.ExplainedZero:
                for (var s = 0; s < 10; s++)
                    await InsertLogRowAsync(connection, collector, now.AddMinutes(-5 * s), "SUCCESS", 100 + s, 0, null, ct);
                break;

            case CutRole.Stopped:
                for (var i = 0; i < 6; i++)
                    await InsertLogRowAsync(connection, collector, now.AddDays(-5).AddMinutes(-5 * i), "SUCCESS", 100 + i * 15, 50 + i * 5, null, ct);
                break;

            case CutRole.Healthy:
                for (var i = 0; i < 6; i++)
                    await InsertLogRowAsync(connection, collector, now.AddHours(-i * 24 - 1), "SUCCESS", 100 + i * 15, 50 + i * 5, null, ct);
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(role), role, null);
        }
    }

    /// <summary>#12214: the rank a row seeded as <paramref name="role"/> has, which is the group the fixture stands for.</summary>
    private static int ExpectedCutRank(CutRole role) => role switch
    {
        CutRole.Healthy => McpResponseBudget.CutHealthy,
        CutRole.Failing => McpResponseBudget.CutFailing,
        CutRole.DidNotLook => McpResponseBudget.CutNeedsLook,
        CutRole.ExplainedZero => McpResponseBudget.CutExplainedZero,
        CutRole.Stopped => McpResponseBudget.CutNotHealthy,
        _ => throw new ArgumentOutOfRangeException(nameof(role), role, null),
    };

    /// <summary>
    /// #12214: seeds <paramref name="roles"/> (collector, role) on a fresh server, checks that every seeded row ranks as its role says, reads the
    /// reply, which must be over the budget and cut, and hands the names of the rows kept and the rows left off to <paramref name="assert"/>.
    /// </summary>
    private async Task SeedAndAssertCutReplyAsync(
        IReadOnlyCollection<(string Collector, CutRole Role)> roles, Action<string[], string[]> assert)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live get_collection_health budget test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterServerAsync(connection, ct);
            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            foreach (var (collector, role) in roles)
                await SeedRoleAsync(connection, collector, role, now, ct);

            /* The cut order is only the one under test when each row is in the state its role names, so the tool's own rank of each seeded row is checked first. */
            var seeded = await DarlingDataReader.GetCollectionHealthAsync(
                postgres, ServerId, DateTime.UtcNow.AddHours(-PerformanceMonitor.Darling.Service.ReadWindowBand.CollectionHealthHours), ct);
            foreach (var (collector, role) in roles)
            {
                var actual = DarlingMcpDataTools.CollectionHealthCutRank(seeded.Single(r => string.Equals(r.CollectorName, collector, StringComparison.Ordinal)));
                Assert.True(actual == ExpectedCutRank(role), $"{collector} is seeded as {role} and ranks {actual}, not {ExpectedCutRank(role)}.");
            }

            var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName);
            var bytes = Encoding.UTF8.GetByteCount(json);
            _output.WriteLine($"over-budget get_collection_health: {bytes:N0} bytes, budget {McpResponseBudget.DefaultBytes:N0}.");
            Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"a cut reply is {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");

            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            Assert.True(root.GetProperty("truncated").GetBoolean(), "the seeded store is over the budget, so the reply must say it was cut.");
            var kept = root.GetProperty("collectors").EnumerateArray().Select(r => r.GetProperty("collector").GetString()!).ToArray();
            var omitted = root.GetProperty("collectors_omitted").EnumerateArray().Select(n => n.GetString()!).ToArray();
            Assert.Equal(roles.Count, kept.Length + omitted.Length);

            assert(kept, omitted);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12214: over the budget, a zero the finding explains (#9086) is left off before a did-not-look row, whatever their names. The explained
    /// zeros are the catalog's collectors whose zero is their normal answer, and the first of them sorts before most of the did-not-look rows,
    /// which take the latest names, so a cut by name alone would keep it and leave a later did-not-look row off. The first row is healthy and the
    /// next rows fail with a long error text and fit the budget on their own. The cut reaches the did-not-look rows, and by then every explained
    /// zero is gone.
    /// </summary>
    [Fact]
    public async Task OverBudget_LeavesOffExplainedZerosBeforeDidNotLookRows_WhateverTheirNames()
    {
        var ordered = SqlServerCollectorNames();
        var healthy = ordered[0];
        var explainedZero = ordered.Skip(1)
            .Where(n => CollectorHealthClassifier.IsZeroNormalCollector(n) && !CollectorHealthClassifier.IsEventCollector(n))
            .ToArray();
        Assert.NotEmpty(explainedZero);
        var rest = ordered.Skip(1).Except(explainedZero).ToArray();
        var failing = rest.Take(FailingRowsBeforeTheCut).ToArray();
        var didNotLook = rest.Skip(FailingRowsBeforeTheCut).ToArray();
        Assert.Contains(didNotLook, n => string.CompareOrdinal(n, explainedZero[0]) > 0);

        await SeedAndAssertCutReplyAsync(
            new[] { (healthy, CutRole.Healthy) }
                .Concat(explainedZero.Select(n => (n, CutRole.ExplainedZero)))
                .Concat(failing.Select(n => (n, CutRole.Failing)))
                .Concat(didNotLook.Select(n => (n, CutRole.DidNotLook)))
                .ToArray(),
            (kept, omitted) =>
            {
                Assert.Contains(healthy, omitted);
                Assert.All(failing, name => Assert.Contains(name, kept));
                Assert.Contains(omitted, n => didNotLook.Contains(n));
                Assert.All(explainedZero, name => Assert.Contains(name, omitted));
            });
    }

    /// <summary>
    /// #12214: over the budget, a row with an error is kept while a row in a band other than HEALTHY with no error and no denial (a collector that
    /// stopped running) is left off. The stopped row ranks <see cref="McpResponseBudget.CutNotHealthy"/> and sorts before every row with an error, so
    /// a cut by name alone would keep it and leave a row with an error off.
    /// </summary>
    [Fact]
    public async Task OverBudget_KeepsRowsWithErrors_BeforeAStoppedRow()
    {
        var ordered = SqlServerCollectorNames();
        var healthy = ordered[0];
        var stopped = ordered[1];
        var failing = ordered.Skip(2).ToArray();

        await SeedAndAssertCutReplyAsync(
            new[] { (healthy, CutRole.Healthy), (stopped, CutRole.Stopped) }
                .Concat(failing.Select(n => (n, CutRole.Failing)))
                .ToArray(),
            (kept, omitted) =>
            {
                Assert.Contains(stopped, omitted);
                Assert.All(kept, name => Assert.Contains(name, failing));
                Assert.Contains(omitted, n => failing.Contains(n));
            });
    }

    /// <summary>The byte breakdown #5748 asked for: partial rows, split into key names, null/false/0 values and the
    /// rest, and the bytes outside the rows.</summary>
    private static string CollectionHealthBreakdown(string json)
    {
        using var doc = JsonDocument.Parse(json);
        long rows = 0, keyNames = 0, defaultKeys = 0, defaults = 0, other = 0;
        var count = 0;
        string? sample = null;
        foreach (var row in doc.RootElement.GetProperty("collectors").EnumerateArray())
        {
            if (!row.TryGetProperty("partial_detail", out _)) continue;
            count++;
            rows += Encoding.UTF8.GetByteCount(row.GetRawText());
            sample ??= row.GetRawText();
            foreach (var prop in row.EnumerateObject())
            {
                var value = prop.Value;
                var key = Encoding.UTF8.GetByteCount(prop.Name) + 4;
                keyNames += key;
                var raw = Encoding.UTF8.GetByteCount(value.GetRawText());
                var isDefault = value.ValueKind is JsonValueKind.Null or JsonValueKind.False
                    || (value.ValueKind == JsonValueKind.Number && value.GetDouble() == 0);
                if (isDefault) { defaults += raw; defaultKeys += key; } else other += raw;
            }
        }
        var total = Encoding.UTF8.GetByteCount(json);
        return $"total {total:N0} B; {count} partial rows {rows:N0} B (key names+punctuation {keyNames:N0}, of which on null/false/0 values {defaultKeys:N0}; null/false/0 values {defaults:N0}; other values {other:N0}); outside the rows {total - rows:N0} B; sample row {sample}";
    }

    /// <summary>
    /// #4620: whenever a row says <c>regressed_from_productive</c>, it carries the sentence that explains it,
    /// on the default shape and on full_detail alike. Until this issue the partial shape carried the flag
    /// with no sentence, so a WARNING row whose only issue was a regression said nothing about why. Seeds one
    /// row of each regression shape through the real read: a dense collector three zero-row runs after its
    /// last productive one (memory_grant_stats, which has rows whether or not anything runs, so #6453 leaves it out of the activity-sourced set), an activity-only collector 73 hours after its last productive run
    /// (job_history), and a skip regression (wait_stats, PERMISSIONS on every run since it last stored rows).
    /// Beside them, an activity-only collector only 71 hours quiet (waiting_tasks) reads HEALTHY and compacts,
    /// where before #4620 it banded WARNING.
    /// </summary>
    [Fact]
    public async Task ARegressedRow_CarriesItsSentence_OnEveryRowShape()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live get_collection_health row-shape test.");
        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterServerAsync(connection, ct);
            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);

            /* Dense: productive every hour until an hour ago, then three zero-row successes. */
            for (var i = 1; i <= 6; i++)
                await InsertLogRowAsync(connection, "memory_grant_stats", now.AddHours(-i), "SUCCESS", 80, 40, null, ct);
            for (var i = 1; i <= 3; i++)
                await InsertLogRowAsync(connection, "memory_grant_stats", now.AddMinutes(-i), "SUCCESS", 20, 0, null, ct);

            /* Activity-only, last productive 73 hours ago, then hourly zero-row successes the service watched (#7242: the bar is
               observed time, so sparse runs would not count): 73 observed hours, flagged. */
            await InsertLogRowAsync(connection, "job_history", now.AddHours(-74), "SUCCESS", 80, 12, null, ct);
            await InsertLogRowAsync(connection, "job_history", now.AddHours(-73), "SUCCESS", 80, 12, null, ct);
            for (var hoursAgo = 72; hoursAgo >= 1; hoursAgo--)
                await InsertLogRowAsync(connection, "job_history", now.AddHours(-hoursAgo), "SUCCESS", 20, 0, null, ct);
            await InsertLogRowAsync(connection, "job_history", now.AddHours(-0.05), "SUCCESS", 20, 0, null, ct);

            /* Activity-only, last productive 71 hours ago, four zero-row successes since: HEALTHY. */
            await InsertLogRowAsync(connection, "waiting_tasks", now.AddHours(-72), "SUCCESS", 80, 3, null, ct);
            await InsertLogRowAsync(connection, "waiting_tasks", now.AddHours(-71), "SUCCESS", 80, 3, null, ct);
            foreach (var hoursAgo in new[] { 70.0, 48.0, 24.0, 0.05 })
                await InsertLogRowAsync(connection, "waiting_tasks", now.AddHours(-hoursAgo), "SUCCESS", 20, 0, null, ct);

            /* The skip class (#3819): productive, then PERMISSIONS on every run since. */
            for (var i = 3; i <= 5; i++)
                await InsertLogRowAsync(connection, "wait_stats", now.AddHours(-i), "SUCCESS", 80, 40, null, ct);
            for (var i = 1; i <= 2; i++)
                await InsertLogRowAsync(connection, "wait_stats", now.AddHours(-i), "PERMISSIONS", 20, null, "VIEW SERVER STATE permission was denied", ct);

            var defaultJson = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName);
            var fullJson = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true);

            foreach (var json in new[] { defaultJson, fullJson })
            {
                using var doc = JsonDocument.Parse(json);
                var rows = doc.RootElement.GetProperty("collectors").EnumerateArray()
                    .ToDictionary(r => r.GetProperty("collector").GetString()!, r => r.Clone());

                /* The general claim, over every row the read returned: a regressed row always has its sentence. */
                var regressed = rows
                    .Where(kv => kv.Value.TryGetProperty("regressed_from_productive", out var flag) && flag.GetBoolean())
                    .Select(kv => kv.Key)
                    .OrderBy(n => n, StringComparer.Ordinal)
                    .ToArray();
                Assert.Equal(new[] { "job_history", "memory_grant_stats", "wait_stats" }, regressed);
                foreach (var name in regressed)
                {
                    Assert.True(rows[name].TryGetProperty("regression_finding", out var finding), $"{name} is regressed but carries no regression_finding.");
                    Assert.Equal(JsonValueKind.String, finding.ValueKind);
                    Assert.False(string.IsNullOrWhiteSpace(finding.GetString()), name);
                    Assert.Equal(CollectorHealthClassifier.Warning, rows[name].GetProperty("status").GetString());
                }

                Assert.Contains("has recorded SUCCESS with zero rows on 3 runs since", rows["memory_grant_stats"].GetProperty("regression_finding").GetString()!, StringComparison.Ordinal);
                Assert.Contains("has recorded SUCCESS with zero rows on 73 runs since", rows["job_history"].GetProperty("regression_finding").GetString()!, StringComparison.Ordinal);
                Assert.Contains("has reported PERMISSIONS since", rows["wait_stats"].GetProperty("regression_finding").GetString()!, StringComparison.Ordinal);

                Assert.Equal(CollectorHealthClassifier.Healthy, rows["waiting_tasks"].GetProperty("status").GetString());
            }

            /* On the default call the regressed rows are partial rows, which is the shape that used to drop the
               sentence, and the quiet activity-only row compacts. */
            using var defaultDoc = JsonDocument.Parse(defaultJson);
            var defaultRows = defaultDoc.RootElement.GetProperty("collectors").EnumerateArray()
                .ToDictionary(r => r.GetProperty("collector").GetString()!, r => r.Clone());
            foreach (var name in new[] { "job_history", "memory_grant_stats", "wait_stats" })
            {
                Assert.True(defaultRows[name].TryGetProperty("partial_detail", out var partial) && partial.GetBoolean(), $"{name} must be a partial row by default.");
            }

            Assert.True(defaultRows["waiting_tasks"].TryGetProperty("compact", out var compact) && compact.GetBoolean(),
                "an activity-only collector 71 hours quiet is healthy and should compact.");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// SQL Server 2025 (major 17): every SQL Server collector in the catalog runs on it, which is what this class's fixture needs, since it
    /// logs a run for each one. On an older major a collector the version does not run (query_store_hints needs 2022) is listed once as
    /// not_collected instead of as a row of its own (#9099), so it neither compacts nor takes part in the worst-case row arithmetic.
    /// </summary>
    private const int FixtureSqlMajorVersion = 17;

    private static async Task RegisterServerAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand($@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $3, TRUE, {FixtureSqlMajorVersion}, $4, $4)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, sql_major_version = {FixtureSqlMajorVersion};", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertLogRowAsync(
        NpgsqlConnection connection, string collectorName, DateTime collectionTime, string status,
        int durationMs, int? rowsCollected, string? errorMessage, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, error_message)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(collectorName);
        command.Parameters.AddWithValue(status);
        command.Parameters.AddWithValue(durationMs);
        command.Parameters.AddWithValue((object?)rowsCollected ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)errorMessage ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM collection_log WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};",
            connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
