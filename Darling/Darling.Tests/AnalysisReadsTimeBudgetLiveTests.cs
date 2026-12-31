/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Stands in for the SQL Server fact collector over an observed window (#10096). It runs three families through the real
/// family stage with the context the service built: <c>quick_thing</c> (a blocking fact), <c>held_thing</c> (a deadlock
/// fact, after a wait the test releases when the window is one the test holds) and <c>other_thing</c>. The held read
/// waits on the token its context hands it, so only the family deadline, the caller's stop or the test's release ends it.
/// </summary>
internal sealed class TimeBudgetFamilies(Func<AnalysisContext, bool> holds, bool onlyTheHeldFamilyReadsUnderTheDeadline) : IFactCollector
{
    internal const string HeldFamily = "held_thing";
    internal const string QuickKey = "BLOCKING_EVENTS";
    internal const string HeldKey = "DEADLOCKS";
    internal const string OtherKey = "TB10096_OTHER";

    private int _quickReadsBesideAHeldOne;

    /// <summary>Set when a held read has started.</summary>
    public TaskCompletionSource HeldReadStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Set when both quick families of a window the test holds have finished.</summary>
    public TaskCompletionSource QuickReadsBesideTheHeldOneFinished { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Set when a window the test does not hold has read every family.</summary>
    public TaskCompletionSource FreeWindowRead { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Ends a held read as a finished one.</summary>
    public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private Task CollectQuickThingFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        facts.Add(new Fact { Source = "blocking", Key = QuickKey, Value = 60 });
        NoteAQuickReadFinished(context);
        return Task.CompletedTask;
    }

    private async Task CollectHeldThingFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (holds(context))
        {
            HeldReadStarted.TrySetResult();
            await Release.Task.WaitAsync(context.CancellationToken);
        }

        facts.Add(new Fact { Source = "blocking", Key = HeldKey, Value = 30 });
    }

    private Task CollectOtherThingFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        facts.Add(new Fact { Source = "test", Key = OtherKey, Value = 1 });
        NoteAQuickReadFinished(context);
        return Task.CompletedTask;
    }

    private void NoteAQuickReadFinished(AnalysisContext context)
    {
        if (holds(context) && Interlocked.Increment(ref _quickReadsBesideAHeldOne) == 2)
            QuickReadsBesideTheHeldOneFinished.TrySetResult();
    }

    /// <summary>Set when the fact pass starts (#11989), so a test can tell a pass that had not started from one that had.</summary>
    public TaskCompletionSource FactPassStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>The separately monitored databases the context held when the fact pass started (#11989). Null when the context held none.</summary>
    public IReadOnlyList<string>? SeparatelyMonitoredWhenTheFactPassStarted { get; private set; }

    public async Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
    {
        SeparatelyMonitoredWhenTheFactPassStarted = context.SeparatelyMonitoredDatabases;
        FactPassStarted.TrySetResult();

        var families = new List<Func<AnalysisContext, List<Fact>, Task>>
        {
            CollectQuickThingFactsAsync,
            CollectHeldThingFactsAsync,
            CollectOtherThingFactsAsync
        };

        context.CollectionFamilyCount = families.Count;
        var windowMs = (context.TimeRangeEnd - context.TimeRangeStart).TotalMilliseconds;
        context.Coverage = new WindowCoverage { NominalMs = windowMs, ObservedMs = windowMs, SampleCount = 4 };

        var collected = new List<Fact>();
        if (onlyTheHeldFamilyReadsUnderTheDeadline)
            await PgFactCollector.RunFamiliesAsync(context, collected, families, family => family.Method.Name == nameof(CollectHeldThingFactsAsync));
        else
            await PgFactCollector.RunFamiliesAsync(context, collected, families);

        if (!holds(context))
            FreeWindowRead.TrySetResult();
        return collected;
    }
}

/// <summary>Stands in for the SQL Server anomaly detector where the detectors are not what a test reads: no store read, no fact.</summary>
internal sealed class NoAnomalies : IAnomalyDetector
{
    public Task<List<Fact>> DetectAnomaliesAsync(AnalysisContext context) => Task.FromResult(new List<Fact>());
}

/// <summary>The scratch store, the two registered targets and the reply readers the #10096 time budget tests share.</summary>
/* #1776 own-store: every store this helper opens is a database ScratchPostgres mints for the one test that asked,
   and the test classes that call it are in the live-postgres collection. */
internal static class TimeBudgetStore
{
    internal const int SqlServerId = -1009601;
    internal const string SqlServerName = "tb10096-sql-server-target";
    internal const int PgServerId = -1009602;
    internal const string PgServerName = "tb10096-postgres-target";

    /// <summary>Bounds a run that hangs. No assert reads it.</summary>
    internal static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    /// <summary>A budget no read of these tests reaches by the clock.</summary>
    internal static readonly TimeSpan Generous = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Mints a migrated scratch store with a SQL Server target that has a wait series and a PostgreSQL target with ten
    /// minutes of its database series, and runs the body over it.
    /// </summary>
    internal static async Task OnAScratchStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live analysis read time budget tests (they mint their own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        using (var register = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 15, $3, $3)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, sql_major_version = 15;", connection))
        {
            register.Parameters.AddWithValue(SqlServerId);
            register.Parameters.AddWithValue(SqlServerName);
            register.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddYears(-1), DateTimeKind.Unspecified));
            await register.ExecuteNonQueryAsync(ct);
        }

        /* The SQL Server target's collection series: one row 80 hours back, so a window anchored six hours back sits
           inside what the store keeps, and one every fifteen minutes across the last four hours. */
        var now = DateTime.UtcNow;
        await PlantWaitAsync(connection, now.AddHours(-80), ct);
        for (var minutesAgo = 240; minutesAgo >= 0; minutesAgo -= 15)
            await PlantWaitAsync(connection, now.AddMinutes(-minutesAgo), ct);

        await PgTargetFactCollectorTests.RegisterServerAsync(connection, PgServerId, PgServerName, MonitoredEngineKind.Postgres, 18, ct);
        var lastRow = DateTime.SpecifyKind(new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
        for (var minute = 10; minute >= 0; minute--)
            await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, PgServerId, PgServerName, lastRow.AddMinutes(-minute), ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(postgres, ct);
    }

    /// <summary>A service whose SQL Server target reads through the stand-in families, with no detector read.</summary>
    internal static DarlingAnalysisService ServiceOver(NpgsqlDataSource postgres, TimeBudgetFamilies families, TimeSpan? familyBudget) =>
        new(postgres, sqlServerCollectorWrapper: _ => families, sqlServerDetectorWrapper: _ => new NoAnomalies())
        {
            OnDemandFamilyBudget = familyBudget,
            OnDemandDetectorBudget = null
        };

    private static async Task PlantWaitAsync(NpgsqlConnection connection, DateTime at, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms)
VALUES ($1, $2, $3, $4, 'TB10096_BENIGN_WAIT', 50, 100)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(SqlServerId);
        command.Parameters.AddWithValue(SqlServerName);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>An as_of six hours back, to the second, in the form the tools take.</summary>
    internal static (DateTime AsOf, string Text) SixHoursBack()
    {
        var then = DateTime.UtcNow.AddHours(-6);
        var asOf = new DateTime(then.Ticks - (then.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
        return (asOf, asOf.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture));
    }

    /// <summary>The reply's entries of a left-out field, from the top level or from <c>hints</c>, and none when the reply has no such field.</summary>
    internal static List<JsonElement> LeftOut(JsonElement reply, string field)
    {
        if (reply.TryGetProperty(field, out var top))
            return top.EnumerateArray().ToList();
        if (reply.TryGetProperty("hints", out var hints) && hints.ValueKind == JsonValueKind.Object
            && hints.TryGetProperty(field, out var nested))
            return nested.EnumerateArray().ToList();
        return [];
    }

    /// <summary>The names a left-out field carries, in reply order.</summary>
    internal static string[] Names(JsonElement reply, string field, string nameProperty) =>
        LeftOut(reply, field).Select(e => e.GetProperty(nameProperty).GetString()!).ToArray();

    /// <summary>The reply's prose: the message of a status envelope and the caveat of a data reply, whichever it has.</summary>
    internal static string Prose(JsonElement reply) =>
        string.Join(" ", new[] { "message", "caveat" }
            .Select(name => reply.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null)
            .Where(text => text is not null));

    /// <summary>The keys of the reply's fact rows, in reply order.</summary>
    internal static string[] FactKeys(JsonElement reply) =>
        reply.GetProperty("facts").EnumerateArray().Select(f => f.GetProperty("key").GetString()!).ToArray();

    /// <summary>
    /// The keys a compare_analysis reply compared: the <c>facts</c> page plus the keys of the folded <c>stable_negligible</c> family, which
    /// <c>facts</c> leaves out and the families list names (#11475).
    /// </summary>
    internal static string[] ComparedKeys(JsonElement reply)
    {
        var folded = reply.GetProperty("families").EnumerateArray()
            .Where(f => f.GetProperty("family").GetString() == ComparisonResult.StableNegligibleFamily)
            .SelectMany(f => f.GetProperty("keys").EnumerateArray().Select(k => k.GetString()!));
        return FactKeys(reply).Concat(folded).ToArray();
    }

    /// <summary>Whether the reply has the field, at the top level or under <c>hints</c>.</summary>
    internal static bool Has(JsonElement reply, string field) =>
        reply.TryGetProperty(field, out _)
        || (reply.TryGetProperty("hints", out var hints) && hints.ValueKind == JsonValueKind.Object && hints.TryGetProperty(field, out _));
}

/// <summary>
/// #10096: <c>get_analysis_facts</c> and <c>compare_analysis</c> read their fact families under the time budget an
/// on-demand <c>analyze_server</c> pass gives them, and the facts read runs its anomaly detectors under the detector
/// budget. A family or a detector that has not finished is named in the reply and the rest of the read is the answer.
/// Each cut here comes from a budget of zero, which the service ends before the read starts, so a family under it is
/// never started and no assert waits on a clock. A read that ran with no budget starts the held family, waits on it, and
/// answers only once the test releases it: that is what the first assert of each held test tells apart.
/// </summary>
[Collection("live-postgres")]
public sealed class AnalysisReadsTimeBudgetLiveTests
{
    private const string TheHeldReadBlockedTheAnswer =
        "The held family read started and the answer waited on it, so the read ran with no time budget.";

    [Fact]
    public async Task GetAnalysisFacts_WithAFamilyTheBudgetEndedFor_AnswersWithoutIt_NamesIt_AndKeepsEveryOtherFamily()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var families = new TimeBudgetFamilies(holds: static _ => true, onlyTheHeldFamilyReadsUnderTheDeadline: true);
            var service = TimeBudgetStore.ServiceOver(postgres, families, TimeSpan.Zero);

            var reply = DarlingMcpTools.GetAnalysisFacts(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct);
            try
            {
                var first = await Task.WhenAny(reply, families.HeldReadStarted.Task).WaitAsync(TimeBudgetStore.Limit, ct);
                Assert.True(ReferenceEquals(first, reply), TheHeldReadBlockedTheAnswer);

                using var doc = JsonDocument.Parse(await reply);
                var entry = Assert.Single(TimeBudgetStore.LeftOut(doc.RootElement, "families_left_out"));
                Assert.Equal(TimeBudgetFamilies.HeldFamily, entry.GetProperty("family").GetString());
                Assert.Equal(FamilyTimeBudget.Reason, entry.GetProperty("reason").GetString());
                Assert.Equal(0.0, entry.GetProperty("budget_seconds").GetDouble());
                Assert.Contains(
                    FamilyTimeBudget.Describe([TimeBudgetFamilies.HeldFamily], TimeSpan.Zero)!,
                    doc.RootElement.GetProperty("caveat").GetString()!,
                    StringComparison.Ordinal);

                /* Every other family is in the answer, and the one left out added no fact. */
                var keys = TimeBudgetStore.FactKeys(doc.RootElement);
                Assert.Contains(TimeBudgetFamilies.QuickKey, keys);
                Assert.Contains(TimeBudgetFamilies.OtherKey, keys);
                Assert.DoesNotContain(TimeBudgetFamilies.HeldKey, keys);
                Assert.Equal(2, doc.RootElement.GetProperty("total_facts").GetInt32());

                /* A family the budget stopped is not a failed read, and no detector was left out. */
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "collection_caveats"));
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "detectors_left_out"));
            }
            finally
            {
                families.Release.TrySetResult();
                await reply.WaitAsync(TimeBudgetStore.Limit, ct);
            }
        });
    }

    /// <summary>The same cut on a read narrowed to one source and anchored in the past: the family is named and the source's other fact is shown.</summary>
    [Fact]
    public async Task GetAnalysisFacts_NarrowedToASource_AndAnchoredInThePast_NamesTheFamilyTheBudgetEndedFor()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var families = new TimeBudgetFamilies(holds: static _ => true, onlyTheHeldFamilyReadsUnderTheDeadline: true);
            var service = TimeBudgetStore.ServiceOver(postgres, families, TimeSpan.Zero);
            var (_, asOf) = TimeBudgetStore.SixHoursBack();

            var reply = DarlingMcpTools.GetAnalysisFacts(
                service, postgres, TimeBudgetStore.SqlServerName, source: "blocking", as_of: asOf, cancellationToken: ct);
            try
            {
                var first = await Task.WhenAny(reply, families.HeldReadStarted.Task).WaitAsync(TimeBudgetStore.Limit, ct);
                Assert.True(ReferenceEquals(first, reply), TheHeldReadBlockedTheAnswer);

                using var doc = JsonDocument.Parse(await reply);
                Assert.Equal(new[] { TimeBudgetFamilies.HeldFamily }, TimeBudgetStore.Names(doc.RootElement, "families_left_out", "family"));
                Assert.Equal(new[] { TimeBudgetFamilies.QuickKey }, TimeBudgetStore.FactKeys(doc.RootElement));
            }
            finally
            {
                families.Release.TrySetResult();
                await reply.WaitAsync(TimeBudgetStore.Limit, ct);
            }
        });
    }

    /// <summary>
    /// Both windows of a comparison read under the one budget. A family it ended for in both is named once, the caveat
    /// names both windows, and no row of the comparison is that family's.
    /// </summary>
    [Fact]
    public async Task CompareAnalysis_WithAFamilyTheBudgetEndedForInBothWindows_AnswersWithoutIt_AndNamesItOnce()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var families = new TimeBudgetFamilies(holds: static _ => true, onlyTheHeldFamilyReadsUnderTheDeadline: true);
            var service = TimeBudgetStore.ServiceOver(postgres, families, TimeSpan.Zero);

            var reply = DarlingMcpTools.CompareAnalysis(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct);
            try
            {
                var first = await Task.WhenAny(reply, families.HeldReadStarted.Task).WaitAsync(TimeBudgetStore.Limit, ct);
                Assert.True(ReferenceEquals(first, reply), TheHeldReadBlockedTheAnswer);

                using var doc = JsonDocument.Parse(await reply);
                var entry = Assert.Single(TimeBudgetStore.LeftOut(doc.RootElement, "families_left_out"));
                Assert.Equal(TimeBudgetFamilies.HeldFamily, entry.GetProperty("family").GetString());
                Assert.Equal(FamilyTimeBudget.Reason, entry.GetProperty("reason").GetString());
                Assert.Equal(0.0, entry.GetProperty("budget_seconds").GetDouble());

                var caveat = doc.RootElement.GetProperty("caveat").GetString()!;
                Assert.Contains(FamilyTimeBudget.Describe([TimeBudgetFamilies.HeldFamily], TimeSpan.Zero)!, caveat, StringComparison.Ordinal);
                Assert.Contains("the baseline window left out held_thing and the comparison window left out held_thing", caveat, StringComparison.Ordinal);

                Assert.Equal(2, doc.RootElement.GetProperty("baseline").GetProperty("fact_count").GetInt32());
                Assert.Equal(2, doc.RootElement.GetProperty("comparison").GetProperty("fact_count").GetInt32());
                Assert.DoesNotContain(TimeBudgetFamilies.HeldKey, TimeBudgetStore.FactKeys(doc.RootElement));
                /* #11923: the family left out of both windows makes the comparison partial: coverage_caveat is true and the left-out count says
                   how many, while the counts stay the real numbers of the rows listed. */
                var summary = doc.RootElement.GetProperty("summary");
                Assert.True(summary.GetProperty("coverage_caveat").GetBoolean());
                Assert.Equal(1, summary.GetProperty("budgeted_families_left_out").GetInt32());
                Assert.Equal(0, summary.GetProperty("new_issues").GetInt32());
                Assert.Equal(0, summary.GetProperty("resolved_issues").GetInt32());
            }
            finally
            {
                families.Release.TrySetResult();
                await reply.WaitAsync(TimeBudgetStore.Limit, ct);
            }
        });
    }

    /// <summary>
    /// With no family held, both reads answer with every family under a budget and with none: the facts, the comparison,
    /// and no left-out field. The same answers come from a service with no budget at all.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task WithNoFamilyHeld_BothReadsAnswerWithEveryFamily_AndCarryNoLeftOutField(bool underABudget)
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var families = new TimeBudgetFamilies(holds: static _ => false, onlyTheHeldFamilyReadsUnderTheDeadline: false);
            var service = TimeBudgetStore.ServiceOver(postgres, families, underABudget ? TimeBudgetStore.Generous : null);

            var facts = await DarlingMcpTools.GetAnalysisFacts(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct)
                .WaitAsync(TimeBudgetStore.Limit, ct);
            using (var doc = JsonDocument.Parse(facts))
            {
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "families_left_out"));
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "detectors_left_out"));
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "collection_caveats"));
                Assert.DoesNotContain("left out for time", TimeBudgetStore.Prose(doc.RootElement), StringComparison.Ordinal);
                Assert.Equal(3, doc.RootElement.GetProperty("total_facts").GetInt32());
                Assert.Equal(
                    new[] { TimeBudgetFamilies.QuickKey, TimeBudgetFamilies.HeldKey, TimeBudgetFamilies.OtherKey }.Order(StringComparer.Ordinal),
                    TimeBudgetStore.FactKeys(doc.RootElement).Order(StringComparer.Ordinal));
            }

            var compared = await DarlingMcpTools.CompareAnalysis(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct)
                .WaitAsync(TimeBudgetStore.Limit, ct);
            using (var doc = JsonDocument.Parse(compared))
            {
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "families_left_out"));
                Assert.DoesNotContain("left out for time", TimeBudgetStore.Prose(doc.RootElement), StringComparison.Ordinal);
                Assert.Equal(3, doc.RootElement.GetProperty("baseline").GetProperty("fact_count").GetInt32());
                Assert.Equal(3, doc.RootElement.GetProperty("comparison").GetProperty("fact_count").GetInt32());

                var held = Assert.Single(doc.RootElement.GetProperty("facts").EnumerateArray().ToList(),
                    row => row.GetProperty("key").GetString() == TimeBudgetFamilies.HeldKey);
                Assert.Equal(ComparisonBanding.StatusStable, held.GetProperty("status").GetString());
                Assert.Equal(0, doc.RootElement.GetProperty("summary").GetProperty("new_issues").GetInt32());
                Assert.Equal(0, doc.RootElement.GetProperty("summary").GetProperty("resolved_issues").GetInt32());
            }
        });
    }

    /// <summary>
    /// The facts read runs its anomaly detectors under the detector budget. With that budget ended and no family budget,
    /// every family is in the answer and the detectors are named, each with the reason word and the budget.
    /// </summary>
    [Fact]
    public async Task GetAnalysisFacts_WithTheDetectorBudgetEnded_NamesTheDetectors_AndKeepsEveryFamily()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var families = new TimeBudgetFamilies(holds: static _ => false, onlyTheHeldFamilyReadsUnderTheDeadline: false);
            var service = new DarlingAnalysisService(postgres, sqlServerCollectorWrapper: _ => families)
            {
                OnDemandFamilyBudget = null,
                OnDemandDetectorBudget = TimeSpan.Zero
            };

            var reply = await DarlingMcpTools.GetAnalysisFacts(service, postgres, TimeBudgetStore.SqlServerName, cancellationToken: ct)
                .WaitAsync(TimeBudgetStore.Limit, ct);

            using var doc = JsonDocument.Parse(reply);
            var entries = TimeBudgetStore.LeftOut(doc.RootElement, "detectors_left_out");
            Assert.NotEmpty(entries);
            Assert.All(entries, e => Assert.Equal(StageTimeBudget.Reason, e.GetProperty("reason").GetString()));
            Assert.All(entries, e => Assert.Equal(0.0, e.GetProperty("budget_seconds").GetDouble()));
            var detectors = TimeBudgetStore.Names(doc.RootElement, "detectors_left_out", "detector");
            Assert.Contains(
                StageTimeBudget.Describe(new StageTimeCuts(detectors, TimeSpan.Zero, [], null))!,
                doc.RootElement.GetProperty("caveat").GetString()!,
                StringComparison.Ordinal);

            Assert.False(TimeBudgetStore.Has(doc.RootElement, "families_left_out"));
            Assert.False(TimeBudgetStore.Has(doc.RootElement, "collection_caveats"));
            Assert.Equal(3, doc.RootElement.GetProperty("total_facts").GetInt32());
        });
    }

    /// <summary>
    /// A PostgreSQL target has two families under the budget, <c>queries</c> and <c>io</c>. With the budget ended both
    /// reads name them, in family order, and a comparison says both windows left them out.
    /// </summary>
    [Fact]
    public async Task APostgresTarget_WithTheFamilyBudgetEnded_NamesItsTwoBudgetedFamilies_InBothReads()
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var service = new DarlingAnalysisService(postgres)
            {
                OnDemandFamilyBudget = TimeSpan.Zero,
                OnDemandDetectorBudget = null
            };
            var budgeted = new[] { "queries", "io" };

            var facts = await DarlingMcpTools.GetAnalysisFacts(service, postgres, TimeBudgetStore.PgServerName, cancellationToken: ct)
                .WaitAsync(TimeBudgetStore.Limit, ct);
            using (var doc = JsonDocument.Parse(facts))
            {
                Assert.Equal(budgeted, TimeBudgetStore.Names(doc.RootElement, "families_left_out", "family"));
                Assert.Contains(FamilyTimeBudget.Describe(budgeted, TimeSpan.Zero)!, TimeBudgetStore.Prose(doc.RootElement), StringComparison.Ordinal);
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "collection_caveats"));
            }

            var compared = await DarlingMcpTools.CompareAnalysis(service, postgres, TimeBudgetStore.PgServerName, cancellationToken: ct)
                .WaitAsync(TimeBudgetStore.Limit, ct);
            using (var doc = JsonDocument.Parse(compared))
            {
                Assert.Equal(budgeted, TimeBudgetStore.Names(doc.RootElement, "families_left_out", "family"));
                var prose = TimeBudgetStore.Prose(doc.RootElement);
                Assert.Contains(FamilyTimeBudget.Describe(budgeted, TimeSpan.Zero)!, prose, StringComparison.Ordinal);
                Assert.Contains("the baseline window left out queries, io and the comparison window left out queries, io", prose, StringComparison.Ordinal);
            }

            /* With no budget the same target leaves nothing out of either read. */
            service.OnDemandFamilyBudget = null;
            var wholeFacts = await DarlingMcpTools.GetAnalysisFacts(service, postgres, TimeBudgetStore.PgServerName, cancellationToken: ct)
                .WaitAsync(TimeBudgetStore.Limit, ct);
            using (var doc = JsonDocument.Parse(wholeFacts))
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "families_left_out"));
            var wholeCompared = await DarlingMcpTools.CompareAnalysis(service, postgres, TimeBudgetStore.PgServerName, cancellationToken: ct)
                .WaitAsync(TimeBudgetStore.Limit, ct);
            using (var doc = JsonDocument.Parse(wholeCompared))
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "families_left_out"));
        });
    }

    /// <summary>
    /// The SQL Server collector's own families, read live and anchored in the past: with the budget ended every family is
    /// named, the query-history ones among them, and with a budget no read reaches nothing is left out. A live read
    /// answers the plan regression candidates from the last pass and an anchored one reads them, and both take the budget.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheSqlServerCollector_NamesEveryFamilyWhenTheBudgetEnded_AndNoneUnderAGenerousOne(bool anchored)
    {
        await TimeBudgetStore.OnAScratchStoreAsync(async (postgres, ct) =>
        {
            var asOf = anchored ? TimeBudgetStore.SixHoursBack().Text : null;
            var service = new DarlingAnalysisService(postgres)
            {
                OnDemandFamilyBudget = TimeSpan.Zero,
                OnDemandDetectorBudget = null
            };

            var cut = await DarlingMcpTools.GetAnalysisFacts(service, postgres, TimeBudgetStore.SqlServerName, as_of: asOf, cancellationToken: ct)
                .WaitAsync(TimeBudgetStore.Limit, ct);
            using (var doc = JsonDocument.Parse(cut))
            {
                var named = TimeBudgetStore.Names(doc.RootElement, "families_left_out", "family");
                Assert.Equal(named.Length, named.Distinct(StringComparer.Ordinal).Count());
                foreach (var heavy in new[] { "parameter_sensitivity", "bad_actor", "procedure_stats", "plan_advisory" })
                    Assert.Contains(heavy, named);
                Assert.Contains(FamilyTimeBudget.Describe(named, TimeSpan.Zero)!, TimeBudgetStore.Prose(doc.RootElement), StringComparison.Ordinal);
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "collection_caveats"));
            }

            service.OnDemandFamilyBudget = TimeBudgetStore.Generous;
            var whole = await DarlingMcpTools.GetAnalysisFacts(service, postgres, TimeBudgetStore.SqlServerName, as_of: asOf, cancellationToken: ct)
                .WaitAsync(TimeBudgetStore.Limit, ct);
            using (var doc = JsonDocument.Parse(whole))
            {
                Assert.False(TimeBudgetStore.Has(doc.RootElement, "families_left_out"));
                Assert.DoesNotContain("left out for time", TimeBudgetStore.Prose(doc.RootElement), StringComparison.Ordinal);
            }
        });
    }
}
