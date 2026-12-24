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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11734: an on-demand pass starts its config-change attribution beside its fact pass, and the scheduled pass keeps it serial after
/// scoring. Each test holds the fact pass on a hook it opens itself and watches the attribution through the service's start seam, so
/// none of them depends on how long anything takes. The waits carry a limit only so a broken pass fails the test and does not hang it.
/// </summary>
[Collection("live-postgres")]
public sealed class ConfigChangeAttributionBesideFactPassLiveTests
{
    private const int ServerId = -911734;
    private const int PgServerId = -911735;
    private const string ServerName = "attribution-beside-11734";
    private const string PgServerName = "attribution-beside-pg-11734";
    private const string Maxdop = "max degree of parallelism";
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static TaskCompletionSource Hook() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// Stands in front of the real fact collector. The collection of the one pass it is told to hold waits on <see cref="Release"/>
    /// (or the pass's token) before it reads, and every other collection (the attribution's compare windows) goes straight through.
    /// </summary>
    private sealed class HeldFactPass(IFactCollector inner) : IFactCollector
    {
        private int _finished;

        public AnalysisContext? PassToHold { get; set; }

        public TaskCompletionSource Entered { get; } = Hook();

        public TaskCompletionSource Release { get; } = Hook();

        /// <summary>True once the held pass's collection has returned its facts.</summary>
        public bool FactPassFinished => Volatile.Read(ref _finished) == 1;

        public async Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
        {
            var held = ReferenceEquals(context, PassToHold);
            if (held)
            {
                Entered.TrySetResult();
                await Release.Task.WaitAsync(context.CancellationToken);
            }

            var facts = await inner.CollectFactsAsync(context);
            if (held)
                Volatile.Write(ref _finished, 1);
            return facts;
        }
    }

    /// <summary>A scratch store holding a registered SQL Server target with a server setting that changed inside the incident hour.</summary>
    private sealed class World : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;
        public NpgsqlConnection Connection { get; }
        public NpgsqlDataSource Postgres { get; }
        public DateTime IncidentStart { get; }
        public HeldFactPass? Held { get; private set; }

        private World(ScratchPostgres scratch, NpgsqlConnection connection, NpgsqlDataSource postgres, DateTime incidentStart)
        {
            _scratch = scratch;
            Connection = connection;
            Postgres = postgres;
            IncidentStart = incidentStart;
        }

        public static async Task<World> CreateAsync(CancellationToken ct)
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
                "Set DARLING_TEST_PG to a Postgres connection string to run the live attribution-beside-the-fact-pass tests (they mint their own scratch database).");

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
            var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var incidentStart = await PlantAsync(connection, ct);
            return new World(scratch, connection, NpgsqlDataSource.Create(scratch.ConnectionString), incidentStart);
        }

        /// <summary>A service whose SQL Server fact collector can hold one pass. Budgets are off: no stage ends on a clock.</summary>
        public DarlingAnalysisService NewService()
        {
            var service = new DarlingAnalysisService(Postgres, sqlServerCollectorWrapper: inner =>
            {
                var held = new HeldFactPass(inner);
                Held = held;
                return held;
            }).WithNoStageBudgets();
            return service;
        }

        /// <summary>A pass over the incident's hour, or over a later hour in which nothing was collected.</summary>
        public AnalysisContext Pass(CancellationToken token, bool windowWithoutCollection = false)
        {
            var start = windowWithoutCollection ? IncidentStart.AddHours(2) : IncidentStart;
            return new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = start,
                TimeRangeEnd = start.AddHours(1),
                ServerUtcOffset = TimeSpan.Zero,
                CancellationToken = token
            };
        }

        public async ValueTask DisposeAsync()
        {
            await Postgres.DisposeAsync();
            await Connection.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }

    private static async Task PlantWaitAsync(NpgsqlConnection connection, DateTime at, long waitMs, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms)
VALUES ($1, $2, $3, $4, 'FB11734_TEST_WAIT', 50, $5)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(waitMs);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantServerConfigAsync(NpgsqlConnection connection, DateTime captureTime, long value, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO server_config
    (config_id, capture_time, server_id, server_name, configuration_name,
     value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, $4, $5, $6, $6, TRUE, TRUE)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(captureTime);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(Maxdop);
        command.Parameters.AddWithValue(value);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// A registered SQL Server target with more than a day of wait history in one hour-of-day and day-of-week bucket, three heavy
    /// collections a week later at the same hour, and max degree of parallelism captured as 0 in the history and as 8 twelve minutes
    /// into the incident's hour. Returns the start of that hour.
    /// </summary>
    private static async Task<DateTime> PlantAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using (var register = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 15, $3, $3)", connection))
        {
            register.Parameters.AddWithValue(ServerId);
            register.Parameters.AddWithValue(ServerName);
            register.Parameters.AddWithValue(Naive(DateTime.UtcNow));
            await register.ExecuteNonQueryAsync(ct);
        }

        var day = DateTime.UtcNow.Date.AddDays(-8);
        while (day.DayOfWeek != DayOfWeek.Monday) day = day.AddDays(-1);
        var historyStart = Naive(day.AddHours(10));
        for (var i = 0; i < 12; i++)
            await PlantWaitAsync(connection, historyStart.AddMinutes(5 * i), (i == 5 || i == 6) ? 0L : 60_000L, ct);
        var incidentStart = historyStart.AddDays(7);
        for (var minutes = 5; minutes <= 15; minutes += 5)
            await PlantWaitAsync(connection, incidentStart.AddMinutes(minutes), 200_000L, ct);

        await PlantServerConfigAsync(connection, historyStart, 0, ct);
        await PlantServerConfigAsync(connection, incidentStart.AddMinutes(12), 8, ct);

        await TimescaleSupport.EnsureBaselineFallbackViewsAsync(connection, null, ct);
        return incidentStart;
    }

    private static AnalysisFinding? ConfigFinding(List<AnalysisFinding> findings) =>
        findings.SingleOrDefault(f => f.RootFactKey == ConfigChangeAttribution.FactKey);

    /// <summary>The findings that are not the configuration change's, one line each.</summary>
    private static List<string> OtherFindings(List<AnalysisFinding> findings) =>
        findings.Where(f => f.RootFactKey != ConfigChangeAttribution.FactKey)
            .Select(f => $"{f.RootFactKey} path={f.StoryPath} severity={f.Severity:0.###}")
            .ToList();

    /// <summary>The card's text and every metadata entry, in key order, so two cards compare as one string each.</summary>
    private static string CardOf(AnalysisFinding card) =>
        card.StoryText + "\n" + string.Join("\n", card.RootFactMetadata!.OrderBy(entry => entry.Key, StringComparer.Ordinal)
            .Select(entry => $"{entry.Key}={entry.Value}"));

    /// <summary>
    /// An on-demand pass starts the attribution while its fact pass is held, and the card is in the answer once the fact pass is
    /// released.
    /// </summary>
    [Fact]
    public async Task AnOnDemandPass_StartsTheAttributionBeforeTheFactPassEnds()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var world = await World.CreateAsync(ct);
        var service = world.NewService();
        var attributionStarted = Hook();
        service.ConfigChangeAttributionStartedForTests = _ =>
        {
            attributionStarted.TrySetResult();
            return Task.CompletedTask;
        };

        var pass = world.Pass(ct);
        world.Held!.PassToHold = pass;
        var run = service.AnalyzeAsync(pass);

        await world.Held.Entered.Task.WaitAsync(Limit, ct);
        await attributionStarted.Task.WaitAsync(Limit, ct);

        /* The fact pass is still held when the attribution has begun. */
        Assert.False(world.Held.FactPassFinished);
        Assert.False(run.IsCompleted);

        world.Held.Release.SetResult();
        var findings = await run.WaitAsync(Limit, ct);

        Assert.NotNull(ConfigFinding(findings));
    }

    /// <summary>
    /// The scheduled pass (the one that persists caveats) begins the attribution after its fact pass has returned, and still appends the card.
    /// </summary>
    [Fact]
    public async Task AScheduledPass_StartsTheAttributionAfterTheFactPass()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var world = await World.CreateAsync(ct);
        var service = world.NewService();
        var starts = new List<bool>();
        service.ConfigChangeAttributionStartedForTests = _ =>
        {
            lock (starts)
                starts.Add(world.Held!.FactPassFinished);
            return Task.CompletedTask;
        };

        var pass = world.Pass(ct);
        world.Held!.PassToHold = pass;
        world.Held.Release.SetResult();
        var findings = await service.AnalyzeAsync(pass, persistCollectionCaveats: true).WaitAsync(Limit, ct);

        Assert.Equal(new[] { true }, starts);
        Assert.NotNull(ConfigFinding(findings));
    }

    /// <summary>
    /// A pass that leaves before it appends the card ends the attribution it started, and waits for it. One row is the pass's own
    /// cancellation while its fact pass is held. The other is a window nothing was collected in, which returns the window-empty answer
    /// with nothing cancelled: only the pass's own cleanup ends the attribution there.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task APassThatLeavesBeforeTheCard_EndsTheAttributionItStartedBesideTheFactPass(bool cancelled)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var world = await World.CreateAsync(ct);
        var service = world.NewService();
        var attributionStarted = Hook();
        var ended = 0;
        service.ConfigChangeAttributionStartedForTests = async token =>
        {
            attributionStarted.TrySetResult();
            try
            {
                await Task.Delay(Timeout.Infinite, token);
            }
            finally
            {
                Volatile.Write(ref ended, 1);
            }
        };

        using var passToken = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var pass = world.Pass(passToken.Token, windowWithoutCollection: !cancelled);
        world.Held!.PassToHold = pass;
        if (!cancelled)
            world.Held.Release.SetResult();
        var run = service.AnalyzeAsync(pass);

        await attributionStarted.Task.WaitAsync(Limit, ct);
        Assert.Equal(0, Volatile.Read(ref ended));
        if (cancelled)
        {
            await world.Held.Entered.Task.WaitAsync(Limit, ct);
            passToken.Cancel();
        }

        var findings = await run.WaitAsync(Limit, ct);

        /* The pass is back, and the attribution it started has ended before it returned. */
        Assert.Empty(findings);
        Assert.Equal(1, Volatile.Read(ref ended));
        if (cancelled)
            Assert.NotNull(service.EndedEarlyAs);
        else
            Assert.NotNull(service.WindowEmptyMessage);
        Assert.False(service.IsAnalyzing);
    }

    /// <summary>A fault in the attribution beside the fact pass leaves the pass its answer without the card.</summary>
    [Fact]
    public async Task AFaultInTheAttributionBesideTheFactPass_LeavesThePassItsAnswer_WithoutTheCard()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var world = await World.CreateAsync(ct);

        var whole = world.NewService();
        var wholePass = world.Pass(ct);
        world.Held!.PassToHold = wholePass;
        world.Held.Release.SetResult();
        var wholeFindings = await whole.AnalyzeAsync(wholePass).WaitAsync(Limit, ct);
        Assert.NotNull(ConfigFinding(wholeFindings));
        var others = OtherFindings(wholeFindings);
        Assert.NotEmpty(others);

        var faulted = world.NewService();
        faulted.ConfigChangeAttributionStartedForTests = _ => throw new InvalidOperationException("the attribution's first read faults");
        var faultedPass = world.Pass(ct);
        world.Held!.PassToHold = faultedPass;
        world.Held.Release.SetResult();
        var faultedFindings = await faulted.AnalyzeAsync(faultedPass).WaitAsync(Limit, ct);

        Assert.Null(ConfigFinding(faultedFindings));
        Assert.Equal(others, OtherFindings(faultedFindings));
        Assert.Null(faulted.EndedEarlyAs);
        Assert.False(faulted.IsAnalyzing);
    }

    /// <summary>The card an on-demand pass appends is the card the scheduled pass builds serially over the same inputs.</summary>
    [Fact]
    public async Task TheCardAnOnDemandPassAppends_IsTheCardAScheduledPassAppends()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var world = await World.CreateAsync(ct);
        var service = world.NewService();

        var onDemand = await service.AnalyzeAsync(world.Pass(ct)).WaitAsync(Limit, ct);
        var scheduled = await service.AnalyzeAsync(world.Pass(ct), persistCollectionCaveats: true).WaitAsync(Limit, ct);

        var onDemandCard = ConfigFinding(onDemand);
        var scheduledCard = ConfigFinding(scheduled);
        Assert.NotNull(onDemandCard);
        Assert.NotNull(scheduledCard);
        Assert.Equal(CardOf(scheduledCard), CardOf(onDemandCard));
        Assert.Equal(OtherFindings(scheduled), OtherFindings(onDemand));
    }

    /// <summary>A PostgreSQL target has no SQL Server configuration to attribute, so its on-demand pass never starts the attribution.</summary>
    [Fact]
    public async Task APostgreSqlTarget_NeverStartsTheAttribution()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live PostgreSQL-target attribution test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, PgServerId, PgServerName, MonitoredEngineKind.Postgres, postgresMajor: 18, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var starts = 0;
        var service = new DarlingAnalysisService(postgres) { MinimumDataHours = 0 }.WithNoStageBudgets();
        service.ConfigChangeAttributionStartedForTests = _ =>
        {
            Interlocked.Increment(ref starts);
            return Task.CompletedTask;
        };

        var end = Naive(DateTime.UtcNow);
        var pass = new AnalysisContext
        {
            ServerId = PgServerId,
            ServerName = PgServerName,
            TimeRangeStart = end.AddHours(-1),
            TimeRangeEnd = end,
            ServerUtcOffset = TimeSpan.Zero,
            CancellationToken = ct
        };
        await service.AnalyzeAsync(pass).WaitAsync(Limit, ct);

        /* The pass cleared its history gate, so it ran past the point where the attribution would start. */
        Assert.Null(service.InsufficientDataMessage);
        Assert.Equal(0, starts);
    }
}
