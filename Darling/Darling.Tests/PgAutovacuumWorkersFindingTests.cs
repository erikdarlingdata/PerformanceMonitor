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

/* #1776 own-store: the live facts mint their own scratch database through ScratchPostgres and never touch another test's rows, so deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #12132: <c>PG_AUTOVACUUM_WORKERS_SATURATED</c> and <c>PG_AUTOVACUUM_LONG_RUN</c> through the fact collector over rows seeded in the collector's own shape
/// (a sample with no worker is one NULL-pid row, a login that cannot see other backends stores <c>readable</c> false and a zero count), then the scorer and the advice.
/// </summary>
public sealed class PgAutovacuumWorkersFindingTests
{
    private const string Database = "appdb";

    [Fact]
    public async Task Facts_AHeldRunSurvivesAnUnreadableStretch_AndTheLongWorkerIsNamed()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live autovacuum workers fact pin.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            const string name = "darling-pg-av-workers-e2e";
            var serverId = ServerIdHelper.GetDeterministicHashCode(name);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, name, MonitoredEngineKind.Postgres, 17, ct);

            var (windowStart, windowEnd, t0) = Window(32);
            /* Minutes 0-2 idle (one NULL-pid row), 3-4 one anti-wraparound worker that is then restarted (a different pid on the same relation),
               5-16 every slot busy, 17-19 a login that could not see other backends, 20-31 every slot busy again, to the newest sample. */
            for (var i = 0; i < 32; i++)
            {
                var at = t0.AddMinutes(i);
                if (i < 3)
                    await PlantIdleAsync(connection, ct, at, serverId, name);
                else if (i < 5)
                    await PlantWorkersAsync(connection, ct, at, serverId, name, Worker(90, "public.big", t0.AddMinutes(-400), wraparound: true, running: 1));
                else if (i is >= 17 and < 20)
                    await PlantIdleAsync(connection, ct, at, serverId, name, readable: false);
                else
                    await PlantWorkersAsync(connection, ct, at, serverId, name,
                        Worker(101, "public.big", t0.AddMinutes(-150), wraparound: true, running: 3, phase: "vacuuming indexes", total: 1000, scanned: 400, passes: 3),
                        Worker(102, "public.small", windowEnd.AddMinutes(-10), wraparound: false, running: 3),
                        Worker(103, "public.other", windowEnd.AddMinutes(-25), wraparound: false, running: 3));
            }

            await PlantConfigAsync(connection, ct, serverId, name, windowEnd.AddMinutes(-20),
                ("autovacuum_max_workers", "3", null), ("autovacuum_vacuum_cost_limit", "-1", null), ("vacuum_cost_limit", "200", null), ("autovacuum_vacuum_cost_delay", "2", "ms"));

            var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (postgres)
            {
                var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(Context(serverId, name, windowStart, windowEnd));

                /* 24 busy samples across the stretch the unreadable login left unmeasured: it neither splits the run nor counts in it. */
                var saturated = Assert.Single(facts, f => f.Key == PgTargetFactKeys.AutovacuumWorkersSaturated);
                Assert.Equal(24.0, saturated.Metadata[PgTargetScorer.WorkersRunSamplesKey]);
                Assert.Equal(26.0, saturated.Value, precision: 6);
                Assert.Equal(1.0, saturated.Metadata[PgTargetScorer.WorkersRunOngoingKey]);
                Assert.Equal(3.0, saturated.Metadata[PgTargetScorer.WorkersUnreadableSamplesKey]);
                Assert.Equal(29.0, saturated.Metadata[PgTargetScorer.WorkersMeasuredSamplesKey]);
                Assert.Equal(3.0, saturated.Metadata[PgTargetScorer.WorkersMaxWorkersKey]);
                Assert.Equal(3.0, saturated.Metadata[PgTargetScorer.WorkersConfigMaxWorkersKey]);
                Assert.Equal(200.0, saturated.Metadata[PgTargetScorer.WorkersConfigCostLimitKey]);
                Assert.Equal(2.0, saturated.Metadata[PgTargetScorer.WorkersConfigCostDelayMsKey]);

                /* The worker on public.big: the longest, still running at the newest sample, a restart of an earlier run on the same relation. */
                var longRun = Assert.Single(facts, f => f.Key == PgTargetFactKeys.AutovacuumLongRun);
                Assert.Equal("public.big", longRun.ObjectName);
                Assert.Equal(Database, longRun.DatabaseName);
                Assert.Equal(181.0 / 60.0, longRun.Value, precision: 4);
                Assert.Equal(1.0, longRun.Metadata[PgTargetScorer.LongRunWraparoundKey]);
                Assert.Equal(2.0, longRun.Metadata[PgTargetScorer.LongRunRunsOnRelationKey]);
                Assert.Equal(3.0, longRun.Metadata[PgTargetScorer.LongRunIndexPassesKey]);
                Assert.Equal(0.4, longRun.Metadata[PgTargetScorer.LongRunProgressKey], precision: 6);
                Assert.Equal("vacuuming indexes", PgTargetScorer.PhaseName(longRun.Metadata[PgTargetScorer.LongRunPhaseKey]));
                Assert.Equal(2.0, longRun.Metadata[PgTargetScorer.WorkersConfigCostDelayMsKey]);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>#12132 review: an <c>autovacuum_vacuum_cost_delay</c> of -1 follows <c>vacuum_cost_delay</c>, so the workers still throttle at 2 ms and the advice must give the per-table line, not say "already 0".</summary>
    [Fact]
    public async Task Facts_AutovacuumCostDelayOfMinusOne_FollowsVacuumCostDelay_SoTheAdviceStillOffersTheUnthrottledLine()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live autovacuum workers fact pin.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            const string name = "darling-pg-av-workers-delay";
            var serverId = ServerIdHelper.GetDeterministicHashCode(name);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, name, MonitoredEngineKind.Postgres, 17, ct);

            var (windowStart, windowEnd, t0) = Window(32);
            for (var i = 0; i < 32; i++)
                await PlantWorkersAsync(connection, ct, t0.AddMinutes(i), serverId, name, Worker(101, "public.big", t0.AddMinutes(-150), wraparound: false, running: 1));

            await PlantConfigAsync(connection, ct, serverId, name, windowEnd.AddMinutes(-20),
                ("autovacuum_max_workers", "3", null), ("autovacuum_vacuum_cost_limit", "-1", null), ("vacuum_cost_limit", "200", null),
                ("autovacuum_vacuum_cost_delay", "-1", "ms"), ("vacuum_cost_delay", "2", "ms"));

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(Context(serverId, name, windowStart, windowEnd));

            var longRun = Assert.Single(facts, f => f.Key == PgTargetFactKeys.AutovacuumLongRun);
            Assert.Equal(2.0, longRun.Metadata[PgTargetScorer.WorkersConfigCostDelayMsKey]);

            var advice = PgTargetAdvice.Compose(PgTargetFactKeys.AutovacuumLongRun, new[] { longRun }.ToFactLookup())!;
            Assert.Equal("ALTER TABLE public.big SET (autovacuum_vacuum_cost_delay = 0);", advice.RemediationTsql);
            Assert.DoesNotContain("already 0", advice.Remediation, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task Facts_OneBusyMinute_AnIdleServer_AndAnUnreadableLogin_EmitNothing()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live autovacuum workers fact pin.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            var (windowStart, windowEnd, t0) = Window(30);
            var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (postgres)
            {
                var collector = new PgTargetFactCollector(postgres);

                /* One busy minute among idle samples, then a run of busy samples with a hole longer than the gap bound in the middle: neither is "held". */
                const string busy = "darling-pg-av-workers-brief";
                var busyId = ServerIdHelper.GetDeterministicHashCode(busy);
                await PgTargetFactCollectorTests.RegisterServerAsync(connection, busyId, busy, MonitoredEngineKind.Postgres, 17, ct);
                for (var i = 0; i < 30; i++)
                {
                    var at = t0.AddMinutes(i);
                    var saturated = i == 4 || i is >= 10 and < 16 || i is >= 24 and < 30;
                    if (!saturated)
                    {
                        if (i is >= 16 and < 24)
                            continue;   /* eight minutes with no sample at all */
                        await PlantIdleAsync(connection, ct, at, busyId, busy);
                    }
                    else
                    {
                        await PlantWorkersAsync(connection, ct, at, busyId, busy, Worker(201, "public.t", windowEnd.AddMinutes(-5), false, 2), Worker(202, "public.u", windowEnd.AddMinutes(-5), false, 2));
                    }
                }

                Assert.DoesNotContain(await collector.CollectFactsAsync(Context(busyId, busy, windowStart, windowEnd)), f => f.Key == PgTargetFactKeys.AutovacuumWorkersSaturated);

                /* A login that cannot see other backends for the whole window: the zero count is not a measurement, so there is no finding in either direction. */
                const string blind = "darling-pg-av-workers-blind";
                var blindId = ServerIdHelper.GetDeterministicHashCode(blind);
                await PgTargetFactCollectorTests.RegisterServerAsync(connection, blindId, blind, MonitoredEngineKind.Postgres, 17, ct);
                for (var i = 0; i < 30; i++)
                    await PlantIdleAsync(connection, ct, t0.AddMinutes(i), blindId, blind, readable: false);

                var blindFacts = await collector.CollectFactsAsync(Context(blindId, blind, windowStart, windowEnd));
                Assert.DoesNotContain(blindFacts, f => f.Key is PgTargetFactKeys.AutovacuumWorkersSaturated or PgTargetFactKeys.AutovacuumLongRun);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public void Scorer_GradesTheRunAndTheWorkerOnTheirBars_AndNothingUnderTheGate()
    {
        double Saturated(int samples, double minutes) => PgTargetScorer.ScoreBase(new Fact
        {
            Source = PgTargetSources.VacuumSource, Key = PgTargetFactKeys.AutovacuumWorkersSaturated, Value = minutes,
            Metadata = { [PgTargetScorer.WorkersRunSamplesKey] = samples, [PgTargetScorer.WorkersRunMinutesKey] = minutes },
        });
        double LongRun(double hours) => PgTargetScorer.ScoreBase(new Fact
        {
            Source = PgTargetSources.VacuumSource, Key = PgTargetFactKeys.AutovacuumLongRun, Value = hours,
            Metadata = { [PgTargetScorer.LongRunHoursKey] = hours },
        });

        Assert.Equal(0.0, Saturated(PgTargetScorer.SaturationMinSamples - 1, 600), precision: 9);
        Assert.Equal(0.5, Saturated(40, PgTargetScorer.SaturationConcerningMinutes), precision: 9);
        Assert.Equal(1.0, Saturated(300, PgTargetScorer.SaturationCriticalMinutes), precision: 9);
        Assert.Equal(0.0, LongRun(PgTargetScorer.LongRunConcerningHours - 0.01), precision: 9);
        Assert.Equal(0.5, LongRun(PgTargetScorer.LongRunConcerningHours), precision: 9);
        Assert.Equal(1.0, LongRun(PgTargetScorer.LongRunCriticalHours), precision: 9);
    }

    [Fact]
    public void Advice_StatesTheCurrentSetting_AndGivesTheLineOnlyWhenItDiffers()
    {
        static Fact Saturated() => new()
        {
            Source = PgTargetSources.VacuumSource, Key = PgTargetFactKeys.AutovacuumWorkersSaturated, Value = 90,
            Metadata =
            {
                [PgTargetScorer.WorkersRunSamplesKey] = 90, [PgTargetScorer.WorkersRunMinutesKey] = 90, [PgTargetScorer.WorkersMaxWorkersKey] = 3,
                [PgTargetScorer.WorkersMeasuredSamplesKey] = 100, [PgTargetScorer.WorkersSaturatedShareKey] = 0.9, [PgTargetScorer.WorkersRunOngoingKey] = 1,
            },
        };

        static Fact WithConfig(Fact fact, double? workers, double? cost, double? delay)
        {
            if (workers is { } w) fact.Metadata[PgTargetScorer.WorkersConfigMaxWorkersKey] = w;
            if (cost is { } c) fact.Metadata[PgTargetScorer.WorkersConfigCostLimitKey] = c;
            if (delay is { } d) fact.Metadata[PgTargetScorer.WorkersConfigCostDelayMsKey] = d;
            return fact;
        }

        static Fact Major(double major) => new() { Source = PgTargetSources.ConfigSource, Key = PgTargetFactKeys.ServerMajorVersion, Value = major };
        static IReadOnlyDictionary<string, Fact> Of(params Fact[] facts) => facts.ToFactLookup();

        /* The current value is stated, the raise differs from it, and the restart is named below PostgreSQL 18 and not from it. */
        var known = WithConfig(Saturated(), 3, 200, 2);
        var on17 = PgTargetAdvice.Compose(PgTargetFactKeys.AutovacuumWorkersSaturated, Of(known, Major(17)))!;
        Assert.Contains("autovacuum_max_workers is 3 now", on17.Remediation, StringComparison.Ordinal);
        Assert.InRange(on17.Remediation.IndexOf("Cost: more concurrent", StringComparison.Ordinal), 0, on17.Remediation.IndexOf("ALTER SYSTEM", StringComparison.Ordinal));
        Assert.Contains("ALTER SYSTEM SET autovacuum_max_workers = 6;", on17.RemediationTsql, StringComparison.Ordinal);
        Assert.Contains("ALTER SYSTEM SET autovacuum_vacuum_cost_limit = 400;", on17.RemediationTsql, StringComparison.Ordinal);
        Assert.Contains("needs a restart", on17.Remediation, StringComparison.Ordinal);
        var on18 = PgTargetAdvice.Compose(PgTargetFactKeys.AutovacuumWorkersSaturated, Of(known, Major(18)))!;
        Assert.Contains("a reload applies it", on18.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("needs a restart", on18.Remediation, StringComparison.Ordinal);

        /* No config snapshot: the value is not invented and no ALTER SYSTEM line is given. */
        var unknown = PgTargetAdvice.Compose(PgTargetFactKeys.AutovacuumWorkersSaturated, Of(Saturated()))!;
        Assert.Null(unknown.RemediationTsql);
        Assert.Contains("SHOW autovacuum_max_workers;", unknown.Remediation, StringComparison.Ordinal);

        /* A long run: the per-table line is given while the server still throttles, and not when autovacuum_vacuum_cost_delay is already 0. */
        static Fact LongRun(double delay) => WithConfig(new Fact
        {
            Source = PgTargetSources.VacuumSource, Key = PgTargetFactKeys.AutovacuumLongRun, Value = 3, ObjectName = "public.big", DatabaseName = Database,
            Metadata = { [PgTargetScorer.LongRunHoursKey] = 3, [PgTargetScorer.LongRunPhaseKey] = PgTargetScorer.PhaseCode("scanning heap") },
        }, null, null, delay);
        var throttled = PgTargetAdvice.Compose(PgTargetFactKeys.AutovacuumLongRun, Of(LongRun(2)))!;
        Assert.Equal("ALTER TABLE public.big SET (autovacuum_vacuum_cost_delay = 0);", throttled.RemediationTsql);
        var unthrottled = PgTargetAdvice.Compose(PgTargetFactKeys.AutovacuumLongRun, Of(LongRun(0)))!;
        Assert.Null(unthrottled.RemediationTsql);
        Assert.Contains("already 0", unthrottled.Remediation, StringComparison.Ordinal);
    }

    private static (DateTime Start, DateTime End, DateTime NaiveFirstSample) Window(int samples)
    {
        var end = DateTime.UtcNow.AddMinutes(-1);
        end = new DateTime(end.Year, end.Month, end.Day, end.Hour, end.Minute, 0, DateTimeKind.Utc);
        return (end.AddHours(-2), end, DateTime.SpecifyKind(end.AddMinutes(-(samples - 1)), DateTimeKind.Unspecified));
    }

    private static AnalysisContext Context(int serverId, string name, DateTime start, DateTime end) =>
        new() { ServerId = serverId, ServerName = name, TimeRangeStart = start, TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero };

    private sealed record WorkerRow(int Pid, string Relation, DateTime XactStart, bool Wraparound, int Running, string Phase, long? Total, long? Scanned, long? Passes);

    private static WorkerRow Worker(int pid, string relation, DateTime xactStart, bool wraparound, int running, string phase = "scanning heap", long? total = 1000, long? scanned = 100, long? passes = 0) =>
        new(pid, relation, xactStart, wraparound, running, phase, total, scanned, passes);

    /// <summary>One sample in the collector's own shape: a row per worker, or ONE row with a NULL pid and a zero count when none ran. An unreadable sample says so on its rows.</summary>
    private static async Task PlantIdleAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, int serverId, string name, bool readable = true)
    {
        var sql = $"INSERT INTO pg_autovacuum_workers (collection_id, collection_time, server_id, server_name, pid, datname, relid, relation, is_analyze, phase, "
            + "heap_blks_total, heap_blks_scanned, heap_blks_vacuumed, index_vacuum_count, to_prevent_wraparound, backend_start, xact_start, workers_running, max_workers, autovacuum_on, readable) "
            + $"VALUES ({CollectionIdGenerator.Next()}, {Ts(at)}, {serverId}, '{name}', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0, 3, true, {(readable ? "true" : "false")})";
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantWorkersAsync(NpgsqlConnection connection, CancellationToken ct, DateTime at, int serverId, string name, params WorkerRow[] workers)
    {
        foreach (var w in workers)
        {
            var sql = "INSERT INTO pg_autovacuum_workers (collection_id, collection_time, server_id, server_name, pid, datname, relid, relation, is_analyze, phase, "
                + "heap_blks_total, heap_blks_scanned, heap_blks_vacuumed, index_vacuum_count, to_prevent_wraparound, backend_start, xact_start, workers_running, max_workers, autovacuum_on, readable) "
                + $"VALUES ({CollectionIdGenerator.Next()}, {Ts(at)}, {serverId}, '{name}', {w.Pid}, '{Database}', {16_000 + w.Pid}, '{w.Relation}', false, '{w.Phase}', "
                + $"{(w.Total is { } t ? t.ToString(CultureInfo.InvariantCulture) : "NULL")}, {(w.Scanned is { } s ? s.ToString(CultureInfo.InvariantCulture) : "NULL")}, 0, "
                + $"{(w.Passes is { } p ? p.ToString(CultureInfo.InvariantCulture) : "NULL")}, {(w.Wraparound ? "true" : "false")}, {Ts(w.XactStart)}, {Ts(w.XactStart)}, {w.Running}, 3, true, true)";
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    private static string Ts(DateTime utc) => $"'{utc.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)}'::timestamp";

    private static async Task PlantConfigAsync(NpgsqlConnection connection, CancellationToken ct, int serverId, string name, DateTime at, params (string Name, string Setting, string? Unit)[] settings)
    {
        foreach (var (setting, value, unit) in settings)
        {
            await using var command = new NpgsqlCommand(
                "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype, source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc) "
                + $"VALUES ($1, {Ts(at)}, $2, $3, $4, $5, $6, 'Autovacuum', 'sighup', 'integer', 'configuration file', $5, $5, NULL, 0, false, NULL)", connection);
            command.Parameters.AddWithValue(CollectionIdGenerator.Next());
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(name);
            command.Parameters.AddWithValue(setting);
            command.Parameters.AddWithValue(value);
            command.Parameters.AddWithValue((object?)unit ?? DBNull.Value);
            await command.ExecuteNonQueryAsync(ct);
        }
    }
}
