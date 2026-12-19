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

/// <summary>#12187: the postmaster's LOG-level "could not fork" line is stored (the one LOG shape the error family keeps); other LOG lines still are not.</summary>
public sealed class PgLogExhaustionClassifierTests
{
    [Fact]
    public void ACouldNotForkLogLine_IsAnErrorEvent_AndAnOrdinaryLogLineIsDropped()
    {
        var classifier = new PgLogEventClassifier(TestLogHashKeys.Fixed);

        var kept = Assert.Single(classifier.Classify(
            "2026-09-24 01:54:43.008 UTC [83] LOG:  could not fork new process for connection: Resource temporarily unavailable\n"));
        Assert.Equal(PgLogFamilies.Error, kept.Family);
        Assert.Equal("LOG", kept.Severity);

        Assert.Empty(classifier.Classify("2026-09-24 01:54:43.008 UTC [83] LOG:  could not receive data from client\n"));
    }
}

/// <summary>#12187: the five classes through the scorer and the advice, from facts alone.</summary>
public sealed class PgLogExhaustionScoringTests
{
    private static Fact Make(string key, double events, params (string Key, double Value)[] meta)
    {
        var fact = new Fact { Source = PgTargetSources.DatabaseSource, Key = key, Value = events, Metadata = { ["window_hours"] = 24, ["text_matched"] = 0 } };
        foreach (var (k, v) in meta) fact.Metadata[k] = v;
        return fact;
    }

    private static AdviceBlock Advise(Fact fact) =>
        PgTargetAdvice.Compose(fact.Key, new Dictionary<string, Fact> { [fact.Key] = fact })!;

    [Theory]
    [InlineData(PgTargetFactKeys.PgLogDiskFull)]
    [InlineData(PgTargetFactKeys.PgLogOutOfMemory)]
    [InlineData(PgTargetFactKeys.PgLogTooManyConnections)]
    [InlineData(PgTargetFactKeys.PgLogForkFailed)]
    public void OneEvent_ScoresCritical_AndAnUnmeasuredClassScoresNothing(string key)
    {
        Assert.Equal(PgTargetScorer.LogExhaustionBand, PgTargetScorer.ScoreBase(Make(key, 1)));
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(Make(key, 0, ("unavailable", 1))));
    }

    [Fact]
    public void TheAuthBurst_NeedsTwentyInOneMinute_AndSaysTheBarIsUnmeasured()
    {
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(Make(PgTargetFactKeys.PgLogAuthBurst, 19, (PgTargetScorer.LogAuthMaxPerMinuteKey, 19))));
        var fired = Make(PgTargetFactKeys.PgLogAuthBurst, 25, (PgTargetScorer.LogAuthMaxPerMinuteKey, 20));
        Assert.Equal(PgTargetScorer.LogAuthBurstBand, PgTargetScorer.ScoreBase(fired));
        Assert.Equal(0, fired.Metadata["threshold_lineage"]);

        var advice = Advise(fired);
        Assert.Contains("unmeasured", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("do not carry the client address", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("pg_hba.conf", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("fail2ban", advice.Remediation, StringComparison.Ordinal);
    }

    [Fact]
    public void EachClassAdvice_NamesItsLevers_AndTheTimesSeen()
    {
        var seen = new[] { ("first_seen_unix", 1_790_000_000.0), ("last_seen_unix", 1_790_003_600.0) };

        var disk = Advise(Make(PgTargetFactKeys.PgLogDiskFull, 3, seen.Append((PgTargetScorer.LogSettingTempFileLimitKbKey, -1)).ToArray()));
        Assert.Contains("get_pg_host_stats", disk.Remediation, StringComparison.Ordinal);
        Assert.Contains("ALTER SYSTEM SET temp_file_limit", disk.Remediation, StringComparison.Ordinal);
        Assert.Contains("first at 2026-09-21", disk.Headline, StringComparison.Ordinal);

        var diskLimited = Advise(Make(PgTargetFactKeys.PgLogDiskFull, 3, (PgTargetScorer.LogSettingTempFileLimitKbKey, 52428800)));
        Assert.Contains("temp_file_limit is already 50GB", diskLimited.Remediation, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER SYSTEM SET temp_file_limit", diskLimited.Remediation, StringComparison.Ordinal);

        var oom = Advise(Make(PgTargetFactKeys.PgLogOutOfMemory, 2, (PgTargetScorer.LogSettingWorkMemKbKey, 65536)));
        Assert.Contains("work_mem is 64MB", oom.Investigation, StringComparison.Ordinal);
        Assert.Contains("hash_mem_multiplier", oom.Remediation, StringComparison.Ordinal);
        Assert.Contains("maintenance_work_mem", oom.Remediation, StringComparison.Ordinal);
        Assert.Contains("vm.overcommit_memory", oom.Remediation, StringComparison.Ordinal);

        var conns = Advise(Make(PgTargetFactKeys.PgLogTooManyConnections, 5,
            (PgTargetScorer.LogSettingMaxConnectionsKey, 100), (PgTargetScorer.LogSettingReservedConnectionsKey, 3)));
        Assert.Contains("max_connections is 100", conns.Investigation, StringComparison.Ordinal);
        Assert.Contains("superuser_reserved_connections (3)", conns.Investigation, StringComparison.Ordinal);
        Assert.Contains("PgBouncer", conns.Remediation, StringComparison.Ordinal);

        var fork = Advise(Make(PgTargetFactKeys.PgLogForkFailed, 1));
        Assert.Contains("ulimit -u", fork.Remediation, StringComparison.Ordinal);
        Assert.Contains("English message text only", fork.Investigation, StringComparison.Ordinal);

        var text = Advise(Make(PgTargetFactKeys.PgLogOutOfMemory, 4)).Investigation;
        Assert.DoesNotContain("English-only", text, StringComparison.Ordinal);
        var textMatched = Advise(Make(PgTargetFactKeys.PgLogOutOfMemory, 4, ("text_matched", 4))).Investigation;
        Assert.Contains("English-only", textMatched, StringComparison.Ordinal);
    }
}

/// <summary>#12187: the facts read stored error rows once each, inside the window, by SQLSTATE where one is stored and by the English message where none is.</summary>
[Collection("live-postgres")]
public sealed class PgLogExhaustionFactLiveTests
{
    private const string ServerName = "pgtarget-log-exhaustion";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static async Task<(NpgsqlConnection Connection, NpgsqlDataSource Postgres, string Cs)> OpenAsync(CancellationToken ct)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the log exhaustion fact test.");
        var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);
        return (connection, NpgsqlDataSource.Create(cs!), cs!);
    }

    [Fact]
    public async Task EachClass_Fires_BySqlState_WithCountFirstAndLast_AndDedupesTheOverlappingTail()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, postgres, cs) = await OpenAsync(ct);
        await using var _ = postgres;
        var ok = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-6);

            await PlantAsync(connection, start.AddHours(1), "53100", "ERROR", "could not extend file \"base/1/2\": No space left on device", "d1", ct);
            await PlantAsync(connection, start.AddHours(1).AddMinutes(1), "53100", "ERROR", "could not extend file \"base/1/2\": No space left on device", "d1", ct);
            await PlantAsync(connection, start.AddHours(3), "53100", "ERROR", "could not write to file \"pg_wal/x\"", "d2", ct);
            await PlantAsync(connection, start.AddHours(2), "53200", "ERROR", "out of memory", "m1", ct);
            await PlantAsync(connection, start.AddHours(2), "53300", "FATAL", "sorry, too many clients already", "c1", ct);
            await PlantAsync(connection, start.AddHours(4), null, "LOG", "could not fork new process for connection: Resource temporarily unavailable", "f1", ct);
            for (var i = 0; i < 20; i++)
                await PlantAsync(connection, start.AddHours(5).AddSeconds(i * 2), "28P01", "FATAL", "password authentication failed for user \"app\"", "a" + i, ct);
            /* Outside the window, and a different SQLSTATE, count for nothing. */
            await PlantAsync(connection, start.AddHours(-2), "53100", "ERROR", "No space left on device", "d3", ct);
            await PlantAsync(connection, start.AddHours(2), "42P01", "ERROR", "relation \"x\" does not exist", "o1", ct);

            var facts = await CollectAsync(postgres, start, end);

            var disk = Assert.Single(facts, f => f.Key == PgTargetFactKeys.PgLogDiskFull);
            Assert.Equal(2, disk.Value);
            Assert.Equal(0, disk.Metadata["text_matched"]);
            Assert.Equal((double)new DateTimeOffset(DateTime.SpecifyKind(start.AddHours(1), DateTimeKind.Utc)).ToUnixTimeSeconds(), disk.Metadata["first_seen_unix"]);
            Assert.Equal((double)new DateTimeOffset(DateTime.SpecifyKind(start.AddHours(3), DateTimeKind.Utc)).ToUnixTimeSeconds(), disk.Metadata["last_seen_unix"]);
            Assert.Equal(PgTargetScorer.LogExhaustionBand, PgTargetScorer.ScoreBase(disk));

            Assert.Equal(1, Assert.Single(facts, f => f.Key == PgTargetFactKeys.PgLogOutOfMemory).Value);
            Assert.Equal(1, Assert.Single(facts, f => f.Key == PgTargetFactKeys.PgLogTooManyConnections).Value);
            var fork = Assert.Single(facts, f => f.Key == PgTargetFactKeys.PgLogForkFailed);
            Assert.Equal(1, fork.Value);
            Assert.Equal(1, fork.Metadata["text_matched"]);

            var auth = Assert.Single(facts, f => f.Key == PgTargetFactKeys.PgLogAuthBurst);
            Assert.Equal(20, auth.Value);
            Assert.Equal(20, auth.Metadata[PgTargetScorer.LogAuthMaxPerMinuteKey]);
            Assert.Equal(PgTargetScorer.LogAuthBurstBand, PgTargetScorer.ScoreBase(auth));
            ok = true;
        }
        finally
        {
            await connection.DisposeAsync();
            await LiveStoreCleanup.RunAsync(cs, ok, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TheAuthBurst_StaysClearBelowTwentyInAMinute_EvenWhenManyAreSpreadOverTheWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, postgres, cs) = await OpenAsync(ct);
        await using var _ = postgres;
        var ok = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-6);

            /* 19 inside one minute, then 19 more a half hour later: 38 in the window, never more than 19 in any minute. */
            for (var i = 0; i < 19; i++)
            {
                await PlantAsync(connection, start.AddHours(1).AddSeconds(i * 3), "28P01", "FATAL", "password authentication failed for user \"app\"", "a" + i, ct);
                await PlantAsync(connection, start.AddHours(2).AddSeconds(i * 3), "28P01", "FATAL", "password authentication failed for user \"app\"", "b" + i, ct);
            }

            Assert.DoesNotContain(await CollectAsync(postgres, start, end), f => f.Key == PgTargetFactKeys.PgLogAuthBurst);

            /* The twentieth inside the first minute makes the burst. */
            await PlantAsync(connection, start.AddHours(1).AddSeconds(58), "28P01", "FATAL", "password authentication failed for user \"app\"", "a19", ct);
            var burst = Assert.Single(await CollectAsync(postgres, start, end), f => f.Key == PgTargetFactKeys.PgLogAuthBurst);
            Assert.Equal(20, burst.Metadata[PgTargetScorer.LogAuthMaxPerMinuteKey]);
            Assert.Equal(39, burst.Value);
            ok = true;
        }
        finally
        {
            await connection.DisposeAsync();
            await LiveStoreCleanup.RunAsync(cs, ok, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ANonEnglishMessage_WithTheSqlStateStored_StillMatches_AndWithoutOne_ReadsUnmeasured()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, postgres, cs) = await OpenAsync(ct);
        await using var _ = postgres;
        var ok = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-6);
            await PlantSettingAsync(connection, end.AddMinutes(-5), "lc_messages", "de_DE.UTF-8", ct);

            await PlantAsync(connection, start.AddHours(1), "53200", "ERROR", "Speicher aufgebraucht", "m1", ct);
            var facts = await CollectAsync(postgres, start, end);
            var oom = Assert.Single(facts, f => f.Key == PgTargetFactKeys.PgLogOutOfMemory);
            Assert.Equal(1, oom.Value);
            Assert.Equal(0, oom.Metadata["text_matched"]);
            Assert.DoesNotContain("unavailable", oom.Metadata.Keys);

            /* A different window's log carries no SQLSTATE: the German text matches nothing, and the zero is said to be unmeasured. */
            await DeleteRowsAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);
            await PlantSettingAsync(connection, end.AddMinutes(-5), "lc_messages", "de_DE.UTF-8", ct);
            await PlantAsync(connection, start.AddHours(1), null, "ERROR", "Speicher aufgebraucht", "m2", ct);

            var unmeasured = (await CollectAsync(postgres, start, end)).Where(f => f.Key.StartsWith("PG_LOG_", StringComparison.Ordinal)).ToList();
            Assert.Equal(5, unmeasured.Count);
            Assert.All(unmeasured, f =>
            {
                Assert.Equal(1, f.Metadata["unavailable"]);
                Assert.Equal(1, f.Metadata["reason_lc_messages"]);
                Assert.Equal(0.0, PgTargetScorer.ScoreBase(f));
            });
            ok = true;
        }
        finally
        {
            await connection.DisposeAsync();
            await LiveStoreCleanup.RunAsync(cs, ok, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task WithNoSqlStateStored_TheEnglishMessageMatches_AndNoRowsGiveNoFact()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, postgres, cs) = await OpenAsync(ct);
        await using var _ = postgres;
        var ok = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-6);

            Assert.DoesNotContain(await CollectAsync(postgres, start, end), f => f.Key.StartsWith("PG_LOG_", StringComparison.Ordinal));

            await PlantAsync(connection, start.AddHours(1), null, "ERROR", "could not extend file \"base/1/2\": No space left on device", "d1", ct);
            await PlantAsync(connection, start.AddHours(2), null, "ERROR", "out of memory", "m1", ct);
            await PlantAsync(connection, start.AddHours(3), null, "FATAL", "remaining connection slots are reserved for roles with the SUPERUSER attribute", "c1", ct);

            var facts = await CollectAsync(postgres, start, end);
            Assert.Equal(1, Assert.Single(facts, f => f.Key == PgTargetFactKeys.PgLogDiskFull).Value);
            Assert.Equal(1, Assert.Single(facts, f => f.Key == PgTargetFactKeys.PgLogDiskFull).Metadata["text_matched"]);
            Assert.Equal(1, Assert.Single(facts, f => f.Key == PgTargetFactKeys.PgLogOutOfMemory).Value);
            Assert.Equal(1, Assert.Single(facts, f => f.Key == PgTargetFactKeys.PgLogTooManyConnections).Value);
            Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.PgLogAuthBurst);
            ok = true;
        }
        finally
        {
            await connection.DisposeAsync();
            await LiveStoreCleanup.RunAsync(cs, ok, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task<IReadOnlyList<Fact>> CollectAsync(NpgsqlDataSource postgres, DateTime start, DateTime end)
    {
        var collector = new PgTargetFactCollector(postgres);
        var context = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = start,
            TimeRangeEnd = end,
            ServerUtcOffset = TimeSpan.Zero,
        };
        return await collector.CollectFactsAsync(context);
    }

    /* collection_time is the event's time plus a minute: inside the window for every planted row. */
    private static async Task PlantAsync(
        NpgsqlConnection connection, DateTime at, string? sqlState, string severity, string message, string hash, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, sqlstate, message, raw_line_hash)
VALUES ($1,$2,$3,$4,$5,'error',$6,$7,$8,$9)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at.AddMinutes(1));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(severity);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)sqlState ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        command.Parameters.AddWithValue(message);
        command.Parameters.AddWithValue(hash);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantSettingAsync(NpgsqlConnection connection, DateTime at, string name, string setting, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            @"INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype, source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc)
VALUES ($1, $2, $3, $4, $5, $6, NULL, 'Test', 'superuser', 'string', 'configuration file', $6, $6, NULL, NULL, false, NULL)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(name);
        command.Parameters.AddWithValue(setting);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_log_events WHERE server_id = {ServerId}; " +
            $"DELETE FROM pg_server_config WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_findings WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_muted WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
