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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The connection analysis (#12769) against a real store: the session spike's source, the storm, the dropped sessions and the holders.</summary>
[Collection("live-postgres")]
public sealed class PgTargetConnectionAnalysisTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the connection analysis tests.";
    private const int Server = -127690;
    private const string Name = "pm12769-analysis";

    private static readonly DateTime Start = new(2026, 1, 7, 10, 0, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static AnalysisContext Context() => new()
    {
        ServerId = Server, ServerName = Name, TimeRangeStart = Start, TimeRangeEnd = Start.AddHours(1), ServerUtcOffset = TimeSpan.Zero,
        Coverage = new WindowCoverage { NominalMs = 3_600_000, ObservedMs = 3_600_000, SampleCount = 60 },
    };

    [Fact]
    public async Task AJumpInIdleConnections_WithNoSessionCapture_RaisesTheSessionSpike()
    {
        await RunAsync(async (postgres, connection, ct) =>
        {
            /* 21 days of 20 to 22 backends in this hour, then 80. pg_session_states holds nothing at all. */
            await ExecAsync(connection, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, numbackends)
SELECT d * 100 + m, $3 - d * interval '1 day' + m * interval '1 minute', $1, $2, 'appdb', CASE WHEN d = 0 THEN 80 ELSE 20 + (d + m) % 3 END
FROM generate_series(0, 21) AS d CROSS JOIN generate_series(0, 59) AS m", ct, Server, Name, Start);

            var facts = await DetectAsync(postgres);

            var spike = Assert.Single(facts, f => f.Key == PgTargetFactKeys.AnomalySessionSpike);
            Assert.Equal(80, spike.Value);
        });
    }

    [Theory]
    [InlineData(500, true)]
    [InlineData(100, false)]
    public async Task ABurstOverAQuietBaseline_Fires_AndASmallOneDoesNot(int perMinute, bool fires)
    {
        await RunAsync(async (postgres, connection, ct) =>
        {
            await PlantCanaryAsync(connection, ct);
            await PlantHistoryAsync(connection, ct);
            await PlantWindowAsync(connection, m => 1_000_000 + m * perMinute, ct);
            await ExecAsync(connection, @"
INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, state, database_name, username, application_name, client_addr,
    connections, new_connections, long_idle_connections, is_total, is_other)
SELECT 900000 + m, $3 + m * interval '1 minute', $1, $2, 'idle', 'appdb', 'app', 'batch', '10.0.0.1', 30, 25, 0, false, false
FROM generate_series(0, 59) AS m", ct, Server, Name, Start);
            await ExecAsync(connection, @"
INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, connections, new_connections, long_idle_connections, is_total, is_other)
SELECT 910000 + m, $3 + m * interval '1 minute', $1, $2, 60, 40, 0, false, true
FROM generate_series(0, 59) AS m", ct, Server, Name, Start);

            var storm = (await DetectAsync(postgres)).SingleOrDefault(f => f.Key == PgTargetFactKeys.AnomalyConnectionStorm);

            Assert.Equal(fires, storm is not null);
            if (storm is not null)
            {
                Assert.Equal(perMinute, storm.Value);
                Assert.Equal(25, storm.Metadata[PgTargetConnectionNames.NewByApplication + "batch"]);
                Assert.Equal(25, storm.Metadata[PgTargetConnectionNames.NewByClient + "10.0.0.1"]);
                Assert.Equal(40, storm.Metadata[PgTargetConnectionNames.NewUnnamed]);
                var advice = PgTargetAdvice.Compose(storm.Key, new Dictionary<string, Fact> { [storm.Key] = storm })!;
                Assert.Contains("`batch`", advice.Investigation, StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task ACounterFall_AndAChangedServer_RaiseNoStorm()
    {
        await RunAsync(async (postgres, connection, ct) =>
        {
            await PlantCanaryAsync(connection, ct);
            await PlantHistoryAsync(connection, ct);
            /* A fall at minute 20, then another server's far higher counter from minute 40. */
            await PlantWindowAsync(connection, m => m < 20 ? 1_000_000 + m * 10 : m < 40 ? 5 + m * 10 : 9_000_000 + m * 10, ct);
            await ExecAsync(connection, @"
INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, postmaster_start_time)
SELECT m, $3 + m * interval '1 minute', $1, $2, CASE WHEN m < 40 THEN $3 - interval '9 days' ELSE $3 - interval '2 days' END
FROM generate_series(0, 59) AS m", ct, Server, Name, Start);

            Assert.DoesNotContain(await DetectAsync(postgres), f => f.Key == PgTargetFactKeys.AnomalyConnectionStorm);
        });
    }

    [Theory]
    [InlineData(600, true)]
    [InlineData(300, false)]
    public async Task WithNoBaseline_SixHundredAMinuteFires_AndThreeHundredDoesNot(int perMinute, bool fires)
    {
        await RunAsync(async (postgres, connection, ct) =>
        {
            await PlantCanaryAsync(connection, ct);
            await PlantWindowAsync(connection, m => 1_000_000 + m * perMinute, ct);

            var facts = await DetectAsync(postgres);

            Assert.Equal(fires, facts.Any(f => f.Key == PgTargetFactKeys.AnomalyConnectionStorm));
        });
    }

    [Theory]
    [InlineData(19, 100, false)]
    [InlineData(20, 500, false)]
    [InlineData(20, 400, true)]
    public async Task DroppedSessions_NeedTwentyAndFivePercent(int killed, int sessions, bool fires)
    {
        await RunAsync(async (postgres, connection, ct) =>
        {
            /* The counters step at minute 30. */
            await ExecAsync(connection, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, tup_returned,
    sessions, sessions_abandoned, sessions_fatal, sessions_killed)
SELECT m, $3 + m * interval '1 minute', $1, $2, 'appdb', 1000 + m, 0, 1000 + m,
    1000 + CASE WHEN m < 30 THEN 0 ELSE $4 END, 0, 0, CASE WHEN m < 30 THEN 0 ELSE $5 END
FROM generate_series(0, 59) AS m", ct, Server, Name, Start, sessions, killed);

            var dropped = (await new PgTargetFactCollector(postgres).CollectFactsAsync(Context()))
                .SingleOrDefault(f => f.Key == PgTargetFactKeys.SessionsDropped);

            Assert.Equal(fires, dropped is not null);
            if (dropped is null)
                return;
            Assert.Equal((double)killed, dropped.Value);
            Assert.Equal("appdb", dropped.DatabaseName);
            new FactScorer().ScoreAll([dropped]);
            Assert.InRange(dropped.Severity, 0.5, 1.0);
            var advice = PgTargetAdvice.Compose(dropped.Key, new Dictionary<string, Fact> { [dropped.Key] = dropped })!;
            Assert.Contains("mostly killed", advice.Headline, StringComparison.Ordinal);
            Assert.Contains("`appdb`", advice.Investigation, StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(3, true)]
    public async Task DroppedSessions_CountEveryDatabasesSessions_AndReadTheSameAsTheTrend(int scale, bool fires)
    {
        await RunAsync(async (postgres, connection, ct) =>
        {
            /* Filled every fifteenth minute. appdb drops sessions, quietdb and the shared row only add new ones, and resetdb's counters restart
               at minute 40, between two filled rows and to values above the old ones, so only the base counters show it. */
            await ExecAsync(connection, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, tup_returned,
    sessions, sessions_abandoned, sessions_fatal, sessions_killed)
SELECT m, $3 + m * interval '1 minute', $1, $2, d.name, CASE WHEN d.resets AND m >= 40 THEN m ELSE 1000 + m END, 0,
    CASE WHEN f.filled THEN m END, CASE WHEN f.filled THEN 10 + m * d.new_sessions END, CASE WHEN f.filled THEN m * d.abandoned END,
    CASE WHEN f.filled THEN 0 END, CASE WHEN f.filled THEN m * d.killed END
FROM generate_series(0, 59) AS m
CROSS JOIN (VALUES ('appdb', 10, $4, 0, false), ('quietdb', 20, 0, 0, false), (NULL, 1, 0, 0, false), ('resetdb', 5, 0, 1, true)) AS d(name, new_sessions, abandoned, killed, resets)
CROSS JOIN LATERAL (SELECT m % 15 = 0 AS filled) AS f", ct, Server, Name, Start, scale);

            long sessions = 0, abandoned = 0, killed = 0;
            foreach (var database in new[] { "appdb", "quietdb", null, "resetdb" })
            {
                var points = await DarlingPgTrendReader.GetDatabaseTrendAsync(postgres, Server, database, Start, Start.AddHours(1), 61, ct);
                sessions += points.Sum(p => p.Sessions ?? 0);
                abandoned += points.Sum(p => p.SessionsAbandoned ?? 0);
                killed += points.Sum(p => p.SessionsKilled ?? 0);
            }

            var dropped = (await new PgTargetFactCollector(postgres).CollectFactsAsync(Context()))
                .SingleOrDefault(f => f.Key == PgTargetFactKeys.SessionsDropped);

            /* resetdb: 15 and 15 before the restart, then all 45 of the row after it. */
            Assert.Equal(75, killed);
            Assert.Equal(fires, dropped is not null);
            if (dropped is null)
                return;
            Assert.Equal(sessions, dropped.Metadata["sessions"]);
            Assert.Equal(abandoned, dropped.Metadata["sessions_abandoned"]);
            Assert.Equal(killed, dropped.Metadata["sessions_killed"]);
            Assert.Equal("appdb", dropped.DatabaseName);
        });
    }

    /* #13294: the counters fall at minute 40 under the same stats_reset, as AlloyDB's do at a restart. */
    [Fact]
    public async Task DroppedSessions_AFallWithTheSameStamp_AddsNothing()
    {
        await RunAsync(async (postgres, connection, ct) =>
        {
            await ExecAsync(connection, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, tup_returned,
    sessions, sessions_abandoned, sessions_fatal, sessions_killed, stats_reset)
SELECT m, $3 + m * interval '1 minute', $1, $2, 'appdb', v.n, 0, v.n, v.n, 0, 0, v.n, $3 - interval '2 days'
FROM generate_series(0, 59) AS m
CROSS JOIN LATERAL (SELECT CASE WHEN m < 40 THEN 1000 ELSE 900 END + m AS n) AS v", ct, Server, Name, Start);

            var dropped = Assert.Single(await new PgTargetFactCollector(postgres).CollectFactsAsync(Context()), f => f.Key == PgTargetFactKeys.SessionsDropped);

            /* 59 intervals of one, less the one the restart hid. */
            Assert.Equal(58.0, dropped.Value);
            Assert.Equal(58.0, dropped.Metadata["sessions"]);
        });
    }

    [Fact]
    public async Task DroppedSessions_WithNoNewSession_ShowNoPercentage()
    {
        await RunAsync(async (postgres, connection, ct) =>
        {
            await ExecAsync(connection, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, tup_returned,
    sessions, sessions_abandoned, sessions_fatal, sessions_killed)
SELECT m, $3 + m * interval '1 minute', $1, $2, 'appdb', 1000 + m, 0, 1000 + m, 500, 0, 0, CASE WHEN m < 30 THEN 0 ELSE 25 END
FROM generate_series(0, 59) AS m", ct, Server, Name, Start);

            var dropped = Assert.Single(await new PgTargetFactCollector(postgres).CollectFactsAsync(Context()), f => f.Key == PgTargetFactKeys.SessionsDropped);

            Assert.False(dropped.Metadata.ContainsKey("dropped_share"));
            new FactScorer().ScoreAll([dropped]);
            Assert.Equal(0.5, dropped.Severity);
            var advice = PgTargetAdvice.Compose(dropped.Key, new Dictionary<string, Fact> { [dropped.Key] = dropped })!;
            Assert.Contains("against 0 new sessions: ", advice.Investigation, StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheSaturationCard_NamesTheHolders_WhenTheConnectionCollectorHasRows(bool withRows)
    {
        await RunAsync(async (postgres, connection, ct) =>
        {
            await ExecAsync(connection, @"
INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, category, context, vartype, source, boot_val, reset_val, pending_restart)
SELECT 1, $3 + interval '30 minutes', $1, $2, n, v, 'Test', 'postmaster', 'integer', 'default', v, v, false
FROM (VALUES ('max_connections', '100'), ('superuser_reserved_connections', '3')) AS c(n, v)", ct, Server, Name, Start);
            await ExecAsync(connection, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, numbackends)
SELECT m, $3 + m * interval '1 minute', $1, $2, 'appdb', CASE WHEN m = 30 THEN 90 ELSE 40 END
FROM generate_series(0, 59) AS m", ct, Server, Name, Start);
            if (withRows)
            {
                await ExecAsync(connection, @"
INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, state, database_name, username, application_name,
    connections, new_connections, long_idle_connections, is_total, is_other, total_connections)
VALUES (1, $3 + interval '30 minutes', $1, $2, 'idle', 'appdb', 'web', 'site', 70, 0, 40, false, false, NULL),
       (2, $3 + interval '30 minutes', $1, $2, 'active', 'appdb', 'etl', 'loader', 20, 0, 0, false, false, NULL),
       (3, $3 + interval '30 minutes', $1, $2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, true, false, 90)", ct, Server, Name, Start);
            }

            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(Context());

            var saturation = Assert.Single(facts, f => f.Key == PgTargetFactKeys.ConnectionSaturation);
            var advice = PgTargetAdvice.Compose(saturation.Key, facts.ToDictionary(f => f.Key, StringComparer.Ordinal))!;
            if (withRows)
            {
                Assert.Contains("`web` (70, 40 idle 10 minutes or more)", advice.Investigation, StringComparison.Ordinal);
                Assert.Contains("`loader` (20, 0 idle 10 minutes or more)", advice.Investigation, StringComparison.Ordinal);
            }
            else
            {
                Assert.DoesNotContain("connection capture", advice.Investigation, StringComparison.Ordinal);
            }
        });
    }

    /// <summary>#13474: 30 of the 90 connections are in the row without names. A lead of 50 is certain, a lead of 20 is not.</summary>
    [Theory]
    [InlineData(55, 5, true)]
    [InlineData(40, 20, false)]
    public async Task TheSaturationCard_StatesTheUnnamedConnections_AndCallsNoHolderTheLargestWhenTheyCouldBeMore(int first, int second, bool certain)
    {
        await RunAsync(async (postgres, connection, ct) =>
        {
            await ExecAsync(connection, @"
INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, category, context, vartype, source, boot_val, reset_val, pending_restart)
SELECT 1, $3 + interval '30 minutes', $1, $2, n, v, 'Test', 'postmaster', 'integer', 'default', v, v, false
FROM (VALUES ('max_connections', '100'), ('superuser_reserved_connections', '3')) AS c(n, v)", ct, Server, Name, Start);
            await ExecAsync(connection, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, numbackends)
SELECT m, $3 + m * interval '1 minute', $1, $2, 'appdb', CASE WHEN m = 30 THEN 90 ELSE 40 END
FROM generate_series(0, 59) AS m", ct, Server, Name, Start);
            await ExecAsync(connection, @"
INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, state, database_name, username, application_name,
    connections, new_connections, long_idle_connections, is_total, is_other, total_connections)
VALUES (1, $3 + interval '30 minutes', $1, $2, 'idle', 'appdb', 'web', 'site', $4, 0, 0, false, false, NULL),
       (2, $3 + interval '30 minutes', $1, $2, 'active', 'appdb', 'etl', 'loader', $5, 0, 0, false, false, NULL),
       (3, $3 + interval '30 minutes', $1, $2, NULL, NULL, NULL, NULL, 30, 0, 0, false, true, NULL),
       (4, $3 + interval '30 minutes', $1, $2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, true, false, 90)", ct, Server, Name, Start, first, second);

            var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(Context());

            var saturation = Assert.Single(facts, f => f.Key == PgTargetFactKeys.ConnectionSaturation);
            Assert.Equal(30, saturation.Metadata.GetValueOrDefault(PgTargetConnectionNames.HoldersUnnamed));
            var advice = PgTargetAdvice.Compose(saturation.Key, facts.ToDictionary(f => f.Key, StringComparer.Ordinal))!;
            Assert.Contains("30 connections", advice.Investigation, StringComparison.Ordinal);
            Assert.Equal(certain, advice.Investigation.Contains("Largest", StringComparison.Ordinal));
        });
    }

    private static Task<List<Fact>> DetectAsync(NpgsqlDataSource postgres) =>
        new PgTargetAnomalyDetector(postgres, new PgTargetBaselineProvider(postgres)).DetectAnomaliesAsync(Context());

    /// <summary>The pass gate needs a <c>pg_database_stats</c> row in the last 30 days.</summary>
    private static Task PlantCanaryAsync(NpgsqlConnection connection, CancellationToken ct) => ExecAsync(connection, @"
INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name)
VALUES (1, $3 - interval '1 day', $1, $2, 'appdb')", ct, Server, Name, Start);

    /// <summary>21 days of this hour at about ten new sessions a minute.</summary>
    private static Task PlantHistoryAsync(NpgsqlConnection connection, CancellationToken ct) => ExecAsync(connection, @"
INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, total_connections, sessions_established)
SELECT d * 100 + m, $3 - d * interval '1 day' + m * interval '1 minute', $1, $2, true, false, 30, m * 10 + (m % 3)
FROM generate_series(1, 21) AS d CROSS JOIN generate_series(0, 59) AS m", ct, Server, Name, Start);

    private static async Task PlantWindowAsync(NpgsqlConnection connection, Func<int, long> counter, CancellationToken ct)
    {
        for (var m = 0; m < 60; m++)
        {
            await ExecAsync(connection, @"
INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, total_connections, sessions_established)
VALUES (500000 + $4, $3 + $4 * interval '1 minute', $1, $2, true, false, 30, $5)", ct, Server, Name, Start, m, counter(m));
        }
    }

    private static async Task RunAsync(Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, Server, Name, MonitoredEngineKind.Postgres, 17, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(postgres, connection, ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 180 };
        foreach (var parameter in parameters)
            command.Parameters.AddWithValue(parameter);
        await command.ExecuteNonQueryAsync(ct);
    }
}
