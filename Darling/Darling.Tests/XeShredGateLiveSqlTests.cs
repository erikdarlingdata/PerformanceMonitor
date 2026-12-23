/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6868: on an Azure SQL Managed Instance <c>sys.dm_xe_session_targets.execution_count</c> reads 0 on every target even
/// with events in the ring buffer, so the #4200 gate (skip the cast and shred when the count equals the stored prior)
/// compared 0 with 0 on every run after the first and never collected a deadlock or a blocked process report. A fresh
/// session on a boxed server reads 0 as well, so it stands in for the Managed Instance: the real batch, with a stored
/// prior of 0 and a current count of 0, must shred (<c>shred_gated</c> = 0).
///
/// <para>Gated on <c>DARLING_TEST_SQL</c> (the SQL Server host; optional <c>DARLING_TEST_SQL_USER</c> and
/// <c>DARLING_TEST_SQL_PASSWORD</c> for SQL auth), so it skips where the runner has no SQL Server. Each test CREATEs and DROPs
/// its own server-scoped session in the own-name form and never touches the shared sessions a live install collects from.
/// <c>DARLING_TEST_SQL_READONLY=1</c> skips the class: it creates a session, and a server that holds real monitoring data
/// must not get one.</para>
///
/// <para>#9518: the blocked-process batch reads <c>blocked process threshold (s)</c> first and reads nothing of its session when
/// the setting is 0 in use. Each blocked-process test reads it and runs on the side it covers: the gate test where the threshold
/// is set, the threshold-off test where it is 0. The leg's server has it set, so the threshold-off test sets it to 0 for its own
/// run with the admin pair (<c>DARLING_TEST_SQL_ADMIN_USER</c> and <c>DARLING_TEST_SQL_ADMIN_PASSWORD</c>) and puts the configured
/// value back; without the admin pair it runs only on a server whose threshold is already 0. No other test here changes the setting.</para>
/// </summary>
[Trait("LiveSql", "leg")]
public sealed class XeShredGateLiveSqlTests
{
    /* The main pair is the product's connection (the leg sets it to the monitoring login). The admin pair, when the run sets it, is the scaffolding's:
       the one server setting the threshold-off test changes. */
    private static bool AdminPairIsSet() => !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER"));

    private static string? ConnectionString(string applicationName, bool admin = false)
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrEmpty(host) || Environment.GetEnvironmentVariable("DARLING_TEST_SQL_READONLY") == "1")
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD");
        if (admin && AdminPairIsSet())
        {
            user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER");
            password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_PASSWORD");
        }

        var builder = new SqlConnectionStringBuilder
        {
            DataSource = host,
            InitialCatalog = "master",
            TrustServerCertificate = true,
            Encrypt = SqlConnectionEncryptOption.Optional,
            ApplicationName = applicationName,
            Pooling = false,
            IntegratedSecurity = string.IsNullOrEmpty(user),
        };

        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = password ?? string.Empty;
        }

        return builder.ConnectionString;
    }

    private const string SkipMessage =
        "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live XE shred gate tests; DARLING_TEST_SQL_READONLY=1 skips them.";

    private static async Task ExecuteAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static CollectorContext MakeContext(string sessionName, IReadOnlyDictionary<string, string> state)
        => new()
        {
            ServerId = 1,
            ServerName = "live-sql",
            CollectionTime = DateTime.UtcNow,
            Deltas = null!,
            State = state,
            AlwaysOnSessionName = sessionName,
            Watermark = DateTime.UtcNow.AddMinutes(-10),
        };

    /// <summary>The shred_gated measurement one real run of the collector's batch and its own <c>ReadAsync</c> produced.</summary>
    private static async Task<long> RunAndReadShredGatedAsync<TRow>(
        string connectionString, CollectorDefinitionBase<TRow> collector, string measurementLabel, string sessionName, string? priorCount, CancellationToken ct)
    {
        var state = priorCount is null
            ? CollectorContext.NoState
            : new Dictionary<string, string> { [XeShredGate.KeyFor(null)] = priorCount };
        var context = MakeContext(sessionName, state);
        var query = collector.BuildQuery(context);

        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
        await using DbDataReader reader = await command.ExecuteReaderAsync(ct);
        await collector.ReadAsync(reader, context, ct);

        return context.Measurements.Single(m => m.Label == measurementLabel).Value;
    }

    /// <summary>#9518: the server's <c>blocked process threshold (s)</c> in use, which decides the path the blocked-process batch takes.</summary>
    private static async Task<int> BlockedProcessThresholdAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(
            "SELECT CONVERT(integer, c.value_in_use) FROM sys.configurations AS c WHERE c.name = N'" + BlockedProcessThresholdOffNote.SettingName + "';",
            connection) { CommandTimeout = 60 };
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>The configured values (not the values in use) of the threshold and of <c>show advanced options</c>, so a run that changes them puts them back.</summary>
    private static async Task<(int Threshold, int ShowAdvanced)> ConfiguredValuesAsync(string adminConnectionString, CancellationToken ct)
    {
        await using var connection = new SqlConnection(adminConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(
            "SELECT CONVERT(integer, MAX(CASE WHEN c.name = N'" + BlockedProcessThresholdOffNote.SettingName + "' THEN CONVERT(integer, c.value) END)), "
            + "CONVERT(integer, MAX(CASE WHEN c.name = N'show advanced options' THEN CONVERT(integer, c.value) END)) FROM sys.configurations AS c;",
            connection) { CommandTimeout = 60 };
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt32(0), reader.GetInt32(1));
    }

    /// <summary>Sets <c>blocked process threshold (s)</c> and <c>show advanced options</c> and makes both take effect; the threshold is an advanced option, so the first is on while it is set.</summary>
    private static async Task SetConfiguredValuesAsync(string adminConnectionString, int threshold, int showAdvanced, CancellationToken ct)
        => await ExecuteAsync(
            adminConnectionString,
            "EXEC sp_configure N'show advanced options', 1; RECONFIGURE; "
            + "EXEC sp_configure N'" + BlockedProcessThresholdOffNote.SettingName + "', " + threshold.ToString(CultureInfo.InvariantCulture) + "; RECONFIGURE; "
            + "EXEC sp_configure N'show advanced options', " + showAdvanced.ToString(CultureInfo.InvariantCulture) + "; RECONFIGURE;",
            ct);

    private static string CreateSql(string sessionName, string eventName)
        => "CREATE EVENT SESSION [" + sessionName + "] ON SERVER ADD EVENT " + eventName
           + " ADD TARGET package0.ring_buffer (SET max_memory = 4096)"
           + " WITH (MAX_DISPATCH_LATENCY = 5 SECONDS, STARTUP_STATE = OFF);"
           + " ALTER EVENT SESSION [" + sessionName + "] ON SERVER STATE = START;";

    [Fact]
    public async Task BlockedProcessBatch_CountZeroAgainstPriorZero_Shreds()
    {
        var connectionString = ConnectionString("pm-6868-bpr-live-test");
        Assert.SkipWhen(connectionString is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;
        /* #9518: with the threshold at 0 the batch never reaches the gate. BlockedProcessBatch_ThresholdZero_ReadsNothingOfTheSession covers that server. */
        Assert.SkipWhen(
            await BlockedProcessThresholdAsync(connectionString!, ct) == 0,
            "This server's 'blocked process threshold (s)' is 0 in use, so the blocked-process batch does not reach the gate.");
        var sessionName = AlwaysOnXeSessions.OwnNameFor(
            LongQueryCompletionsCollector.DarlingProduct, Guid.NewGuid().ToString("N")[..8], AlwaysOnXeSessionKind.BlockedProcess);

        var created = false;
        try
        {
            await ExecuteAsync(connectionString!, CreateSql(sessionName, "sqlserver.blocked_process_report"), ct);
            created = true;

            Assert.Equal(0, await RunAndReadShredGatedAsync(connectionString!, BlockedProcessReportCollector.Instance,
                BlockedProcessReportCollector.ShredGatedMeasurement, sessionName, "0", ct));
            Assert.Equal(0, await RunAndReadShredGatedAsync(connectionString!, BlockedProcessReportCollector.Instance,
                BlockedProcessReportCollector.ShredGatedMeasurement, sessionName, null, ct));
        }
        finally
        {
            if (created)
            {
                await ExecuteAsync(connectionString!, "DROP EVENT SESSION [" + sessionName + "] ON SERVER;", CancellationToken.None);
            }
        }
    }

    /// <summary>
    /// #9518: on a server whose threshold is 0 the real batch, pointed at a session that exists and is running, reads the setting
    /// and nothing of the session. The reader keeps only the off count from the gate row when the threshold is 0, so the proof
    /// that the session was not read is the gate row itself: its counter column is NULL, where a batch that read the running
    /// session carries the session's own counter (0 on an empty ring buffer). The run carries the off count and the batch still
    /// hands the host its probe-failure result set. A server whose threshold is set (the leg's) is taken to 0 for the run with the
    /// admin pair, and its configured threshold and <c>show advanced options</c> are put back whether the run passes or fails.
    /// </summary>
    [Fact]
    public async Task BlockedProcessBatch_ThresholdZero_ReadsNothingOfTheSession()
    {
        var connectionString = ConnectionString("pm-9518-bpr-off-live-test");
        Assert.SkipWhen(connectionString is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;
        var threshold = await BlockedProcessThresholdAsync(connectionString!, ct);
        var adminConnectionString = ConnectionString("pm-9518-bpr-off-admin", admin: true);
        Assert.SkipWhen(
            threshold != 0 && !AdminPairIsSet(),
            "Runs where 'blocked process threshold (s)' is 0 in use, or where DARLING_TEST_SQL_ADMIN_USER is set so the test can set it to 0 for its own run. This server's is "
            + threshold.ToString(CultureInfo.InvariantCulture) + ".");
        var sessionName = AlwaysOnXeSessions.OwnNameFor(
            LongQueryCompletionsCollector.DarlingProduct, Guid.NewGuid().ToString("N")[..8], AlwaysOnXeSessionKind.BlockedProcess);

        (int Threshold, int ShowAdvanced)? changedFrom = null;
        var created = false;
        try
        {
            if (threshold != 0)
            {
                /* The configured values are read first, so the finally block puts back what the server held and not what was in use. */
                var configured = await ConfiguredValuesAsync(adminConnectionString!, ct);
                changedFrom = configured;
                await SetConfiguredValuesAsync(adminConnectionString!, 0, configured.ShowAdvanced, ct);
                Assert.Equal(0, await BlockedProcessThresholdAsync(connectionString!, ct));
            }

            await ExecuteAsync(connectionString!, CreateSql(sessionName, "sqlserver.blocked_process_report"), ct);
            created = true;

            foreach (var capturePlanXml in new[] { false, true })
            {
                var context = new CollectorContext
                {
                    ServerId = 1,
                    ServerName = "live-sql",
                    CollectionTime = DateTime.UtcNow,
                    Deltas = null!,
                    State = CollectorContext.NoState,
                    AlwaysOnSessionName = sessionName,
                    Watermark = DateTime.UtcNow.AddMinutes(-10),
                    CapturePlanXml = capturePlanXml,
                };
                var query = BlockedProcessReportCollector.Instance.BuildQuery(context);

                await using var connection = new SqlConnection(connectionString);
                await connection.OpenAsync(ct);
                await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
                await using DbDataReader reader = await command.ExecuteReaderAsync(ct);

                /* The empty payload has the payload's own shape. */
                Assert.Equal(capturePlanXml ? 7 : 5, reader.FieldCount);

                var rows = await BlockedProcessReportCollector.Instance.ReadAsync(reader, context, ct);

                Assert.Empty(rows);
                Assert.Empty(context.StagedItemState);
                Assert.DoesNotContain(context.Measurements, m => m.Label == BlockedProcessReportCollector.ShredGatedMeasurement);
                Assert.Equal(1, context.Measurements.Single(m => m.Label == BlockedProcessReportCollector.ThresholdOffMeasurement).Value);
                Assert.True(BlockedProcessThresholdOffNote.TryParse(CollectorMeasurementNote.Render(context.Measurements)));

                /* ReadAsync leaves the reader on the gate row. Its first column is the session's own execution_count: NULL when the
                   batch took the zero-threshold branch, the counter of the running session (0 on an empty ring buffer) when it read the session. */
                Assert.True(reader.IsDBNull(0));

                /* The host reads the probe-failure set next: present, and empty. */
                Assert.True(await reader.NextResultAsync(ct));
                Assert.False(await reader.ReadAsync(ct));
                Assert.False(await reader.NextResultAsync(ct));
            }
        }
        finally
        {
            try
            {
                if (created)
                {
                    await ExecuteAsync(connectionString!, "DROP EVENT SESSION [" + sessionName + "] ON SERVER;", CancellationToken.None);
                }
            }
            finally
            {
                if (changedFrom is { } previous)
                {
                    await SetConfiguredValuesAsync(adminConnectionString!, previous.Threshold, previous.ShowAdvanced, CancellationToken.None);
                }
            }
        }
    }

    /* #12812: the session carries a batch event under the blocked-process session's name, so its count moves without a blocked process. */
    [Fact]
    public async Task BlockedProcessBatch_SameCount_SkipsOnlyInTheSameSession()
    {
        var connectionString = ConnectionString("pm-12812-gate-live-test");
        Assert.SkipWhen(connectionString is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(
            await BlockedProcessThresholdAsync(connectionString!, ct) == 0,
            "This server's 'blocked process threshold (s)' is 0 in use, so the blocked-process batch does not reach the gate.");
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var sessionName = AlwaysOnXeSessions.OwnNameFor(
            LongQueryCompletionsCollector.DarlingProduct, suffix, AlwaysOnXeSessionKind.BlockedProcess);
        var applicationName = "pm-12812-events-" + suffix;

        async Task<(long Gated, IReadOnlyDictionary<string, string> State)> CollectAsync(IReadOnlyDictionary<string, string> state)
        {
            var context = MakeContext(sessionName, state);
            var query = BlockedProcessReportCollector.Instance.BuildQuery(context);

            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync(ct);
            await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
            await using DbDataReader reader = await command.ExecuteReaderAsync(ct);
            await BlockedProcessReportCollector.Instance.ReadAsync(reader, context, ct);

            return (context.Measurements.Single(m => m.Label == BlockedProcessReportCollector.ShredGatedMeasurement).Value, context.StagedItemState);
        }

        var created = false;
        try
        {
            await ExecuteAsync(connectionString!,
                CreateSql(sessionName, "sqlserver.sql_batch_completed (WHERE sqlserver.client_app_name = N'" + applicationName + "')"), ct);
            created = true;
            await ExecuteAsync(ConnectionString(applicationName)!, "SELECT 1;", ct);

            var countKey = XeShredGate.KeyFor(null);
            var positionKey = RingBufferLossAccounting.KeyFor(null);
            var first = await CollectAsync(CollectorContext.NoState);
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (XeShredGate.ReadLast(first.State, null) is null or 0 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(TimeSpan.FromSeconds(1), ct);
                first = await CollectAsync(CollectorContext.NoState);
            }

            var state = new Dictionary<string, string> { [countKey] = first.State[countKey], [positionKey] = first.State[positionKey] };
            Assert.Equal(1, (await CollectAsync(state)).Gated);

            var position = RingBufferLoss.TryParseState(state[positionKey])!.Value;
            state[positionKey] = RingBufferLoss.ToStateValue(position with { Created = position.Created.AddMinutes(-5) });
            Assert.Equal(0, (await CollectAsync(state)).Gated);

            state.Remove(positionKey);
            Assert.Equal(0, (await CollectAsync(state)).Gated);
        }
        finally
        {
            if (created)
            {
                await ExecuteAsync(connectionString!, "DROP EVENT SESSION [" + sessionName + "] ON SERVER;", CancellationToken.None);
            }
        }
    }

    /* #12802: the session captures only this test's application name, so the collector's own reads add no event. */
    [Fact]
    public async Task LongQueryBatch_NothingNew_ReadsNoRows_AndTheNextEventIsReadWithItsColumns()
    {
        var connectionString = ConnectionString("pm-12802-long-query-read");
        Assert.SkipWhen(connectionString is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var sessionName = LongQueryCompletionsCollector.XeSessionNameFor(LongQueryCompletionsCollector.DarlingProduct, suffix);
        var applicationName = "pm-12802-events-" + suffix;
        var events = ConnectionString(applicationName)!;
        var watermark = DateTime.UtcNow.AddMinutes(-10);
        var positionKey = RingBufferLossAccounting.KeyFor(null);
        var countKey = XeShredGate.KeyFor(null);

        async Task<(List<LongQueryCompletionsCollector.Row> Rows, IReadOnlyDictionary<string, string> State)> CollectAsync(
            IReadOnlyDictionary<string, string> state)
        {
            var context = new CollectorContext
            {
                ServerId = 1,
                ServerName = "live-sql",
                CollectionTime = DateTime.UtcNow,
                Deltas = null!,
                State = state,
                LongQuerySessionName = sessionName,
                Watermark = watermark,
            };
            var query = LongQueryCompletionsCollector.Instance.BuildQuery(context);

            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync(ct);
            await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
            await using DbDataReader reader = await command.ExecuteReaderAsync(ct);
            var rows = await LongQueryCompletionsCollector.Instance.ReadAsync(reader, context, ct);
            context.LandStagedItemState();
            return (rows, new Dictionary<string, string>(context.PendingState));
        }

        /* The ring buffer gets an event up to MAX_DISPATCH_LATENCY after the batch ends. */
        async Task<(List<LongQueryCompletionsCollector.Row> Rows, IReadOnlyDictionary<string, string> State)> CollectUntilAsync(
            IReadOnlyDictionary<string, string> state, string marker)
        {
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (true)
            {
                var read = await CollectAsync(state);
                if (read.Rows.Any(r => r.StatementText?.Contains(marker, StringComparison.Ordinal) == true) || DateTime.UtcNow > deadline)
                {
                    return read;
                }

                await Task.Delay(TimeSpan.FromSeconds(1), ct);
            }
        }

        var created = false;
        try
        {
            await ExecuteAsync(
                connectionString!,
                "CREATE EVENT SESSION [" + sessionName + "] ON SERVER ADD EVENT sqlserver.sql_batch_completed (SET collect_batch_text = 1"
                + " ACTION (sqlserver.client_app_name, sqlserver.database_name, sqlserver.session_id)"
                + " WHERE sqlserver.client_app_name = N'" + applicationName + "')"
                + " ADD TARGET package0.ring_buffer (SET max_memory = 4096)"
                + " WITH (MAX_DISPATCH_LATENCY = 1 SECONDS, STARTUP_STATE = OFF);",
                ct);
            created = true;
            await ExecuteAsync(connectionString!, "ALTER EVENT SESSION [" + sessionName + "] ON SERVER STATE = START;", ct);

            await ExecuteAsync(events, "SELECT N'first-event';", ct);
            var first = await CollectUntilAsync(CollectorContext.NoState, "first-event");
            Assert.Single(first.Rows);

            /* One more read, so the stored count is the one the target holds after the event arrived. */
            var settled = await CollectAsync(first.State);
            var quiet = await CollectAsync(settled.State);
            Assert.Empty(quiet.Rows);
            Assert.Equal(settled.State[countKey], quiet.State[countKey]);
            var before = RingBufferLoss.TryParseState(settled.State[positionKey])!.Value;
            var after = RingBufferLoss.TryParseState(quiet.State[positionKey])!.Value;
            Assert.Equal((before.Total, before.Held, before.Truncated), (after.Total, after.Held, after.Truncated));

            /* The same count from a session created at another time is another session's count, so it reads. */
            var otherSession = new Dictionary<string, string>(quiet.State)
            {
                [positionKey] = RingBufferLoss.ToStateValue(after with { Created = after.Created.AddHours(-1) }),
            };
            Assert.Single((await CollectAsync(otherSession)).Rows);

            await ExecuteAsync(events, "SELECT N'second-event';", ct);
            var next = await CollectUntilAsync(quiet.State, "second-event");
            var row = Assert.Single(next.Rows, r => r.StatementText?.Contains("second-event", StringComparison.Ordinal) == true);
            Assert.Equal(LongQueryCompletionsCollector.SqlBatchCompletedEvent, row.EventType);
            Assert.Equal(applicationName, row.ClientAppName);
            Assert.Equal("master", row.DatabaseName);
            Assert.True(row.SessionId > 0);
            Assert.NotNull(row.EventTime);
            Assert.NotNull(row.DurationMicroseconds);
        }
        finally
        {
            if (created)
            {
                await ExecuteAsync(connectionString!, "DROP EVENT SESSION [" + sessionName + "] ON SERVER;", CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task DeadlocksBatch_CountZeroAgainstPriorZero_Shreds()
    {
        var connectionString = ConnectionString("pm-6868-deadlocks-live-test");
        Assert.SkipWhen(connectionString is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;
        var sessionName = AlwaysOnXeSessions.OwnNameFor(
            LongQueryCompletionsCollector.DarlingProduct, Guid.NewGuid().ToString("N")[..8], AlwaysOnXeSessionKind.Deadlock);

        var created = false;
        try
        {
            await ExecuteAsync(connectionString!, CreateSql(sessionName, "sqlserver.xml_deadlock_report"), ct);
            created = true;

            Assert.Equal(0, await RunAndReadShredGatedAsync(connectionString!, DeadlocksCollector.Instance,
                DeadlocksCollector.ShredGatedMeasurement, sessionName, "0", ct));
            Assert.Equal(0, await RunAndReadShredGatedAsync(connectionString!, DeadlocksCollector.Instance,
                DeadlocksCollector.ShredGatedMeasurement, sessionName, null, ct));
        }
        finally
        {
            if (created)
            {
                await ExecuteAsync(connectionString!, "DROP EVENT SESSION [" + sessionName + "] ON SERVER;", CancellationToken.None);
            }
        }
    }
}
