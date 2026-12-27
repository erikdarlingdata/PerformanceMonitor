/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12817 against a live store: the log summary and the filtered events read. Skips without <c>DARLING_TEST_PG</c>.</summary>
[Collection("live-postgres")]
public sealed class PgLogSummaryLiveTests
{
    private const string ServerName = "darling-pg-log-summary-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live PostgreSQL log summary tests.";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task InsertAsync(
        NpgsqlConnection connection, DateTime occurredAt, string hash, string sqlState, string database, string? user, string? application,
        CancellationToken ct, int reread = 0)
        => DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, sqlstate,
                                         database_name, user_name, application_name, message, raw_line_hash)
              VALUES ($1::bigint, $2::timestamp, $3::int, $4::text, $5::timestamp, 'error', 'FATAL', $6::text, $7::text, $8::text, $9::text, 'boom', $10::text)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(occurredAt.AddSeconds(reread)), ServerId, ServerName,
            DarlingMcpTestData.Naive(occurredAt), sqlState, database, (object?)user ?? DBNull.Value, (object?)application ?? DBNull.Value, hash);

    /* A one hour window draws 120 steps of 30 seconds. s1 is on the window's start, which is outside it. */
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        await InsertAsync(connection, end.AddMinutes(-60), "s1", "53300", "app", "u1", "web", ct);
        await InsertAsync(connection, end.AddMinutes(-60).AddSeconds(1), "s2", "53300", "app", "u1", "web", ct);
        await InsertAsync(connection, end.AddMinutes(-30), "s3", "28P01", "app", null, null, ct);
        await InsertAsync(connection, end.AddMinutes(-30), "s3", "28P01", "app", null, null, ct, reread: 60);
        await InsertAsync(connection, end.AddMinutes(-20), "s4", "28000", "other", "u2", "job", ct);
        await InsertAsync(connection, end, "s5", "53300", "app", "u1", "web", ct);
    }

    private static Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM pg_log_events WHERE server_id = {ServerId}; DELETE FROM pg_server_config WHERE server_id = {ServerId}; DELETE FROM collection_log WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};");

    [Fact]
    public async Task TheSummary_CountsDistinctEvents_KeepsNullsAsAGroup_FillsEveryStep_AndSaysWhatItCut()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEndNotAfterNow();
            using var connection = new NpgsqlConnection(cs);
            await connection.OpenAsync(ct);
            await SeedAsync(connection, end, ct);
            await using var source = NpgsqlDataSource.Create(cs!);

            var s = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, default, 1, ct);

            Assert.Equal(4, Assert.Single(s.Families).Count);
            Assert.Equal(120, s.Buckets.Count);
            Assert.Equal(1, s.Buckets[0].Families["error"]);
            Assert.Equal(1, s.Buckets[^1].Families["error"]);
            Assert.Equal(4, s.Buckets.Sum(b => b.Families.Values.Sum()));
            Assert.Equal((1, 3), (s.Users.Rows.Count, s.Users.Total));

            var all = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, default, 10, ct);
            /* 28P01 and 28000 only: the two 53300 events are errors, not failed sign-ins. */
            Assert.Equal(2, all.FailedSignIns.Total);
            Assert.Equal(2, all.FailedSignIns.Rows.Sum(x => x.Count));
            Assert.Equal(1, all.Users.Rows.Single(u => u.Name is null).Count);
            Assert.Equal(all.Families.Max(f => f.Last), PgLogSummaryRows.Build(all).Where(r => r.Group == "User").Max(r => r.Last));
            Assert.Equal(1, all.Applications.Rows.Single(u => u.Name is null).Count);

            var json = await DarlingMcpPgLogEventTools.GetPgLogSummary(source, ServerName, 1, end.ToString("o"), top: 1, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            Assert.Equal(2, doc.RootElement.GetProperty("other_groups_not_shown").GetProperty("users").GetInt32());
            var named = await DarlingMcpPgLogEventTools.GetPgLogSummary(source, ServerName, 1, end.ToString("o"), cancellationToken: ct);
            Assert.DoesNotContain("in the log line", named, StringComparison.Ordinal);
            using var namedDoc = JsonDocument.Parse(named);
            var application = namedDoc.RootElement.GetProperty("applications").EnumerateArray().Single(a => !a.GetProperty("recorded").GetBoolean());
            Assert.Equal(DarlingPgLogSummaryReader.NotRecorded, application.GetProperty("name").GetString());
            Assert.All(namedDoc.RootElement.GetProperty("failed_sign_ins").EnumerateArray(), s => Assert.True(s.GetProperty("database_recorded").GetBoolean()));
            Assert.DoesNotContain("in_log_line", named, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TheClientAddress_GroupsFailedSignIns_AndWinsOverACopyWithoutIt()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await SeedAsync(connection, end, ct);
        try
        {
            /* s3 is read again after the upgrade, this time with its address. */
            await InsertAsync(connection, end.AddMinutes(-30), "s3", "28P01", "app", null, null, ct, reread: 120);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE pg_log_events SET client_address = '10.0.0.5' WHERE server_id = $1::int AND raw_line_hash = 's3' AND collection_time = $2::timestamp",
                ServerId, DarlingMcpTestData.Naive(end.AddMinutes(-30).AddSeconds(120)));

            await using var source = NpgsqlDataSource.Create(cs);
            var summary = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, default, 10, ct);
            Assert.Equal("10.0.0.5", summary.FailedSignIns.Rows.Single(r => r.User is null).Client);

            var all = await DarlingPgLogEventReader.GetEventsAsync(source, ServerId, end.AddHours(-1), end, null, 0, 20, ct);
            Assert.Single(all.Rows, r => r.ClientAddress == "10.0.0.5");
        }
        finally
        {
            await DeleteRowsAsync(connection, ct);
        }
    }

    [Fact]
    public async Task TheClientFilter_NarrowsBothReads()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await SeedAsync(connection, end, ct);
        try
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE pg_log_events SET client_address = '10.0.0.5' WHERE server_id = $1::int AND raw_line_hash = 's3'", ServerId);

            await using var source = NpgsqlDataSource.Create(cs);
            var filters = PgLogFilters.From(null, null, null, null, "10.0.0.5");
            var summary = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, filters, 10, ct);
            var page = await DarlingPgLogEventReader.GetEventsAsync(source, ServerId, end.AddHours(-1), end, null, 0, 10, filters, ct);
            Assert.Equal(1, summary.Families.Sum(f => f.Count));
            Assert.Equal("10.0.0.5", Assert.Single(page.Rows).ClientAddress);
        }
        finally
        {
            await DeleteRowsAsync(connection, ct);
        }
    }

    [Fact]
    public Task AMaskedCaller_GetsNoClientAddressAndNoLogin_FromEitherLogTool() => WithServerAsync(async (connection, source, end, ct) =>
    {
        await InsertAsync(connection, end.AddMinutes(-30), "m1", "28P01", "shop", "mallory", null, ct);
        await InsertAsync(connection, end.AddMinutes(-20), "m2", "28P01", "shop", null, null, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_log_events SET client_address = '192.0.2.77', message = 'no entry for host 192.0.2.77, user mallory' WHERE server_id = $1::int AND raw_line_hash = 'm1'", ServerId);

        string[] answers =
        [
            await DarlingMcpPgLogEventTools.GetPgLogEvents(source, ServerName, 1, as_of: end.ToString("o"), cancellationToken: ct),
            await DarlingMcpPgLogEventTools.GetPgLogSummary(source, ServerName, 1, end.ToString("o"), cancellationToken: ct),
        ];
        Assert.All(answers, a =>
        {
            Assert.Contains("192.0.2.77", a, StringComparison.Ordinal);
            var masked = McpDataDetailMasker.ForAnswer(McpDataDetail.MetadataOnly).Answer(a);
            Assert.DoesNotContain("192.0.2.77", masked, StringComparison.Ordinal);
            Assert.DoesNotContain("mallory", masked, StringComparison.Ordinal);
        });

        /* A sign-in without a login or an address does not turn into a masked one. */
        using var summary = JsonDocument.Parse(McpDataDetailMasker.ForAnswer(McpDataDetail.MetadataOnly).Answer(answers[1]));
        var rows = summary.RootElement.GetProperty("failed_sign_ins").EnumerateArray().ToList();
        Assert.Equal(2, rows.Count);
        Assert.Single(rows, r => r.TryGetProperty("client_address", out var a) && a.ValueKind == JsonValueKind.String);
        Assert.Single(rows, r => r.TryGetProperty("user_name", out var u) && u.ValueKind == JsonValueKind.String);
    });

    [Fact]
    public Task TheExampleOfAnErrorGroup_ReachesOnlyACallerWithFullDetail() => WithServerAsync(async (connection, source, end, ct) =>
    {
        await InsertAsync(connection, end.AddMinutes(-30), "x1", "23505", "shop", null, null, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_log_events SET message = $2::text WHERE server_id = $1::int AND raw_line_hash = 'x1'", ServerId, "INSERT INTO accounts VALUES ('zebra-41')");

        var answer = await DarlingMcpPgLogEventTools.GetPgLogSummary(source, ServerName, 1, end.ToString("o"), cancellationToken: ct);
        string Example(McpDataDetail detail)
        {
            using var summary = JsonDocument.Parse(McpDataDetailMasker.ForAnswer(detail).Answer(answer));
            return Assert.Single(summary.RootElement.GetProperty("errors").EnumerateArray()).GetProperty("example_message").GetString()!;
        }

        Assert.Contains("zebra-41", Example(McpDataDetail.Full), StringComparison.Ordinal);
        Assert.DoesNotContain("zebra-41", Example(McpDataDetail.MaskLiterals), StringComparison.Ordinal);
        Assert.DoesNotContain("accounts", Example(McpDataDetail.MetadataOnly), StringComparison.Ordinal);
    });

    /// <summary>One user and database with an address, without one, and with one on the second copy only.</summary>
    [Fact]
    public Task ASignInRowWithoutAnAddress_FiltersTheLinesToItsOwnCount() => WithServerAsync(async (connection, source, end, ct) =>
    {
        await InsertAsync(connection, end.AddMinutes(-30), "n1", "28P01", "shop", "bob", null, ct);
        await InsertAsync(connection, end.AddMinutes(-29), "n2", "28P01", "shop", "bob", null, ct);
        await InsertAsync(connection, end.AddMinutes(-28), "a1", "28P01", "shop", "bob", null, ct);
        await InsertAsync(connection, end.AddMinutes(-27), "a2", "28P01", "shop", "bob", null, ct);
        await InsertAsync(connection, end.AddMinutes(-27), "a2", "28P01", "shop", "bob", null, ct, reread: 60);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_log_events SET client_address = '192.0.2.5' WHERE server_id = $1::int AND (raw_line_hash = 'a1' OR (raw_line_hash = 'a2' AND collection_time > occurred_at))",
            ServerId);

        var summary = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, default, 10, ct);
        Assert.Equal(2, summary.FailedSignIns.Total);
        foreach (var row in summary.FailedSignIns.Rows)
        {
            var page = await DarlingPgLogEventReader.GetEventsAsync(source, ServerId, end.AddHours(-1), end, null, 0, 20,
                new PgLogFilters(row.Database, row.User, Client: row.Client ?? PgLogFilters.NoClient), ct);
            Assert.Equal(2, row.Count);
            Assert.Equal(2, page.Rows.Count);
        }

        var filtered = await DarlingPgLogSummaryReader.GetSummaryAsync(
            source, ServerId, end.AddHours(-1), end, null, new PgLogFilters(Client: PgLogFilters.NoClient), 10, ct);
        Assert.Equal(2, filtered.Families.Sum(f => f.Count));
    });

    [Fact]
    public async Task TheFilters_CutTheCountsAndTheLinesAlike()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEndNotAfterNow();
            using var connection = new NpgsqlConnection(cs);
            await connection.OpenAsync(ct);
            await SeedAsync(connection, end, ct);
            await using var source = NpgsqlDataSource.Create(cs!);

            foreach (var (filters, expected) in new[]
            {
                (new PgLogFilters(Database: "app"), 3),
                (new PgLogFilters(User: "u1"), 2),
                (new PgLogFilters(Application: "job"), 1),
                (new PgLogFilters(SqlState: "28P01"), 1),
            })
            {
                var summary = await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, filters, 10, ct);
                var page = await DarlingPgLogEventReader.GetEventsAsync(source, ServerId, end.AddHours(-1), end, null, 0, 50, filters, ct);
                Assert.Equal(expected, summary.Families.Sum(f => f.Count));
                Assert.Equal(expected, page.WindowTotal);
                Assert.Equal(expected, page.Rows.Count);
            }

            /* The page narrows with from: the events of one step, and no other. */
            var one = await DarlingMcpPgLogEventTools.GetPgLogEvents(source, ServerName, 1, as_of: end.ToString("o"),
                from: end.AddSeconds(-30).ToString("o"), cancellationToken: ct);
            using var doc = JsonDocument.Parse(one);
            Assert.Equal(1, doc.RootElement.GetProperty("total_events").GetInt32());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Seeds a clean server, runs the body with the window's end, and cleans up.</summary>
    /// <summary>#13390: the fingerprint comes from the text alone, so one statement in two databases is two rows.</summary>
    [Fact]
    public Task TempFilesOfOneStatementInTwoDatabases_AreOneRowEach() => WithServerAsync(async (connection, source, end, ct) =>
    {
        foreach (var (hash, database, bytes) in new (string, string?, long)[] { ("t1", "app", 100), ("t2", "app", 200), ("t3", "other", 5000), ("t4", null, 7) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity,
                                             database_name, message, raw_line_hash, statement_fingerprint, bytes)
                  VALUES ($1::bigint, $2::timestamp, $3::int, $4::text, $2::timestamp, 'temp_file', 'LOG', $5::text, 'temporary file', $6::text, 'fp-1', $7::bigint)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddMinutes(-10)), ServerId, ServerName, (object?)database ?? DBNull.Value, hash, bytes);
        }

        var temp = (await DarlingPgLogSummaryReader.GetSummaryAsync(source, ServerId, end.AddHours(-1), end, null, default, 10, ct)).TempFiles;
        Assert.Equal(new (string?, long, long)[] { ("other", 1, 5000), ("app", 2, 300), (null, 1, 7) }, temp.Rows.Select(t => (t.Database, (long)t.Count, (long)t.Bytes)));
        Assert.Equal(3, temp.Total);
    });

    private static async Task WithServerAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using var connection = new NpgsqlConnection(cs);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DeleteRowsAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await using var source = NpgsqlDataSource.Create(cs!);
            await body(connection, source, LiveClock.AnchoredEndNotAfterNow(), ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Log entries through the shipped classifier into the store, all at one time inside the window. A CONTEXT line is the entry's companion.</summary>
    private static async Task StoreAsync(NpgsqlConnection connection, DateTime at, string[] messages, CancellationToken ct)
    {
        var stamp = at.ToString("yyyy-MM-dd HH:mm:ss.fff", System.Globalization.CultureInfo.InvariantCulture);
        var body = string.Concat(messages.Select((m, i) => $"{stamp} UTC [{4100 + i}] {m.Replace("\nCONTEXT", $"\n{stamp} UTC [{4100 + i}] CONTEXT", StringComparison.Ordinal)}\n"));
        var events = new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(body);
        Assert.Equal(messages.Length, events.Count);
        foreach (var e in events)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, sqlstate,
                                             database_name, user_name, application_name, message, raw_line_hash, context)
                  VALUES ($1::bigint, $2::timestamp, $3::int, $4::text, $2::timestamp, $5::text, $6::text, $7::text, $8::text, $9::text, $10::text, $11::text, $12::text, $13::text)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(e.OccurredAtUtc), ServerId, ServerName, e.Family, e.Severity,
                (object?)e.SqlState ?? DBNull.Value, (object?)e.DatabaseName ?? DBNull.Value, (object?)e.UserName ?? DBNull.Value,
                (object?)e.ApplicationName ?? DBNull.Value, e.Message, e.RawLineHash, (object?)e.Context ?? DBNull.Value);
        }
    }

    private static Task SetLocaleAsync(NpgsqlConnection connection, DateTime at, string locale, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting) VALUES ($1, $2, $3, $4, 'lc_messages', $5)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, locale);

    /// <summary>The runner's managed route over a portion written under <paramref name="written"/>.</summary>
    [Theory]
    [InlineData("%m [%p] %q%u@%d %a %h ", "%m [%p] %q%u@%d %a %h ", "192.0.2.7", "api")]
    [InlineData(null, "%t:%r:%u@%d:[%p]:", "192.0.2.7", null)]
    public Task TheManagedRoute_ReadsTheClientByTheStoredPrefix(string? stored, string written, string client, string? application) =>
        WithServerAsync(async (connection, source, end, ct) =>
    {
        if (stored is not null)
        {
            foreach (var (minutes, prefix) in new[] { (-120, "%t:%r:%u@%d:[%p]:"), (-60, stored) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting) VALUES ($1, $2, $3, $4, 'log_line_prefix', $5)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddMinutes(minutes)), ServerId, ServerName, prefix);
            }
        }

        var line = written.Replace("%m", "2026-09-24 01:54:01.008 UTC").Replace("%t", "2026-09-24 01:54:01 UTC").Replace("%p", "83").Replace("%q", "")
            .Replace("%u", "bob").Replace("%d", "shop").Replace("%a", "api").Replace("%h", "192.0.2.7").Replace("%r", "192.0.2.7(51000)")
            + "FATAL:  password authentication failed for user \"bob\"\n";
        var rds = new RdsCsvlogDiscardSupport.ScriptedRds((line, false, "A-1")) { Files = RdsCsvlogDiscardSupport.Listing() };
        var kept = new System.Collections.Generic.List<PgLogEvent>();
        var runner = new DarlingCollectorRunner(source, new CollectorDeltaCalculator(), logHashKey: TestLogHashKeys.Fixed)
        {
            TargetLogSettingsForTests = (TimezoneIsUtc: true, UsesCsvlog: false),
        };
        runner.UseRdsLogEventIngestorForTests(new RdsLogEventIngestor(source, TestLogHashKeys.Fixed, new RdsLogSource(_ => rds))
        {
            RowWriter = (rows, _) =>
            {
                kept.AddRange(rows);
                return Task.FromResult(rows.Count);
            },
        });

        await runner.IngestRdsLogEventsAsync(new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = RdsCsvlogDiscardSupport.Host },
            ConnectionString = "Host=" + RdsCsvlogDiscardSupport.Host + ";Port=1;Username=none;Password=none;Database=none;Timeout=1",
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql },
            StorageName = ServerName,
            ServerId = ServerId,
        }, ct);

        var e = Assert.Single(kept);
        Assert.Equal(client, e.ClientAddress);
        Assert.Equal(application, e.ApplicationName);
    });

    [Fact]
    public Task FailedSignIns_AreCountedFromLinesWithoutAnErrorCode() => WithServerAsync(async (connection, source, end, ct) =>
    {
        await SetLocaleAsync(connection, end.AddHours(-2), "en_US.UTF-8", ct);
        await StoreAsync(connection, end.AddMinutes(-10),
        [
            "FATAL:  password authentication failed for user \"alice\"",
            "FATAL:  no pg_hba.conf entry for host \"192.0.2.10\", user \"bob\", database \"shop\", no encryption",
            "FATAL:  role \"carol\" does not exist",
            "FATAL:  Peer authentication failed for user \"dave\"",
            "FATAL:  authentication failed for user \"erin\": host rejected",
            "FATAL:  database \"nowhere\" does not exist",
            "ERROR:  role \"frank\" does not exist",
        ], ct);

        var json = await DarlingMcpPgLogEventTools.GetPgLogSummary(source, ServerName, 1, end.ToString("o"), cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);
        var rows = doc.RootElement.GetProperty("failed_sign_ins").EnumerateArray().ToList();
        Assert.Equal(5, rows.Sum(r => r.GetProperty("count").GetInt64()));
        Assert.Contains(rows, r => r.GetProperty("user_name").GetString() == "alice");
        Assert.DoesNotContain(rows, r => r.GetProperty("user_name").GetString() == "frank");
    });

    /// <summary>#13193: each object as PostgreSQL words it. A number that differs on every wait never splits a group.</summary>
    [Fact]
    public Task LockWaits_AreGroupedByModeObjectAndTable() => WithServerAsync(async (connection, source, end, ct) =>
    {
        await StoreAsync(connection, end.AddMinutes(-10),
        [
            "LOG:  process 101 still waiting for ShareLock on transaction 809 after 1000.123 ms\nCONTEXT:  while updating tuple (0,7) in relation \"orders\"",
            "LOG:  process 101 acquired ShareLock on transaction 809 after 2000.456 ms\nCONTEXT:  while updating tuple (0,7) in relation \"orders\"",
            "LOG:  process 102 still waiting for ShareLock on transaction 811 after 1000.100 ms\nCONTEXT:  while inserting index tuple (3,12) in relation \"orders\"",
            "LOG:  process 103 still waiting for ShareLock on transaction 812 after 1000.100 ms",
            "LOG:  process 104 still waiting for AccessExclusiveLock on relation 16384 of database 5 after 1000.100 ms",
            "LOG:  process 105 avoided deadlock for AccessExclusiveLock on relation 16384 of database 5 by rearranging queue order after 1000.100 ms",
            "LOG:  process 106 still waiting for AccessExclusiveLock on relation 16390 of database 5 after 1000.100 ms",
            "LOG:  process 120 still waiting for AccessShareLock on relation 16390 of database 5 after 1000.100 ms at character 15",
            "LOG:  process 121 still waiting for ShareLock on transaction 813 after 1000.100 ms\nCONTEXT:  waiting for ShareLock on transaction 813\n\twhile updating tuple (0,7) in relation \"orders\"",
            "LOG:  process 122 still waiting for ShareLock on transaction 814 after 1000.100 ms\nCONTEXT:  while locking updated version (0,8) of tuple in relation \"orders\"",
            "LOG:  process 107 still waiting for ExclusiveLock on extension of relation 16384 of database 5 after 1000.100 ms",
            "LOG:  process 108 still waiting for ExclusiveLock on page 4 of relation 16384 of database 5 after 1000.100 ms",
            "LOG:  process 109 still waiting for ExclusiveLock on tuple (0,7) of relation 16384 of database 5 after 1000.100 ms",
            "LOG:  process 110 detected deadlock while waiting for ExclusiveLock on tuple (9,1) of relation 16384 of database 5 after 1000.100 ms",
            "LOG:  process 111 still waiting for ShareLock on virtual transaction 3/44 after 1000.100 ms",
            "LOG:  process 112 still waiting for ShareLock on speculative token 1 of transaction 820 after 1000.100 ms",
            "LOG:  process 113 still waiting for AccessShareLock on object 2200 of class 2615 of database 5 after 1000.100 ms",
            "LOG:  process 114 still waiting for ExclusiveLock on user lock [5,1,2] after 1000.100 ms",
            "LOG:  process 115 still waiting for ExclusiveLock on advisory lock [5,0,42,1] after 1000.100 ms",
            "LOG:  process 116 acquired ExclusiveLock on advisory lock [5,0,43,1] after 1200.100 ms",
            "LOG:  process 117 still waiting for ShareLock on remote transaction 900 of subscription 16500 of database 5 after 1000.100 ms",
            "LOG:  process 118 still waiting for ExclusiveLock on pg_database.datfrozenxid of database 5 after 1000.100 ms",
            "LOG:  process 119 still waiting for ExclusiveLock on unrecognized locktag type 14 after 1000.100 ms",
        ], ct);

        var json = await DarlingMcpPgLogEventTools.GetPgLogSummary(source, ServerName, 1, end.ToString("o"), top: 25, cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);
        static string Text(JsonElement row, string name) => row.TryGetProperty(name, out var v) && v.ValueKind != JsonValueKind.Null ? v.ToString() : "-";
        var none = DarlingPgLogSummaryReader.NotRecorded;
        Assert.Equal(
            new[]
            {
                "ShareLock|transaction|orders|-|-|5",
                $"AccessExclusiveLock|relation|{none}|16384|5|2",
                $"ExclusiveLock|advisory lock|{none}|-|-|2",
                $"ExclusiveLock|tuple of relation|{none}|16384|5|2",
                $"AccessExclusiveLock|relation|{none}|16390|5|1",
                $"AccessShareLock|object|{none}|-|-|1",
                $"AccessShareLock|relation|{none}|16390|5|1",
                $"ExclusiveLock|another kind of object|{none}|-|-|1",
                $"ExclusiveLock|extension of relation|{none}|16384|5|1",
                $"ExclusiveLock|page of relation|{none}|16384|5|1",
                $"ExclusiveLock|pg_database.datfrozenxid|{none}|-|-|1",
                $"ExclusiveLock|user lock|{none}|-|-|1",
                $"ShareLock|remote transaction|{none}|-|-|1",
                $"ShareLock|speculative token|{none}|-|-|1",
                $"ShareLock|transaction|{none}|-|-|1",
                $"ShareLock|virtual transaction|{none}|-|-|1",
            },
            doc.RootElement.GetProperty("lock_waits").EnumerateArray().Select(r => string.Join('|',
                new[] { "lock_mode", "lock_object", "relation_name", "relation_oid", "database_oid", "count" }.Select(n => Text(r, n)))));
    });

    [Theory]
    [InlineData("de_DE.UTF-8", true)]
    [InlineData("C", false)]
    public Task AServerThatLogsInAnotherLanguageWithoutCodes_SaysItCannotCountSignIns(string locale, bool said) => WithServerAsync(async (connection, source, end, ct) =>
    {
        await SetLocaleAsync(connection, end.AddHours(-2), locale, ct);
        await StoreAsync(connection, end.AddMinutes(-10), ["FATAL:  Passwort-Authentifizierung f\u00fcr Benutzer \u00bbalice\u00ab fehlgeschlagen"], ct);

        var json = await DarlingMcpPgLogEventTools.GetPgLogSummary(source, ServerName, 1, end.ToString("o"), cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(0, doc.RootElement.GetProperty("failed_sign_ins").GetArrayLength());
        Assert.Equal(said, doc.RootElement.TryGetProperty("failed_sign_ins_note", out var note) && note.ValueKind == JsonValueKind.String);
    });

    [Theory]
    [InlineData(40, true)]
    [InlineData(2, false)]
    public Task RowsFromALogThatStoppedBeingRead_CarryTheTimeOfTheLastRead(int minutesBeforeEnd, bool stopped) => WithServerAsync(async (connection, source, end, ct) =>
    {
        var lastRead = end.AddMinutes(-minutesBeforeEnd);
        await StoreAsync(connection, end.AddMinutes(-50), ["ERROR:  boom"], ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER () + (SELECT COALESCE(MAX(log_id), 0) FROM collection_log), $1, $2, 'pg_log_events', t, 12, 'SUCCESS', 1
FROM generate_series($4::timestamp, $3::timestamp, interval '-2 minutes') AS t",
            ServerId, ServerName, DarlingMcpTestData.Naive(end.AddMinutes(-70)), DarlingMcpTestData.Naive(lastRead));

        foreach (var json in new[]
        {
            await DarlingMcpPgLogEventTools.GetPgLogSummary(source, ServerName, 1, end.ToString("o"), cancellationToken: ct),
            await DarlingMcpPgLogEventTools.GetPgLogEvents(source, ServerName, 1, as_of: end.ToString("o"), cancellationToken: ct),
        })
        {
            using var doc = JsonDocument.Parse(json);
            Assert.Equal(1, doc.RootElement.GetProperty("total_events").GetInt32());
            var has = doc.RootElement.TryGetProperty("log_last_read_at", out var at) && at.ValueKind == JsonValueKind.String;
            Assert.Equal(stopped, has);
            if (stopped) Assert.True((at.GetDateTime().ToUniversalTime() - lastRead).Duration() < TimeSpan.FromSeconds(1));
        }
    });
}
