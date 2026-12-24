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
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// The query-tag sightings write and the tag map step (#5985, part of #5971) on a real store. One test per behaviour in
/// the issue's "Semantics to pin", plus the hash-key text the reads join on and the two guarantees the map keeps
/// (a failed rebuild leaves the previous map; the extend path never deletes).
/// </summary>
public sealed class QueryTagMapBuilderLiveTests
{
    private const int Server = 7301;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed record Env(NpgsqlConnection Store, NpgsqlDataSource Source, CancellationToken Ct);

    private static async Task WithStoreAsync(Func<Env, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the query-tag map pins.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;

        var bodySucceeded = false;
        try
        {
            await using (var store = new NpgsqlConnection(connectionString))
            await using (var source = NpgsqlDataSource.Create(connectionString))
            {
                await store.OpenAsync(ct);
                await PgMigrations.MigrateAsync(store, ct);
                await body(new Env(store, source, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task ExecAsync(Env env, string sql)
    {
        await using var command = new NpgsqlCommand(sql, env.Store);
        await command.ExecuteNonQueryAsync(env.Ct);
    }

    private static async Task<string> ScalarAsync(Env env, string sql)
    {
        await using var command = new NpgsqlCommand(sql, env.Store);
        var value = await command.ExecuteScalarAsync(env.Ct);
        return value is null or DBNull ? string.Empty : Convert.ToString(value, CultureInfo.InvariantCulture)!;
    }

    private static async Task<int> NewTagAsync(Env env, string name) =>
        int.Parse(await ScalarAsync(env, $"INSERT INTO config.query_tags (name) VALUES ('{name}') RETURNING id"), CultureInfo.InvariantCulture);

    private static async Task<int> NewRuleAsync(Env env, int tagId, string field, string pattern) =>
        int.Parse(
            await ScalarAsync(env, $"INSERT INTO config.query_tag_rules (tag_id, match_field, pattern, created_by) VALUES ({tagId}, '{field}', '{pattern}', 'test') RETURNING id"),
            CultureInfo.InvariantCulture);

    private static Task AssignHashAsync(Env env, int tagId, string hash) =>
        ExecAsync(env, $"INSERT INTO config.query_tag_assignments (tag_id, kind, query_hash, created_by) VALUES ({tagId}, 'hash', '{hash}', 'test')");

    private static IReadOnlyList<QueryTagSighting> HashSightings(string hash, string application, string text = "SELECT 1;", string database = "Sales") =>
        QuerySnapshotsCollector.Instance.DescribeQueryTagSightings(new QuerySnapshotsCollector.Row
        {
            QueryHash = hash,
            DatabaseName = database,
            ProgramName = application,
            LoginName = "svc",
            HostName = "H1",
            QueryText = text,
        })!;

    private static Task SightAsync(Env env, params IReadOnlyList<QueryTagSighting>[] batches) =>
        QueryTagSightingWriter.RecordAsync(env.Source, Server, batches.SelectMany(b => b).ToList(), null, env.Ct);

    private static Task SightOnAsync(Env env, int serverId, params IReadOnlyList<QueryTagSighting>[] batches) =>
        QueryTagSightingWriter.RecordAsync(env.Source, serverId, batches.SelectMany(b => b).ToList(), null, env.Ct);

    private static async Task<string> MapOfAsync(Env env, int serverId) =>
        await ScalarAsync(env, "SELECT COALESCE(string_agg(key || '|' || tag_id, ',' ORDER BY key), '') FROM config.query_tag_map WHERE server_id = " + serverId);

    private static async Task<bool> PassAsync(Env env, QueryTagMapBuilder builder) =>
        await builder.RunMapPassAsync(new[] { Server }, env.Ct);

    /* "kind|key|tagId|source" per map row, ordered. */
    private static async Task<List<string>> MapAsync(Env env)
    {
        var rows = new List<string>();
        await using var command = new NpgsqlCommand(
            "SELECT key_kind || '|' || key || '|' || tag_id || '|' || source FROM config.query_tag_map WHERE server_id = " + Server + " ORDER BY key_kind, key",
            env.Store);
        await using var reader = await command.ExecuteReaderAsync(env.Ct);
        while (await reader.ReadAsync(env.Ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    [Fact]
    public async Task ABatchWritesItsSightings_AndTheSameKeyTwiceInOneBatchSumsItsCountIntoOneRow()
    {
        await WithStoreAsync(async env =>
        {
            /* One batch: 0xAA twice (text differs), 0xBB once. */
            await SightAsync(env, HashSightings("0xAA", "App", "first"), HashSightings("0xAA", "App", "second"), HashSightings("0xBB", "App"));

            Assert.Equal("2", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings"));
            Assert.Equal("2", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal("first", await ScalarAsync(env, "SELECT text_sample FROM collect.query_tag_sightings WHERE key = '0xAA'"));

            /* A later batch with the same key inside the hour writes no row (#8979): the count, last_seen and first text stay. */
            await SightAsync(env, HashSightings("0xAA", "App", "third"));

            Assert.Equal("2", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings"));
            Assert.Equal("2", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal("first", await ScalarAsync(env, "SELECT text_sample FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            /* Within the hour the later batch leaves last_seen where it was (#8716). */
            Assert.Equal("True", await ScalarAsync(env, "SELECT last_seen = first_seen FROM collect.query_tag_sightings WHERE key = '0xAA'"));
        });
    }

    [Fact]
    public async Task AReSightingWithinTheRefreshWidth_WritesNothing_SoTheCountAndLastSeenStay()
    {
        await WithStoreAsync(async env =>
        {
            await SightAsync(env, HashSightings("0xAA", "App"));
            await ExecAsync(env, "UPDATE collect.query_tag_sightings SET last_seen = now() - interval '10 minutes'");
            var stored = await ScalarAsync(env, "SELECT last_seen::text FROM collect.query_tag_sightings WHERE key = '0xAA'");

            await SightAsync(env, HashSightings("0xAA", "App"), HashSightings("0xAA", "App"));

            Assert.Equal("1", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal(stored, await ScalarAsync(env, "SELECT last_seen::text FROM collect.query_tag_sightings WHERE key = '0xAA'"));
        });
    }

    /* The writer's backdate as a SQL interval, so a test can place a stored last_seen against it. */
    private static readonly string Backdate = string.Create(
        CultureInfo.InvariantCulture, $"interval '{(long)QueryTagSightingWriter.ReSightingBackdate.TotalSeconds} seconds'");

    /* The stamp of a key as the rule test read returns it: the later of the sighting row's last_seen and the stamp row's. */
    private static async Task<DateTimeOffset> ReadLastSeenAsync(Env env, string key)
    {
        var read = await new QueryTagRuleStore(env.Source).ReadSightingsAsync(Server, DateTimeOffset.UtcNow.AddDays(-1), 100, env.Ct);
        return Assert.Single(read, r => r.Key == key).LastSeen;
    }

    private static async Task<DateTimeOffset> StampRowLastSeenAsync(Env env, string key)
    {
        await using var command = new NpgsqlCommand($"SELECT last_seen FROM collect.query_tag_sighting_stamps WHERE key = '{key}'", env.Store);
        return new DateTimeOffset(((DateTime)(await command.ExecuteScalarAsync(env.Ct))!).ToUniversalTime());
    }

    [Fact]
    public async Task AReSightingOfARowOverTheRefreshWidthPastTheBackdatedStamp_MovesTheStampRowToTheBackdatedStamp_AndLeavesTheSightingRow_AndOneWithinTheWidthDoesNot()
    {
        await WithStoreAsync(async env =>
        {
            await SightAsync(env, HashSightings("0xAA", "App"));
            await ExecAsync(env, $"UPDATE collect.query_tag_sightings SET last_seen = now() - {Backdate} - interval '5 hours 59 minutes'");
            var stored = await ScalarAsync(env, "SELECT last_seen::text FROM collect.query_tag_sightings WHERE key = '0xAA'");

            await SightAsync(env, HashSightings("0xAA", "App"));
            Assert.Equal(stored, await ScalarAsync(env, "SELECT last_seen::text FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal("0", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sighting_stamps"));

            await ExecAsync(env, $"UPDATE collect.query_tag_sightings SET last_seen = now() - {Backdate} - interval '6 hours 1 minute'");
            stored = await ScalarAsync(env, "SELECT last_seen::text FROM collect.query_tag_sightings WHERE key = '0xAA'");
            await SightAsync(env, HashSightings("0xAA", "App"));

            /* The move is on the stamp row, at the backdated stamp. The sighting row keeps its last_seen and its count. */
            Assert.Equal("1", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sighting_stamps"));
            Assert.Equal("True", await ScalarAsync(
                env, $"SELECT last_seen <= now() - {Backdate} AND last_seen > now() - {Backdate} - interval '1 minute' FROM collect.query_tag_sighting_stamps WHERE key = '0xAA'"));
            Assert.Equal(stored, await ScalarAsync(env, "SELECT last_seen::text FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal("1", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xAA'"));

            /* The later of the two is the backdated stamp. */
            Assert.Equal(await StampRowLastSeenAsync(env, "0xAA"), await ReadLastSeenAsync(env, "0xAA"));
        });
    }

    [Fact]
    public async Task APlainReSighting_IsBehindTheNextExtendsCursor_WhileAnInsertAndAFillAreInsideIt_AndTheMapStaysRight()
    {
        await WithStoreAsync(async env =>
        {
            int apps = await NewTagAsync(env, "Apps");
            await NewRuleAsync(env, apps, "application", "App*");
            var builder = new QueryTagMapBuilder(env.Source);
            await SightAsync(env, HashSightings("0xAA", "App", text: ""), HashSightings("0xBB", "App"));
            Assert.True(await PassAsync(env, builder));
            /* Past the six-hour refresh width, so a plain re-sighting of 0xBB is due its backdated move (#9456). */
            await ExecAsync(env, "UPDATE collect.query_tag_sightings SET last_seen = now() - interval '7 hours'");
            var sightedBefore = await ScalarAsync(env, "SELECT last_seen::text FROM collect.query_tag_sightings WHERE key = '0xBB'");

            /* The next extend reads from the previous pass's clock less the overlap. */
            DateTime clock = await QueryTagMapStore.ClockAsync(env.Store, env.Ct);
            await SightAsync(env, HashSightings("0xAA", "App", text: "SELECT 2;"), HashSightings("0xBB", "App"), HashSightings("0xCC", "App"));

            var changed = await QueryTagMapStore.ReadChangedKeysAsync(env.Store, Server, clock - QueryTagMapBuilder.ExtendOverlap, "", "", 100, env.Ct);
            Assert.Equal(new[] { "0xAA", "0xCC" }, changed.Select(c => c.Key).Order(StringComparer.Ordinal));

            /* The re-sighting of 0xBB moved its stamp row to the backdated stamp and left its sighting row alone: the row keeps its last_seen and its count,
               so it is behind the cursor, and the later of the two stamps is the backdated one. */
            Assert.Equal("1", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xBB'"));
            Assert.Equal(sightedBefore, await ScalarAsync(env, "SELECT last_seen::text FROM collect.query_tag_sightings WHERE key = '0xBB'"));
            Assert.Equal("True", await ScalarAsync(
                env, $"SELECT last_seen <= now() - {Backdate} AND last_seen > now() - {Backdate} - interval '1 minute' FROM collect.query_tag_sighting_stamps WHERE key = '0xBB'"));
            Assert.Equal(await StampRowLastSeenAsync(env, "0xBB"), await ReadLastSeenAsync(env, "0xBB"));

            Assert.True(await PassAsync(env, builder));
            Assert.Equal(new[] { $"hash|0xAA|{apps}|rule", $"hash|0xBB|{apps}|rule", $"hash|0xCC|{apps}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AReSightingThatFillsAMissingTextSample_MovesLastSeen_SoTheNextExtendResolvesIt()
    {
        await WithStoreAsync(async env =>
        {
            int orders = await NewTagAsync(env, "Orders");
            await NewRuleAsync(env, orders, "text", "*orders*");
            var builder = new QueryTagMapBuilder(env.Source);
            await SightAsync(env, HashSightings("0xAA", "App", text: ""));
            Assert.True(await PassAsync(env, builder));
            Assert.Empty(await MapAsync(env));
            await ExecAsync(env, "UPDATE collect.query_tag_sightings SET last_seen = now() - interval '10 minutes'");

            await SightAsync(env, HashSightings("0xAA", "App", text: "SELECT * FROM Orders"));
            Assert.True(await PassAsync(env, builder));

            Assert.Equal(new[] { $"hash|0xAA|{orders}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task ANewCombinationRowForAnExistingKey_IsAnInsert_AndTheNextExtendPassResolvesIt()
    {
        await WithStoreAsync(async env =>
        {
            int reports = await NewTagAsync(env, "Reports");
            await NewRuleAsync(env, reports, "application", "ReportServer*");
            var builder = new QueryTagMapBuilder(env.Source);
            await SightAsync(env, HashSightings("0xAA", "Excel"));
            Assert.True(await PassAsync(env, builder));
            Assert.True(await PassAsync(env, builder));
            Assert.Empty(await MapAsync(env));

            /* The key is already stored and its row is recent. A new application is a new row, so it takes now(). */
            await SightAsync(env, HashSightings("0xAA", "ReportServer 2"));
            Assert.True(await PassAsync(env, builder));

            Assert.Equal("2", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal(new[] { $"hash|0xAA|{reports}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AReSightingWithinTheHour_LeavesTheMapRowUnchangedAndCorrect()
    {
        await WithStoreAsync(async env =>
        {
            int reports = await NewTagAsync(env, "Reports");
            await NewRuleAsync(env, reports, "application", "ReportServer*");
            var builder = new QueryTagMapBuilder(env.Source);
            await SightAsync(env, HashSightings("0xAA", "ReportServer 2"));
            Assert.True(await PassAsync(env, builder));
            Assert.True(await PassAsync(env, builder));
            var built = await ScalarAsync(env, "SELECT built_at::text FROM config.query_tag_map WHERE key = '0xAA'");

            await SightAsync(env, HashSightings("0xAA", "ReportServer 2"));
            Assert.True(await PassAsync(env, builder));

            Assert.Equal(new[] { $"hash|0xAA|{reports}|rule" }, await MapAsync(env));
            Assert.Equal(built, await ScalarAsync(env, "SELECT built_at::text FROM config.query_tag_map WHERE key = '0xAA'"));
            Assert.Equal("1", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xAA'"));
        });
    }

    [Fact]
    public async Task AFailingSightingsWrite_DoesNotThrow()
    {
        /* Nothing listens on port 1: opening a connection fails. The write logs and returns, it never throws. */
        await using var unreachable = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Database=x;Timeout=1");

        int written = await QueryTagSightingWriter.RecordAsync(unreachable, Server, HashSightings("0xAA", "App"), null, TestContext.Current.CancellationToken);

        Assert.Equal(0, written);
    }

    [Fact]
    public async Task ABatchWithNoSightings_OpensNoConnection()
    {
        /* Nothing listens on port 1, so any attempt to connect logs a warning. An empty batch logs nothing; a batch with a sighting does. */
        await using var unreachable = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Database=x;Timeout=1");
        var log = new RecordingLogger();
        var ct = TestContext.Current.CancellationToken;

        Assert.Equal(0, await QueryTagSightingWriter.RecordAsync(unreachable, Server, Array.Empty<QueryTagSighting>(), log, ct));
        Assert.Equal(0, log.Warnings);

        Assert.Equal(0, await QueryTagSightingWriter.RecordAsync(unreachable, Server, HashSightings("0xAA", "App"), log, ct));
        Assert.Equal(1, log.Warnings);
    }

    private sealed class RecordingLogger : Microsoft.Extensions.Logging.ILogger
    {
        private readonly Action? _insideTheFirstWarning;

        /// <param name="insideTheFirstWarning">Run inside the log call of the first warning, so before the code that logged it goes on.</param>
        public RecordingLogger(Action? insideTheFirstWarning = null) => _insideTheFirstWarning = insideTheFirstWarning;

        public int Warnings { get; private set; }

        public string LastWarning { get; private set; } = string.Empty;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(
            Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel != Microsoft.Extensions.Logging.LogLevel.Warning)
            {
                return;
            }

            LastWarning = formatter(state, exception);
            if (Warnings++ == 0)
            {
                _insideTheFirstWarning?.Invoke();
            }
        }
    }

    [Fact]
    public async Task ANewHashSightedWithApplicationX_UnderARuleOnX_IsTaggedByTheNextPass()
    {
        await WithStoreAsync(async env =>
        {
            int reports = await NewTagAsync(env, "Reports");
            int ruleId = await NewRuleAsync(env, reports, "application", "ReportServer*");
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, builder));
            Assert.Empty(await MapAsync(env));

            await SightAsync(env, HashSightings("0xAA", "ReportServer 2"), HashSightings("0xBB", "Excel"));
            Assert.True(await PassAsync(env, builder));

            Assert.Equal(new[] { $"hash|0xAA|{reports}|rule" }, await MapAsync(env));
            Assert.Equal(ruleId.ToString(CultureInfo.InvariantCulture), await ScalarAsync(env, "SELECT rule_id FROM config.query_tag_map WHERE key = '0xAA'"));
            Assert.Equal("application", await ScalarAsync(env, "SELECT matched_field FROM config.query_tag_map WHERE key = '0xAA'"));
        });
    }

    [Fact]
    public async Task ANewRule_TagsHistoryAtOnce_AndTheRebuildStampsTheVersionItRead()
    {
        await WithStoreAsync(async env =>
        {
            await SightAsync(env, HashSightings("0x01", "Billing UI"), HashSightings("0x02", "Billing UI"), HashSightings("0x03", "Billing batch"), HashSightings("0x04", "Other"));
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, builder));
            Assert.Empty(await MapAsync(env));

            int billing = await NewTagAsync(env, "Billing");
            await NewRuleAsync(env, billing, "application", "Billing*");
            string version = await ScalarAsync(env, "SELECT rules_version FROM config.query_tag_state");
            Assert.NotEqual(version, await ScalarAsync(env, "SELECT built_version FROM config.query_tag_state"));

            Assert.True(await PassAsync(env, builder));

            Assert.Equal(
                new[] { $"hash|0x01|{billing}|rule", $"hash|0x02|{billing}|rule", $"hash|0x03|{billing}|rule" },
                await MapAsync(env));
            Assert.Equal(version, await ScalarAsync(env, "SELECT built_version FROM config.query_tag_state"));
        });
    }

    [Fact]
    public async Task DeletingARule_RemovesItsMapRowsAtTheNextPass()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await NewTagAsync(env, "Reports");
            int ruleId = await NewRuleAsync(env, tag, "application", "Report*");
            await SightAsync(env, HashSightings("0xAA", "Report Server"));
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, builder));
            Assert.Single(await MapAsync(env));

            await ExecAsync(env, $"DELETE FROM config.query_tag_rules WHERE id = {ruleId}");
            Assert.True(await PassAsync(env, builder));

            Assert.Empty(await MapAsync(env));
        });
    }

    [Fact]
    public async Task AHandAssignment_OverridesARuleAtTheNextPass()
    {
        await WithStoreAsync(async env =>
        {
            int ruleTag = await NewTagAsync(env, "Reports");
            int handTag = await NewTagAsync(env, "Finance");
            await NewRuleAsync(env, ruleTag, "application", "Report*");
            await SightAsync(env, HashSightings("0xAA", "Report Server"));
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, builder));
            Assert.Equal(new[] { $"hash|0xAA|{ruleTag}|rule" }, await MapAsync(env));

            await AssignHashAsync(env, handTag, "0xAA");
            Assert.True(await PassAsync(env, builder));

            Assert.Equal(new[] { $"hash|0xAA|{handTag}|hand_hash" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AKeyOverThePerPassCap_IsResolvedOnALaterPass()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await NewTagAsync(env, "Reports");
            await NewRuleAsync(env, tag, "application", "Report*");
            var builder = new QueryTagMapBuilder(env.Source, keysPerServerPerPass: 2);
            Assert.True(await PassAsync(env, builder));

            /* Five keys in one batch share one last_seen: the cursor has to step past a full page by key, not by time. */
            await SightAsync(env, HashSightings("0x01", "Report"), HashSightings("0x02", "Report"), HashSightings("0x03", "Report"), HashSightings("0x04", "Report"), HashSightings("0x05", "Report"));

            Assert.True(await PassAsync(env, builder));
            Assert.Equal(2, (await MapAsync(env)).Count);
            Assert.True(await PassAsync(env, builder));
            Assert.Equal(4, (await MapAsync(env)).Count);
            Assert.True(await PassAsync(env, builder));
            Assert.Equal(5, (await MapAsync(env)).Count);
            Assert.True(await PassAsync(env, builder));
            Assert.Equal(5, (await MapAsync(env)).Count);
        });
    }

    [Fact]
    public async Task ARebuildThatFailsPartWay_LeavesThePreviousMapInPlace()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await NewTagAsync(env, "Reports");
            await QueryTagMapStore.ReplaceMapAsync(
                env.Store, Server, new[] { new QueryTagMapRow("hash", "0xAA", tag, "rule", null, "application", "Report") }, env.Ct);
            Assert.Single(await MapAsync(env));

            /* The second row names a tag that does not exist: the insert fails after the delete has run. */
            var replacement = new[]
            {
                new QueryTagMapRow("hash", "0xBB", tag, "rule", null, "application", "Report"),
                new QueryTagMapRow("hash", "0xCC", tag + 1000, "rule", null, "application", "Report"),
            };
            await Assert.ThrowsAsync<PostgresException>(() => QueryTagMapStore.ReplaceMapAsync(env.Store, Server, replacement, env.Ct));

            Assert.Equal(new[] { $"hash|0xAA|{tag}|rule" }, await MapAsync(env));
        });
    }

    /*
     * The inserts a map write sends to one store (#9705), read off Npgsql's own tracing: once a listener samples its "Npgsql"
     * source it opens an activity per command, tagged with the database's name and the command's text, and stops it when the
     * command has run. The tags are matched by value, as NpgsqlCommandCounter matches them, and the scratch database's name
     * keeps another class's commands out. The text only tells which statement ran: the write's insert, and not the extend's
     * upsert, which is the one that goes on to an ON CONFLICT. Each insert is noted with the number rowsTaken gives at the
     * moment it ends.
     */
    private sealed class MapInsertLog : IDisposable
    {
        private readonly string _database;
        private readonly Func<int> _rowsTaken;
        private readonly System.Diagnostics.ActivityListener _listener;
        private readonly List<int> _rowsTakenAtEachInsert = new();

        public MapInsertLog(string database, Func<int>? rowsTaken = null)
        {
            _database = database;
            _rowsTaken = rowsTaken ?? (static () => 0);
            _listener = new System.Diagnostics.ActivityListener
            {
                ShouldListenTo = source => source.Name == "Npgsql",
                Sample = (ref System.Diagnostics.ActivityCreationOptions<System.Diagnostics.ActivityContext> _) => System.Diagnostics.ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = OnStopped,
            };
            System.Diagnostics.ActivitySource.AddActivityListener(_listener);
        }

        /// <summary>One entry per insert, in the order they ended.</summary>
        public List<int> RowsTakenAtEachInsert
        {
            get
            {
                lock (_rowsTakenAtEachInsert)
                {
                    return _rowsTakenAtEachInsert.ToList();
                }
            }
        }

        private void OnStopped(System.Diagnostics.Activity activity)
        {
            bool onThisDatabase = false;
            bool isTheMapInsert = false;
            foreach (var tag in activity.TagObjects)
            {
                if (tag.Value is not string value)
                {
                    continue;
                }

                if (string.Equals(value, _database, StringComparison.Ordinal))
                {
                    onThisDatabase = true;
                }
                else if (value.Contains("INSERT INTO config.query_tag_map", StringComparison.Ordinal) && !value.Contains("ON CONFLICT", StringComparison.Ordinal))
                {
                    isTheMapInsert = true;
                }
            }

            if (onThisDatabase && isTheMapInsert)
            {
                lock (_rowsTakenAtEachInsert)
                {
                    _rowsTakenAtEachInsert.Add(_rowsTaken());
                }
            }
        }

        public void Dispose() => _listener.Dispose();
    }

    [Fact]
    public async Task ARebuildThatWritesFourRowsAStatement_WritesExactlyItsTaggedKeys_AtEveryCountAroundABatchEnd_InOneInsertPerBatch()
    {
        await WithStoreAsync(async env =>
        {
            const int batch = 4;
            int tag = await NewTagAsync(env, "Reports");
            await NewRuleAsync(env, tag, "application", "Report*");

            /* A key no rule tags, so the map is never just every key the server has. */
            await SightAsync(env, HashSightings("0xEE", "App"));
            var builder = new QueryTagMapBuilder(env.Source, mapWriteBatchRows: batch);

            int sighted = 0;
            foreach (int keys in new[] { 0, 1, batch - 1, batch, batch + 1, (2 * batch) + 1 })
            {
                for (; sighted < keys; sighted++)
                {
                    await SightAsync(env, HashSightings("0xA" + (sighted + 1).ToString(CultureInfo.InvariantCulture), "Report"));
                }

                /* A tag write bumps the rules version, so the pass rebuilds the map from nothing. */
                await NewTagAsync(env, "Bump" + keys.ToString(CultureInfo.InvariantCulture));
                using var inserts = new MapInsertLog(env.Store.Database);
                Assert.True(await PassAsync(env, builder), $"the rebuild of {keys} tagged keys failed");

                Assert.Equal(Enumerable.Range(1, keys).Select(i => $"hash|0xA{i}|{tag}|rule").ToList(), await MapAsync(env));
                int insertsSeen = inserts.RowsTakenAtEachInsert.Count;
                Assert.True((keys + batch - 1) / batch == insertsSeen, $"{keys} tagged keys in batches of {batch} were written in {insertsSeen} inserts");
            }
        });
    }

    [Fact]
    public async Task AMapWriteOfNineRowsInBatchesOfFour_TakesItsRowsAsItWritesThem_InThreeInserts_NoneOfMoreThanFourRows()
    {
        await WithStoreAsync(async env =>
        {
            const int batch = 4;
            int tag = await NewTagAsync(env, "Reports");

            /* The rows are made as the write asks for them, and each one is counted as it is handed over. */
            int[] taken = { 0 };
            IEnumerable<QueryTagMapRow> Rows(int count)
            {
                for (int i = 1; i <= count; i++)
                {
                    taken[0]++;
                    yield return new QueryTagMapRow("hash", "0xA" + i.ToString(CultureInfo.InvariantCulture), tag, "rule", null, "application", "Report");
                }
            }

            using var inserts = new MapInsertLog(env.Store.Database, () => taken[0]);
            await QueryTagMapStore.ReplaceMapAsync(env.Store, Server, Rows((2 * batch) + 1), env.Ct, batchRows: batch);

            /* What the write had taken when each insert ended: an insert carries the rows taken since the insert before it, so
               four, four and one. A write that sends every row in one statement, or that takes them all first, gives another list. */
            Assert.Equal(new[] { 4, 8, 9 }, inserts.RowsTakenAtEachInsert);
            Assert.Equal(Enumerable.Range(1, 9).Select(i => $"hash|0xA{i}|{tag}|rule").ToList(), await MapAsync(env));
        });
    }

    [Fact]
    public async Task AMapWriteThatFailsInItsSecondBatch_LeavesTheOldMapRowsAndTheOldStoredCursor()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await NewTagAsync(env, "Reports");
            QueryTagMapRow Row(string key) => new("hash", key, tag, "rule", null, "application", "Report");

            var original = new QueryTagMapStoredCursor(1, new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc), "hash", "0xAA");
            await QueryTagMapStore.ReplaceMapAsync(env.Store, Server, new[] { Row("0xAA"), Row("0xAB"), Row("0xAC") }, env.Ct, original, batchRows: 2);
            var oldMap = new[] { $"hash|0xAA|{tag}|rule", $"hash|0xAB|{tag}|rule", $"hash|0xAC|{tag}|rule" };
            Assert.Equal(oldMap, await MapAsync(env));
            Assert.Equal(original, await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct));

            /* Two rows a statement, so the first statement of each write succeeds, after the delete, and the second fails:
               on its fourth row, which names a tag that does not exist, on its third row, which repeats the key of the first
               row, and on its fourth row, whose source the map's CHECK refuses. */
            var moved = original with { RulesVersion = 2, Since = original.Since.AddHours(1), AfterKey = "0xZZ" };
            var failing = new (string Why, QueryTagMapRow[] Rows)[]
            {
                ("a tag that does not exist", new[] { Row("0xBA"), Row("0xBB"), Row("0xBC"), Row("0xBD") with { TagId = tag + 1000 }, Row("0xBE") }),
                ("a repeated key", new[] { Row("0xBA"), Row("0xBB"), Row("0xBA"), Row("0xBD") }),
                ("a source the CHECK refuses", new[] { Row("0xBA"), Row("0xBB"), Row("0xBC"), Row("0xBD") with { Source = "guess" } }),
            };
            foreach (var (why, rows) in failing)
            {
                await Assert.ThrowsAsync<PostgresException>(() => QueryTagMapStore.ReplaceMapAsync(env.Store, Server, rows, env.Ct, moved, batchRows: 2));
                Assert.True(oldMap.SequenceEqual(await MapAsync(env)), $"the old map rows are not all there after a write that failed on {why}");
                Assert.Equal(original, await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct));
            }

            /* The connection still writes: the rows that are good replace the map and move the cursor. */
            await QueryTagMapStore.ReplaceMapAsync(env.Store, Server, failing[0].Rows.Take(3), env.Ct, moved, batchRows: 2);
            Assert.Equal(new[] { $"hash|0xBA|{tag}|rule", $"hash|0xBB|{tag}|rule", $"hash|0xBC|{tag}|rule" }, await MapAsync(env));
            Assert.Equal(moved, await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct));
        });
    }

    [Fact]
    public async Task AKeyWithNoSightingsLeft_LeavesTheMapAtTheNextRebuild_ButNeverOnAnExtend()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await NewTagAsync(env, "Reports");
            await NewRuleAsync(env, tag, "application", "Report*");
            await SightAsync(env, HashSightings("0xAA", "Report"), HashSightings("0xBB", "Report"));
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, builder));
            Assert.Equal(2, (await MapAsync(env)).Count);

            /* Retention removes 0xAA's sightings. No rule changed, so the pass extends, and an extend never deletes. */
            await ExecAsync(env, "DELETE FROM collect.query_tag_sightings WHERE key = '0xAA'");
            Assert.True(await PassAsync(env, builder));
            Assert.Equal(2, (await MapAsync(env)).Count);

            /* Any tag, assignment or rule write bumps the version, and the rebuild drops the key. */
            await NewTagAsync(env, "Other");
            Assert.True(await PassAsync(env, builder));
            Assert.Equal(new[] { $"hash|0xBB|{tag}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task ADecimalHashAndItsHexForm_AreOneSightingAndOneMapRow_KeyedInTheQueryStatsText()
    {
        await WithStoreAsync(async env =>
        {
            /* The long-query trace stores the XE uint64 as decimal; query_stats stores CONVERT(varchar(64), hash, 1): 0x + upper-case hex. */
            const string QueryStatsText = "0x1A2B3C4D5E6F7A8B";
            var fromTrace = LongQueryCompletionsCollector.Instance.DescribeQueryTagSightings(
                new LongQueryCompletionsCollector.Row { QueryHash = "1885667171979197067", ObjectName = "p" })!;
            var fromStats = QueryStatsCollector.Instance.DescribeQueryTagSightings(
                new QueryStatsCollector.Row { QueryHash = QueryStatsText, QueryText = "SELECT 1;" })!;
            int tag = await NewTagAsync(env, "Pinned");
            await AssignHashAsync(env, tag, QueryStatsText);

            await SightAsync(env, fromTrace, fromStats);
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, builder));

            Assert.Equal("1", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings WHERE key_kind = 'hash'"));
            Assert.Equal(new[] { $"hash|{QueryStatsText}|{tag}|hand_hash" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AnObjectSighting_IsTaggedByAHandAssignmentOnThatObject()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await NewTagAsync(env, "Nightly");
            await ExecAsync(env, $"INSERT INTO config.query_tag_assignments (tag_id, kind, database_name, schema_name, object_name, created_by) VALUES ({tag}, 'object', 'Sales', 'dbo', 'LoadOrders', 'test')");
            var sighting = QueryTagSightings.ObjectKey("Sales", "dbo", "LoadOrders")!;
            await SightAsync(env, new[] { sighting }, HashSightings("0xAA", "App"));
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, builder));

            Assert.Equal(new[] { $"object|Sales.dbo.LoadOrders|{tag}|hand_object" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AnAssignmentOnAnObjectThatDiffersOnlyByCase_TagsTheSightedKey_AndTheMapRowCarriesTheSightedText()
    {
        await WithStoreAsync(async env =>
        {
            /* The reads join config.query_tag_map by exact key text, so the map row must carry the DMV's case, not the assignment's. */
            int tag = await NewTagAsync(env, "Orders");
            await ExecAsync(env, $"INSERT INTO config.query_tag_assignments (tag_id, kind, database_name, schema_name, object_name, created_by) VALUES ({tag}, 'object', 'sales', 'dbo', 'getorders', 'test')");
            await SightAsync(env, new[] { QueryTagSightings.ObjectKey("Sales", "dbo", "GetOrders")! });
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, builder));

            Assert.Equal(new[] { $"object|Sales.dbo.GetOrders|{tag}|hand_object" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task OneHashSightedInTwoDatabases_IsTwoSightingRows_AndADatabaseRuleTagsItFromTheMapBuiltOverBoth()
    {
        await WithStoreAsync(async env =>
        {
            int archive = await NewTagAsync(env, "Archive");
            await NewRuleAsync(env, archive, "database", "Archive*");

            /* Same hash, same application, login and host; only the database differs. Sales is sighted first, so the old key
               kept Sales for the one row and the Archive rule could never match. */
            await SightAsync(env, HashSightings("0xAA", "App", database: "Sales"));
            await SightAsync(env, HashSightings("0xAA", "App", database: "Archive01"));
            await SightAsync(env, HashSightings("0xAA", "App", database: "Sales"));

            Assert.Equal("2", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal("1", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xAA' AND database_name = 'Sales'"));
            Assert.Equal("1", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xAA' AND database_name = 'Archive01'"));

            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, builder));

            Assert.Equal(new[] { $"hash|0xAA|{archive}|rule" }, await MapAsync(env));
            Assert.Equal("database", await ScalarAsync(env, "SELECT matched_field FROM config.query_tag_map WHERE key = '0xAA'"));
        });
    }

    [Fact]
    public async Task AServerWithNoCursor_HasItsWholeMapAfterOnePass_EvenWithMoreKeysThanThePerPassCap()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await NewTagAsync(env, "Reports");
            await NewRuleAsync(env, tag, "application", "Report*");
            await SightAsync(env, HashSightings("0x01", "Report"), HashSightings("0x02", "Report"), HashSightings("0x03", "Report"), HashSightings("0x04", "Report"), HashSightings("0x05", "Report"));

            /* A cap of 2 would take three more passes to drain these five. A server with no cursor (a fresh process) rebuilds, which has no cap. */
            var builder = new QueryTagMapBuilder(env.Source, keysPerServerPerPass: 2);
            Assert.True(await PassAsync(env, builder));

            Assert.Equal(5, (await MapAsync(env)).Count);
        });
    }

    [Fact]
    public async Task TheBuffer_SumsCounts_KeepsTheFirstSampleCutAtTheWritersSampleLength_AndFlushesOnceThenHoldsNothing()
    {
        await WithStoreAsync(async env =>
        {
            var buffer = new QueryTagSightingBuffer(env.Source);
            string longText = new string('x', QueryTagSightingWriter.TextSampleChars + 100);
            await buffer.AppendAsync(Server, HashSightings("0xAA", "App", longText), env.Ct);
            await buffer.AppendAsync(Server, HashSightings("0xAA", "App", "second"), env.Ct);
            await buffer.AppendAsync(Server, HashSightings("0xBB", "App"), env.Ct);
            await buffer.AppendAsync(Server, Array.Empty<QueryTagSighting>(), env.Ct);

            Assert.Equal(2, buffer.Count);
            Assert.Equal("0", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings"));

            Assert.Equal(2, await buffer.FlushAsync(env.Ct));

            Assert.Equal(0, buffer.Count);
            Assert.Equal("2", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal(QueryTagSightingWriter.TextSampleChars.ToString(CultureInfo.InvariantCulture), await ScalarAsync(env, "SELECT char_length(text_sample) FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal(0, await buffer.FlushAsync(env.Ct));
        });
    }

    [Fact]
    public async Task ABufferAtItsCap_FlushesAtTheNextAppend_RatherThanGrowing()
    {
        await WithStoreAsync(async env =>
        {
            int cap = QueryTagSightingBuffer.SightingBufferCap;
            var buffer = new QueryTagSightingBuffer(env.Source);
            var full = Enumerable.Range(1, cap).SelectMany(i => HashSightings("0x" + i.ToString("X8", CultureInfo.InvariantCulture), "App")).ToList();
            await buffer.AppendAsync(Server, full, env.Ct);
            Assert.Equal(cap, buffer.Count);
            Assert.Equal("0", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings"));

            await buffer.AppendAsync(Server, HashSightings("0xFFFFFFFF", "App"), env.Ct);

            Assert.Equal(cap.ToString(CultureInfo.InvariantCulture), await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings"));
            Assert.Equal(1, buffer.Count);
        });
    }

    [Fact]
    public async Task AFlushThatWouldFailAgain_DropsItsEntries_LogsOnce_AndNeverThrowsOrRetries()
    {
        await WithStoreAsync(async env =>
        {
            var log = new RecordingLogger();
            var buffer = new QueryTagSightingBuffer(env.Source, log);
            await ExecAsync(env, "ALTER TABLE collect.query_tag_sightings RENAME TO query_tag_sightings_gone");
            await buffer.AppendAsync(Server, HashSightings("0xAA", "App"), env.Ct);
            Assert.Equal(0, log.Warnings);

            Assert.Equal(0, await buffer.FlushAsync(env.Ct));

            Assert.Equal(1, log.Warnings);
            Assert.Equal(0, buffer.Count);
            Assert.Equal(0, await buffer.FlushAsync(env.Ct));
            Assert.Equal(1, log.Warnings);
        });
    }

    [Fact]
    public async Task AFlushThatTimesOut_KeepsItsSightings_AndTheNextFlushWritesEachOnce()
    {
        await WithStoreAsync(async env =>
        {
            await SightAsync(env, HashSightings("0xAA", "App", text: ""));
            var log = new RecordingLogger();
            var buffer = new QueryTagSightingBuffer(env.Source, log, commandTimeoutSeconds: 1);
            /* The stored row has no text, so this sighting updates it and needs its row lock. */
            await buffer.AppendAsync(Server, HashSightings("0xAA", "App", "SELECT 2;"), env.Ct);
            await buffer.AppendAsync(Server, HashSightings("0xBB", "App"), env.Ct);

            await using (var blocker = await env.Source.OpenConnectionAsync(env.Ct))
            await using (var transaction = await blocker.BeginTransactionAsync(env.Ct))
            {
                await using var hold = new NpgsqlCommand("SELECT 1 FROM collect.query_tag_sightings WHERE key = '0xAA' FOR UPDATE", blocker, transaction);
                Assert.Equal(1, await hold.ExecuteScalarAsync(env.Ct));

                Assert.Equal(0, await buffer.FlushAsync(env.Ct));

                Assert.Equal(2, buffer.Count);
                Assert.Equal(1, log.Warnings);
                await transaction.RollbackAsync(env.Ct);
            }

            Assert.Equal(2, await buffer.FlushAsync(env.Ct));

            Assert.Equal(0, buffer.Count);
            Assert.Equal(1, log.Warnings);
            Assert.Equal("0xAA|SELECT 2;,0xBB|SELECT 1;", await ScalarAsync(env, "SELECT string_agg(key || '|' || text_sample, ',' ORDER BY key) FROM collect.query_tag_sightings"));
        });
    }

    [Fact]
    public async Task AFlushThatTimesOut_KeepsHalfTheCap_AndTheWarningSaysHowManyWereKeptAndDropped()
    {
        await WithStoreAsync(async env =>
        {
            var log = new RecordingLogger();
            var buffer = new QueryTagSightingBuffer(env.Source, log, cap: 10, commandTimeoutSeconds: 1);
            await buffer.AppendAsync(Server, Enumerable.Range(1, 8).SelectMany(i => HashSightings("0x0" + i.ToString(CultureInfo.InvariantCulture), "App")).ToList(), env.Ct);
            Assert.Equal(8, buffer.Count);

            await using var blocker = await env.Source.OpenConnectionAsync(env.Ct);
            await using var transaction = await blocker.BeginTransactionAsync(env.Ct);
            await using var hold = new NpgsqlCommand("LOCK TABLE collect.query_tag_sightings IN ACCESS EXCLUSIVE MODE", blocker, transaction);
            await hold.ExecuteNonQueryAsync(env.Ct);

            Assert.Equal(0, await buffer.FlushAsync(env.Ct));

            Assert.Equal(5, buffer.Count);
            Assert.Equal(1, log.Warnings);
            Assert.Equal("53", new string(log.LastWarning.Where(char.IsDigit).ToArray()));
        });
    }

    [Fact]
    public async Task ASightingBufferedWhenTheServiceStops_IsInTheStoreAfterTheShutdownDrain()
    {
        await WithStoreAsync(async env =>
        {
            var buffer = new QueryTagSightingBuffer(env.Source);
            await buffer.AppendAsync(Server, HashSightings("0xAA", "App"), env.Ct);
            Assert.Equal("0", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings"));

            /* No map pass in flight, the way a stop that lands between two passes finds the worker. */
            await DarlingWorker.DrainQueryTagSightingsAsync(null, buffer);

            Assert.Equal(0, buffer.Count);
            Assert.Equal("1", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xAA'"));
        });
    }

    [Fact]
    public async Task AFlushCancelledBeforeTheWrite_KeepsItsRows_AndTheNextFlushWritesThemWithTheirCountsAndFirstSample()
    {
        await WithStoreAsync(async env =>
        {
            var buffer = new QueryTagSightingBuffer(env.Source);
            await buffer.AppendAsync(Server, HashSightings("0xAA", "App", "first text"), env.Ct);
            await buffer.AppendAsync(Server, HashSightings("0xBB", "App"), env.Ct);

            using var cancelled = new CancellationTokenSource();
            await cancelled.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => buffer.FlushAsync(cancelled.Token));

            Assert.Equal(2, buffer.Count);
            Assert.Equal("0", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings"));

            /* Sighted again before the next flush: the counts add and the first text stays. */
            await buffer.AppendAsync(Server, HashSightings("0xAA", "App", "later text"), env.Ct);
            Assert.Equal(2, buffer.Count);
            Assert.Equal(2, await buffer.FlushAsync(env.Ct));

            Assert.Equal("2", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal("first text", await ScalarAsync(env, "SELECT text_sample FROM collect.query_tag_sightings WHERE key = '0xAA'"));
            Assert.Equal("1", await ScalarAsync(env, "SELECT seen_count FROM collect.query_tag_sightings WHERE key = '0xBB'"));
        });
    }

    [Fact]
    public void AFlushWritesInTheSevenPartIdentityOrder_NotFirstSeenOrder()
    {
        var rows = new List<QueryTagSightingWriter.CollapsedSighting>
        {
            new() { ServerId = 2, Kind = "hash", Key = "0x01", Application = "A" },
            new() { ServerId = 1, Kind = "hash", Key = "0x02", Application = "B", Database = "Sales" },
            new() { ServerId = 1, Kind = "hash", Key = "0x02", Application = "B" },
            new() { ServerId = 1, Kind = "hash", Key = "0x02", Application = "A", Login = "z" },
            new() { ServerId = 1, Kind = "caller", Key = "0x09" },
        };

        QueryTagSightingWriter.SortByIdentity(rows);

        /* Server, kind, key, application, login, host, database; a missing field sorts as an empty one. */
        Assert.Equal(
            new[] { "1|caller|0x09|||", "1|hash|0x02|A|z|", "1|hash|0x02|B||", "1|hash|0x02|B||Sales", "2|hash|0x01|A||" },
            rows.Select(r => $"{r.ServerId}|{r.Kind}|{r.Key}|{r.Application}|{r.Login}|{r.Database}").ToArray());
    }

    [Fact]
    public async Task APassOverNoServers_StampsTheVersion_AndTheFirstPassOverARealServerBuildsItsMap()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await NewTagAsync(env, "Reports");
            await NewRuleAsync(env, tag, "application", "Report*");
            await SightAsync(env, HashSightings("0x01", "Report"));
            string version = await ScalarAsync(env, "SELECT rules_version FROM config.query_tag_state");
            var builder = new QueryTagMapBuilder(env.Source);

            Assert.True(await builder.RunMapPassAsync(Array.Empty<int>(), env.Ct));

            Assert.Equal(version, await ScalarAsync(env, "SELECT built_version FROM config.query_tag_state"));

            Assert.True(await PassAsync(env, builder));

            Assert.Equal(version, await ScalarAsync(env, "SELECT built_version FROM config.query_tag_state"));
            Assert.Single(await MapAsync(env));
        });
    }

    [Fact]
    public async Task AServerExtendedUnderOneRuleSet_ThatIsOutOfTheRebuildAllPass_IsRebuiltUnderTheNewRulesWhenItReturns()
    {
        await WithStoreAsync(async env =>
        {
            const int other = 7302;
            int tagA = await NewTagAsync(env, "SetA");
            int tagB = await NewTagAsync(env, "SetB");
            int ruleId = await NewRuleAsync(env, tagA, "application", "Report*");
            await SightAsync(env, HashSightings("0x01", "Report"));
            await SightOnAsync(env, other, HashSightings("0x02", "Report"));
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await builder.RunMapPassAsync(new[] { Server, other }, env.Ct));
            await SightOnAsync(env, other, HashSightings("0x03", "Report"));
            Assert.True(await builder.RunMapPassAsync(new[] { Server, other }, env.Ct));
            Assert.Equal($"0x02|{tagA},0x03|{tagA}", await MapOfAsync(env, other));
            /* An extend re-reads the last two minutes of sightings, which would mask the gap: age them past it, as a real gap would. */
            await ExecAsync(env, "UPDATE collect.query_tag_sightings SET last_seen = last_seen - interval '1 hour', first_seen = first_seen - interval '1 hour'");

            /* The rule changes to set B while the other server is out of the pass (disabled, say). */
            await ExecAsync(env, $"UPDATE config.query_tag_rules SET tag_id = {tagB} WHERE id = {ruleId}");
            string version = await ScalarAsync(env, "SELECT rules_version FROM config.query_tag_state");
            Assert.NotEqual(version, await ScalarAsync(env, "SELECT built_version FROM config.query_tag_state"));
            Assert.True(await PassAsync(env, builder));
            Assert.Equal(version, await ScalarAsync(env, "SELECT built_version FROM config.query_tag_state"));
            Assert.Equal($"0x01|{tagB}", await MapOfAsync(env, Server));

            /* It returns: the state row says the map is current, so the pass must rebuild it, not extend it. */
            Assert.True(await builder.RunMapPassAsync(new[] { Server, other }, env.Ct));

            Assert.Equal($"0x02|{tagB},0x03|{tagB}", await MapOfAsync(env, other));
        });
    }

    [Fact]
    public async Task APassOverNoServers_DropsEveryCursor_SoTheServerThatComesBackIsRebuiltUnderTheCurrentRules()
    {
        await WithStoreAsync(async env =>
        {
            int tagA = await NewTagAsync(env, "SetA");
            int tagB = await NewTagAsync(env, "SetB");
            int ruleId = await NewRuleAsync(env, tagA, "application", "Report*");
            await SightAsync(env, HashSightings("0x01", "Report"));
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, builder));
            Assert.True(await PassAsync(env, builder));
            Assert.Equal($"0x01|{tagA}", await MapOfAsync(env, Server));
            await ExecAsync(env, "UPDATE collect.query_tag_sightings SET last_seen = last_seen - interval '1 hour', first_seen = first_seen - interval '1 hour'");

            await ExecAsync(env, $"UPDATE config.query_tag_rules SET tag_id = {tagB} WHERE id = {ruleId}");
            string version = await ScalarAsync(env, "SELECT rules_version FROM config.query_tag_state");
            Assert.True(await builder.RunMapPassAsync(Array.Empty<int>(), env.Ct));
            Assert.Equal(version, await ScalarAsync(env, "SELECT built_version FROM config.query_tag_state"));

            Assert.True(await PassAsync(env, builder));

            Assert.Equal($"0x01|{tagB}", await MapOfAsync(env, Server));
        });
    }

    [Fact]
    public async Task OneHashSightedInTwoDatabases_ResolvesToTheSameRowOnEveryRebuild_WhateverOrderTheyWereWritten()
    {
        await WithStoreAsync(async env =>
        {
            int archive = await NewTagAsync(env, "Archive");
            await NewRuleAsync(env, archive, "database", "Archive*");

            /* Archive02 is written first, so a read with no total order tends to return it first; the order is by database. */
            foreach (string database in new[] { "Archive05", "Archive04", "Archive03", "Archive02", "Archive01" })
            {
                await SightAsync(env, HashSightings("0xAA", "App", database: database));
            }

            var builder = new QueryTagMapBuilder(env.Source);

            Assert.True(await PassAsync(env, builder));
            string first = await ScalarAsync(env, "SELECT matched_value FROM config.query_tag_map WHERE key = '0xAA'");
            await ExecAsync(env, "UPDATE config.query_tag_state SET built_version = 0");
            Assert.True(await PassAsync(env, builder));
            string second = await ScalarAsync(env, "SELECT matched_value FROM config.query_tag_map WHERE key = '0xAA'");

            Assert.Equal("Archive01", first);
            Assert.Equal(first, second);
        });
    }

    private static readonly MethodInfo WriteBatchMethod = typeof(DarlingCollectorRunner)
        .GetMethod("WriteBatchAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;

    private static ServerRuntime RunnerServer() => new()
    {
        Config = new MonitoredServer { Name = "tag-qs", Host = "tag-qs" },
        ConnectionString = "Server=tag-qs",
        Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
        StorageName = "tag-qs",
        ServerId = Server,
        EngineEdition = 3,
    };

    private static async Task WriteSnapshotBatchAsync(DarlingCollectorRunner runner, NpgsqlConnection connection, string hash, string application, CancellationToken token)
    {
        var server = RunnerServer();
        var collectionTime = DateTime.UtcNow;
        var context = new CollectorContext
        {
            ServerId = server.ServerId,
            ServerName = server.StorageName,
            CollectionTime = collectionTime,
            Deltas = new CollectorDeltaCalculator(),
            Target = server.Target,
        };
        var rows = new List<QuerySnapshotsCollector.Row>
        {
            new() { SessionId = 55, QueryHash = hash, DatabaseName = "Sales", ProgramName = application, LoginName = "svc", HostName = "H1", QueryText = "SELECT 1;" },
        };
        var task = (Task)WriteBatchMethod.MakeGenericMethod(typeof(QuerySnapshotsCollector.Row)).Invoke(
            runner, new object?[] { connection, QuerySnapshotsCollector.Instance, rows, server, collectionTime, context, token })!;
        await task;
    }

    [Fact]
    public async Task ACollectorBatchThroughTheRunner_OpensNoStoreConnectionForItsSightings_AndTheMapPassAfterItHasThemInTheTable()
    {
        await WithStoreAsync(async env =>
        {
            /* The runner's own data source is unreachable: a sightings write through it would log a warning. The batch's rows go in on
               the connection the test hands WriteBatchAsync, so a clean log means the sighting never went near the runner's source. */
            await using var unreachable = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Database=x;Timeout=1");
            var log = new RecordingLogger();
            var offline = new DarlingCollectorRunner(unreachable, new CollectorDeltaCalculator(), log);
            await WriteSnapshotBatchAsync(offline, env.Store, "0xAA", "ReportServer", env.Ct);

            Assert.Equal(0, log.Warnings);
            Assert.Equal(1, offline.QueryTagSightings.Count);
            Assert.Equal("0", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings"));

            /* The map pass flushes the buffer first and tags what it holds in the same pass. */
            int reports = await NewTagAsync(env, "Reports");
            await NewRuleAsync(env, reports, "application", "ReportServer*");
            var runner = new DarlingCollectorRunner(env.Source, new CollectorDeltaCalculator());
            await WriteSnapshotBatchAsync(runner, env.Store, "0xBB", "ReportServer 2", env.Ct);
            Assert.Equal("0", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings"));

            var builder = new QueryTagMapBuilder(env.Source, sightings: runner.QueryTagSightings);
            Assert.True(await PassAsync(env, builder));

            Assert.Equal("1", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings WHERE key = '0xBB'"));
            Assert.Equal(new[] { $"hash|0xBB|{reports}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task TheV194Rung_KeepsExistingSightingRows_SwapsTheKeyForTheDatabaseOne_AndTheViewerProbeReadsTheNewTop()
    {
        await WithStoreAsync(async env =>
        {
            Assert.Equal(PgStoreVersionsFunction.Version, await ProbedVersionAsync(env));
            Assert.Equal("ux_query_tag_sightings_key_db", await ScalarAsync(env, "SELECT indexname FROM pg_indexes WHERE tablename = 'query_tag_sightings' AND indexname LIKE 'ux_%'"));

            /* A store one rung behind, holding sightings written under the six-part key. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(env.Store, 193, env.Ct);
            await ExecAsync(env, "DELETE FROM darling_schema_version WHERE version >= 194");
            Assert.Equal("ux_query_tag_sightings_key", await ScalarAsync(env, "SELECT indexname FROM pg_indexes WHERE tablename = 'query_tag_sightings' AND indexname LIKE 'ux_%'"));
            Assert.Equal(193, await ProbedVersionAsync(env));
            await ExecAsync(env,
                $"INSERT INTO collect.query_tag_sightings (server_id, key_kind, key, database_name, application_name) VALUES ({Server}, 'hash', '0xAA', 'Sales', 'App'), ({Server}, 'hash', '0xAA', NULL, 'Other')");

            await PgMigrations.MigrateAsync(env.Store, env.Ct);

            Assert.Equal(PgStoreVersionsFunction.Version, await ProbedVersionAsync(env));
            Assert.Equal("2", await ScalarAsync(env, "SELECT count(*) FROM collect.query_tag_sightings"));
            Assert.Equal("ux_query_tag_sightings_key_db", await ScalarAsync(env, "SELECT indexname FROM pg_indexes WHERE tablename = 'query_tag_sightings' AND indexname LIKE 'ux_%'"));
        });
    }

    private static async Task<int> ProbedVersionAsync(Env env)
    {
        var method = typeof(ViewerDataService).GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var arity = method.GetParameters().Length;

        await using var command = new NpgsqlCommand(ViewerDataService.StoreSchemaProbeSql, env.Store);
        await using var reader = await command.ExecuteReaderAsync(env.Ct);
        Assert.True(await reader.ReadAsync(env.Ct));

        var sentinels = new object[arity];
        for (var i = 0; i < arity; i++)
        {
            sentinels[i] = reader.GetBoolean(i);
        }

        return (int)method.Invoke(null, sentinels)!;
    }

    /* #9308: the extend cursor survives a service start. A key whose sightings are gone leaves the map only at a REBUILD (an
       extend never deletes), so whether a fresh builder kept or dropped it says which path its first pass took. */
    private static async Task<int> MapWithAKeyThatOnlyARebuildWouldDropAsync(Env env)
    {
        int tag = await NewTagAsync(env, "Reports");
        await NewRuleAsync(env, tag, "application", "Report*");
        await SightAsync(env, HashSightings("0xAA", "Report"), HashSightings("0xBB", "Report"));
        Assert.True(await PassAsync(env, new QueryTagMapBuilder(env.Source)));
        Assert.Equal(2, (await MapAsync(env)).Count);

        /* Retention removes 0xAA's sightings after the last pass. */
        await ExecAsync(env, "DELETE FROM collect.query_tag_sightings WHERE key = '0xAA'");
        return tag;
    }

    [Fact]
    public async Task AFreshBuilderOverACurrentMap_ExtendsFromTheStoredCursor_AndPicksUpASightingWrittenAfterTheLastPass()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);
            await SightAsync(env, HashSightings("0xCC", "Report"));

            /* A new process: no in-memory cursor. */
            Assert.True(await PassAsync(env, new QueryTagMapBuilder(env.Source)));

            Assert.Equal(new[] { $"hash|0xAA|{tag}|rule", $"hash|0xBB|{tag}|rule", $"hash|0xCC|{tag}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AFreshBuilder_RebuildsWhenTheStoredCursorWasBuiltAtAnOlderRulesVersion()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);
            var stored = (await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct))!;
            await QueryTagMapStore.UpsertMapAsync(env.Store, Server, Array.Empty<QueryTagMapRow>(), env.Ct, stored with { RulesVersion = stored.RulesVersion - 1 });

            Assert.True(await PassAsync(env, new QueryTagMapBuilder(env.Source)));

            Assert.Equal(new[] { $"hash|0xBB|{tag}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AFreshBuilder_RebuildsWhenBuiltVersionIsBehindRulesVersion()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);

            /* Any tag write bumps rules_version, so the map is behind and every server rebuilds. */
            await NewTagAsync(env, "Other");
            Assert.NotEqual(
                await ScalarAsync(env, "SELECT rules_version FROM config.query_tag_state"),
                await ScalarAsync(env, "SELECT built_version FROM config.query_tag_state"));

            Assert.True(await PassAsync(env, new QueryTagMapBuilder(env.Source)));

            Assert.Equal(new[] { $"hash|0xBB|{tag}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AFreshBuilder_RebuildsWhenTheStoredCursorIsOverADayOld_AndExtendsWhenItIsJustUnderOne()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);
            var stored = (await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct))!;
            DateTime clock = await QueryTagMapStore.ClockAsync(env.Store, env.Ct);

            await QueryTagMapStore.UpsertMapAsync(
                env.Store, Server, Array.Empty<QueryTagMapRow>(), env.Ct, stored with { Since = clock - QueryTagMapBuilder.MaxStoredCursorAge + TimeSpan.FromMinutes(5) });
            Assert.True(await PassAsync(env, new QueryTagMapBuilder(env.Source)));
            Assert.Equal(2, (await MapAsync(env)).Count);

            await QueryTagMapStore.UpsertMapAsync(
                env.Store, Server, Array.Empty<QueryTagMapRow>(), env.Ct, stored with { Since = clock - QueryTagMapBuilder.MaxStoredCursorAge - TimeSpan.FromMinutes(5) });
            Assert.True(await PassAsync(env, new QueryTagMapBuilder(env.Source)));

            Assert.Equal(new[] { $"hash|0xBB|{tag}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AFreshBuilder_ExtendsFromACursorTheLastExtendMoved_NotFromTheRebuildsCursor()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);
            var afterRebuild = (await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct))!;

            var first = new QueryTagMapBuilder(env.Source);
            Assert.True(await PassAsync(env, first));
            await SightAsync(env, HashSightings("0xCC", "Report"));
            Assert.True(await PassAsync(env, first));

            var afterExtends = (await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct))!;
            Assert.True(afterExtends.Since > afterRebuild.Since);
            Assert.Equal(afterRebuild.RulesVersion, afterExtends.RulesVersion);
            Assert.Equal(new[] { $"hash|0xAA|{tag}|rule", $"hash|0xBB|{tag}|rule", $"hash|0xCC|{tag}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AMapWriteThatRollsBack_LeavesTheStoredCursorWhereItWas_ForARebuildAndForAnExtend()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await NewTagAsync(env, "Reports");
            var original = new QueryTagMapStoredCursor(1, new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc), "hash", "0xAA");
            await QueryTagMapStore.UpsertMapAsync(env.Store, Server, Array.Empty<QueryTagMapRow>(), env.Ct, original);
            var moved = original with { RulesVersion = 2, Since = original.Since.AddHours(1), AfterKey = "0xZZ" };

            /* The second row names a tag that does not exist, so the write fails inside its transaction. */
            var bad = new[]
            {
                new QueryTagMapRow("hash", "0xBB", tag, "rule", null, "application", "Report"),
                new QueryTagMapRow("hash", "0xCC", tag + 1000, "rule", null, "application", "Report"),
            };

            await Assert.ThrowsAsync<PostgresException>(() => QueryTagMapStore.ReplaceMapAsync(env.Store, Server, bad, env.Ct, moved));
            Assert.Equal(original, await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct));

            await Assert.ThrowsAsync<PostgresException>(() => QueryTagMapStore.UpsertMapAsync(env.Store, Server, bad, env.Ct, moved));
            Assert.Equal(original, await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct));
            Assert.Empty(await MapAsync(env));

            /* And a write that succeeds moves it. */
            await QueryTagMapStore.UpsertMapAsync(env.Store, Server, bad.Take(1).ToList(), env.Ct, moved);
            Assert.Equal(moved, await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct));
        });
    }

    [Fact]
    public async Task ARebuildAllPass_DropsTheStoredCursorOfAServerOutsideThePass_SoItRebuildsWhenItReturns()
    {
        await WithStoreAsync(async env =>
        {
            const int other = 7302;
            int tagA = await NewTagAsync(env, "SetA");
            int tagB = await NewTagAsync(env, "SetB");
            int ruleId = await NewRuleAsync(env, tagA, "application", "Report*");
            await SightAsync(env, HashSightings("0x01", "Report"));
            await SightOnAsync(env, other, HashSightings("0x02", "Report"));
            Assert.True(await new QueryTagMapBuilder(env.Source).RunMapPassAsync(new[] { Server, other }, env.Ct));
            Assert.NotNull(await QueryTagMapStore.ReadCursorAsync(env.Store, other, env.Ct));

            /* The rule changes while the other server is out of the pass. */
            await ExecAsync(env, $"UPDATE config.query_tag_rules SET tag_id = {tagB} WHERE id = {ruleId}");
            Assert.True(await new QueryTagMapBuilder(env.Source).RunMapPassAsync(new[] { Server }, env.Ct));

            Assert.Null(await QueryTagMapStore.ReadCursorAsync(env.Store, other, env.Ct));
            Assert.NotNull(await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct));

            /* A new process, rules unchanged since: the returning server has no stored cursor, so it rebuilds under set B. */
            Assert.True(await new QueryTagMapBuilder(env.Source).RunMapPassAsync(new[] { Server, other }, env.Ct));
            Assert.Equal($"0x02|{tagB}", await MapOfAsync(env, other));
        });
    }

    /* #9308: the weekly staggered rebuild. An extend never deletes, so a key whose sightings were deleted leaves the map only
       when its server is rebuilt: that is what these tests watch. */
    private static async Task StoreRebuiltAtAsync(Env env, int serverId, TimeSpan age)
    {
        var stored = (await QueryTagMapStore.ReadCursorAsync(env.Store, serverId, env.Ct))!;
        DateTime clock = await QueryTagMapStore.ClockAsync(env.Store, env.Ct);
        await QueryTagMapStore.UpsertMapAsync(env.Store, serverId, Array.Empty<QueryTagMapRow>(), env.Ct, stored with { RebuiltAt = clock - age });
    }

    [Fact]
    public async Task AServerRebuiltEightDaysAgo_IsRebuiltAfterTheStartupGrace_AndADeletedKeyLeavesTheMap()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);
            await StoreRebuiltAtAsync(env, Server, TimeSpan.FromDays(8));

            Assert.True(await PassAsync(env, new QueryTagMapBuilder(env.Source, rebuildStartupGrace: TimeSpan.Zero)));

            Assert.Equal(new[] { $"hash|0xBB|{tag}|rule" }, await MapAsync(env));
            DateTime clock = await QueryTagMapStore.ClockAsync(env.Store, env.Ct);
            Assert.True(clock - (await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct))!.RebuiltAt < TimeSpan.FromMinutes(5));
        });
    }

    [Fact]
    public async Task AServerRebuiltEightDaysAgo_ExtendsInsideTheStartupGrace()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);
            await StoreRebuiltAtAsync(env, Server, TimeSpan.FromDays(8));
            await SightAsync(env, HashSightings("0xCC", "Report"));

            Assert.True(await PassAsync(env, new QueryTagMapBuilder(env.Source, rebuildStartupGrace: TimeSpan.FromHours(1))));

            Assert.Equal(new[] { $"hash|0xAA|{tag}|rule", $"hash|0xBB|{tag}|rule", $"hash|0xCC|{tag}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AServerRebuiltSixDaysAgo_ExtendsAfterTheGrace()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);
            await StoreRebuiltAtAsync(env, Server, TimeSpan.FromDays(6));

            Assert.True(await PassAsync(env, new QueryTagMapBuilder(env.Source, rebuildStartupGrace: TimeSpan.Zero)));

            Assert.Equal(new[] { $"hash|0xAA|{tag}|rule", $"hash|0xBB|{tag}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task AStoredCursorWithNoRebuiltAt_DecodesAsRebuiltLongAgo_AndIsRebuiltAfterTheGrace()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);
            var stored = (await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct))!;

            /* The text part 1 stored: no rebuilt_at in it. */
            string partOne = System.Text.Json.JsonSerializer.Serialize(new { V = stored.RulesVersion, T = stored.Since.Ticks, K = stored.AfterKind, Key = stored.AfterKey });
            await using (var write = new NpgsqlCommand(
                "UPDATE collect.collector_state SET state_value = $1 WHERE server_id = $2 AND collector_name = 'query_tag_map' AND state_key = 'cursor'", env.Store))
            {
                write.Parameters.Add(new NpgsqlParameter { Value = partOne });
                write.Parameters.Add(new NpgsqlParameter { Value = Server });
                await write.ExecuteNonQueryAsync(env.Ct);
            }

            var decoded = (await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct))!;
            Assert.Equal(DateTime.MinValue, decoded.RebuiltAt);
            Assert.Equal(stored.Since, decoded.Since);

            Assert.True(await PassAsync(env, new QueryTagMapBuilder(env.Source, rebuildStartupGrace: TimeSpan.Zero)));

            Assert.Equal(new[] { $"hash|0xBB|{tag}|rule" }, await MapAsync(env));
        });
    }

    [Fact]
    public async Task WithTwoServersDue_AOnePassRebuildsOnlyTheOldest_AndTheNextPassRebuildsTheOther()
    {
        await WithStoreAsync(async env =>
        {
            const int other = 7302;
            int tag = await NewTagAsync(env, "Reports");
            await NewRuleAsync(env, tag, "application", "Report*");
            await SightAsync(env, HashSightings("0xAA", "Report"), HashSightings("0xBB", "Report"));
            await SightOnAsync(env, other, HashSightings("0xAA", "Report"), HashSightings("0xBB", "Report"));
            var both = new[] { Server, other };
            Assert.True(await new QueryTagMapBuilder(env.Source).RunMapPassAsync(both, env.Ct));
            Assert.Equal(2, (await MapAsync(env)).Count);
            Assert.Equal($"0xAA|{tag},0xBB|{tag}", await MapOfAsync(env, other));

            await ExecAsync(env, "DELETE FROM collect.query_tag_sightings WHERE key = '0xAA'");
            await StoreRebuiltAtAsync(env, Server, TimeSpan.FromDays(8));
            await StoreRebuiltAtAsync(env, other, TimeSpan.FromDays(9));

            var builder = new QueryTagMapBuilder(env.Source, rebuildStartupGrace: TimeSpan.Zero);
            Assert.True(await builder.RunMapPassAsync(both, env.Ct));
            Assert.Equal(2, (await MapAsync(env)).Count);
            Assert.Equal($"0xBB|{tag}", await MapOfAsync(env, other));

            Assert.True(await builder.RunMapPassAsync(both, env.Ct));
            Assert.Equal(new[] { $"hash|0xBB|{tag}|rule" }, await MapAsync(env));
            Assert.Equal($"0xBB|{tag}", await MapOfAsync(env, other));
        });
    }

    [Fact]
    public async Task ARebuildSetsRebuiltAt_AndAnExtendCarriesItForwardUnchanged()
    {
        await WithStoreAsync(async env =>
        {
            await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);
            await StoreRebuiltAtAsync(env, Server, TimeSpan.FromDays(3));
            var before = (await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct))!;

            var builder = new QueryTagMapBuilder(env.Source, rebuildStartupGrace: TimeSpan.Zero);
            await SightAsync(env, HashSightings("0xCC", "Report"));
            Assert.True(await PassAsync(env, builder));
            Assert.True(await PassAsync(env, builder));

            var after = (await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct))!;
            Assert.True(after.Since > before.Since);
            Assert.Equal(before.RebuiltAt, after.RebuiltAt);
        });
    }

    [Fact]
    public async Task ARebuildAllWhoseCursorDropFails_StillRebuildsAnOutsideServerThatHeldAnInMemoryCursor_WhenItReturns()
    {
        await WithStoreAsync(async env =>
        {
            const int other = 7303;
            int tagA = await NewTagAsync(env, "SetA");
            int tagB = await NewTagAsync(env, "SetB");
            int ruleId = await NewRuleAsync(env, tagA, "application", "Report*");
            await SightAsync(env, HashSightings("0x01", "Report"));
            await SightOnAsync(env, other, HashSightings("0x02", "Report"));

            /* Sighted long ago, so the next extend's two-minute overlap does not re-resolve it: only a rebuild can retag it. */
            await ExecAsync(env, "UPDATE collect.query_tag_sightings SET last_seen = last_seen - interval '1 hour'");
            var both = new[] { Server, other };
            var builder = new QueryTagMapBuilder(env.Source);
            Assert.True(await builder.RunMapPassAsync(both, env.Ct));
            Assert.Equal($"0x02|{tagA}", await MapOfAsync(env, other));

            /* The rule changes, and the stored-cursor delete that ends the rebuild-all pass fails. */
            await ExecAsync(env, $"UPDATE config.query_tag_rules SET tag_id = {tagB} WHERE id = {ruleId}");
            await ExecAsync(env, "CREATE FUNCTION public.fail_cursor_drop() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RAISE EXCEPTION 'cursor drop blocked'; END $f$");
            await ExecAsync(env, "CREATE TRIGGER fail_cursor_drop BEFORE DELETE ON collect.collector_state FOR EACH ROW EXECUTE FUNCTION public.fail_cursor_drop()");
            Assert.False(await builder.RunMapPassAsync(new[] { Server }, env.Ct));
            await ExecAsync(env, "DROP TRIGGER fail_cursor_drop ON collect.collector_state");

            /* The outside server returns: it must be rebuilt under set B, not extended over its set A rows. */
            Assert.True(await builder.RunMapPassAsync(both, env.Ct));
            Assert.Equal($"0x02|{tagB}", await MapOfAsync(env, other));
        });
    }

    private static async Task FailMapDeleteForAsync(Env env, int serverId)
    {
        await ExecAsync(env, $"CREATE FUNCTION public.fail_map_delete() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN IF OLD.server_id = {serverId} THEN RAISE EXCEPTION 'map delete blocked'; END IF; RETURN OLD; END $f$");
        await ExecAsync(env, "CREATE TRIGGER fail_map_delete BEFORE DELETE ON config.query_tag_map FOR EACH ROW EXECUTE FUNCTION public.fail_map_delete()");
    }

    [Fact]
    public async Task AnAgePickedRebuildThatFails_StillExtendsItsServer_AndTheNextPassRebuildsTheOtherDueServerInstead()
    {
        await WithStoreAsync(async env =>
        {
            const int other = 7304;
            int tag = await NewTagAsync(env, "Reports");
            await NewRuleAsync(env, tag, "application", "Report*");
            await SightAsync(env, HashSightings("0xAA", "Report"), HashSightings("0xBB", "Report"));
            await SightOnAsync(env, other, HashSightings("0xAA", "Report"), HashSightings("0xBB", "Report"));
            var both = new[] { Server, other };
            Assert.True(await new QueryTagMapBuilder(env.Source).RunMapPassAsync(both, env.Ct));

            /* Both are due, Server is the older, and its rebuild fails: the map delete of its rows raises. */
            await ExecAsync(env, "DELETE FROM collect.query_tag_sightings WHERE key = '0xAA'");
            await StoreRebuiltAtAsync(env, Server, TimeSpan.FromDays(9));
            await StoreRebuiltAtAsync(env, other, TimeSpan.FromDays(8));
            await FailMapDeleteForAsync(env, Server);
            await SightAsync(env, HashSightings("0xCC", "Report"));

            var builder = new QueryTagMapBuilder(env.Source, rebuildStartupGrace: TimeSpan.Zero);
            Assert.False(await builder.RunMapPassAsync(both, env.Ct));

            /* The failed rebuild did not stop the extend: the new key is mapped, and the deleted one stays (only a rebuild drops it). */
            Assert.Equal($"0xAA|{tag},0xBB|{tag},0xCC|{tag}", await MapOfAsync(env, Server));

            /* The next pass gives the slot to the other due server, so it is rebuilt and the pass is clean. */
            Assert.True(await builder.RunMapPassAsync(both, env.Ct));
            Assert.Equal($"0xBB|{tag}", await MapOfAsync(env, other));
            Assert.Equal($"0xAA|{tag},0xBB|{tag},0xCC|{tag}", await MapOfAsync(env, Server));
        });
    }

    [Fact]
    public async Task AServerBackedOffAfterAFailedAgeRebuild_IsPickedAgainOnceTheBackoffPasses_AndTheRebuildClearsIt()
    {
        await WithStoreAsync(async env =>
        {
            int tag = await MapWithAKeyThatOnlyARebuildWouldDropAsync(env);
            await StoreRebuiltAtAsync(env, Server, TimeSpan.FromDays(8));
            await FailMapDeleteForAsync(env, Server);

            /* A zero back-off has passed by the next pass. */
            var builder = new QueryTagMapBuilder(env.Source, rebuildStartupGrace: TimeSpan.Zero, ageRebuildBackoff: TimeSpan.Zero);
            Assert.False(await PassAsync(env, builder));
            Assert.Equal(2, (await MapAsync(env)).Count);

            await ExecAsync(env, "DROP TRIGGER fail_map_delete ON config.query_tag_map");
            Assert.True(await PassAsync(env, builder));
            Assert.Equal(new[] { $"hash|0xBB|{tag}|rule" }, await MapAsync(env));
            DateTime clock = await QueryTagMapStore.ClockAsync(env.Store, env.Ct);
            Assert.True(clock - (await QueryTagMapStore.ReadCursorAsync(env.Store, Server, env.Ct))!.RebuiltAt < TimeSpan.FromMinutes(5));
        });
    }

    /*
     * Four servers a pass rebuilds together (#9705), their rows next to each other in the heap of both tables, under one
     * rule (application Rpt*) whose matched value is the caller, so a row that reached another server's map shows in it:
     *   NoRows has nothing in either table.
     *   SlimOnly has 900 slim rows, K0001 to K0900, under RptS.
     *   Both has 200 sightings, K0001 to K0200, under RptC, and 300 slim rows, K0101 to K0400, under RptOld: the first
     *     hundred of them are keys it also sights, where only the sighting counts.
     *   Ordered has 150 keys, K0001 to K0150, each sighted under RptB and then under RptA: the heap gives RptB first and
     *     the order gives RptA, so every one of its keys is read back in order.
     * Both tables are analyzed. A server with rows in a table is estimated at its rows there, and a server with none is
     * one the statistics cannot place, taken at all the table's rows (1,200 slim rows, 500 sightings). So the store
     * estimates 1,700, 1,400, 500 and 1,500 rows for the four.
     */
    private const int NoRows = 7310;
    private const int SlimOnly = 7311;
    private const int Both = 7312;
    private const int Ordered = 7313;
    private static readonly int[] GroupServers = { NoRows, SlimOnly, Both, Ordered };

    /* The budgets that put the four servers in four groups of one, in two groups of two, and in one group. */
    private const int BudgetOfOne = 1;
    private const int BudgetOfTwo = 3200;
    private const int BudgetOfAll = 10_000;

    private static async Task SeedGroupServersAsync(Env env)
    {
        int reports = await NewTagAsync(env, "Reports");
        await NewRuleAsync(env, reports, "application", "Rpt*");

        const string key = "'K' || lpad(i::text, 4, '0')";
        const string sample = "rpad('SELECT ' || i::text || ' ', 1000, md5(i::text))";
        const string sightings = "INSERT INTO collect.query_tag_sightings (server_id, key_kind, key, database_name, application_name, login_name, host_name, text_sample) ";
        const string slim = "INSERT INTO collect.query_tag_sightings_slim (server_id, key_kind, key, database_name, application_name, login_name, host_name, last_seen) ";
        await ExecAsync(env, sightings
            + $"SELECT s.id, 'hash', {key}, 'Sales', s.app, 'svc', 'H1', {sample} FROM generate_series(1, 200) AS i "
            + $"CROSS JOIN (VALUES ({Both}, 'RptC'), ({Ordered}, 'RptB')) AS s(id, app) WHERE s.id = {Both} OR i <= 150 ORDER BY i, s.id");
        await ExecAsync(env, sightings + $"SELECT {Ordered}, 'hash', {key}, 'Sales', 'RptA', 'svc', 'H1', {sample} FROM generate_series(1, 150) AS i");
        await ExecAsync(env, slim
            + $"SELECT s.id, 'hash', {key}, 'Sales', s.app, 'svc', 'H1', now() FROM generate_series(1, 900) AS i "
            + $"CROSS JOIN (VALUES ({SlimOnly}, 'RptS'), ({Both}, 'RptOld')) AS s(id, app) WHERE s.id = {SlimOnly} OR i BETWEEN 101 AND 400 ORDER BY i, s.id");
        await ExecAsync(env, "ANALYZE collect.query_tag_sightings");
        await ExecAsync(env, "ANALYZE collect.query_tag_sightings_slim");
    }

    private static string Shape(List<List<int>> groups) => string.Join(" / ", groups.Select(group => string.Join(",", group)));

    /* The groups the store's estimates and a budget give the servers, by the same two calls the builder makes. */
    private static async Task<string> GroupsAsync(Env env, IReadOnlyList<int> servers, int budget) =>
        Shape(QueryTagRebuildGroups.Form(servers, await QueryTagMapStore.ReadRebuildRowEstimatesAsync(env.Store, servers, env.Ct), budget));

    /* Every column of every map row of one server, a NULL shown as "~", in key order, so two maps can be compared whole. */
    private static async Task<List<string>> WholeMapOfAsync(Env env, int serverId)
    {
        var rows = new List<string>();
        await using var command = new NpgsqlCommand(
            "SELECT key_kind || '|' || key || '|' || tag_id || '|' || source || '|' || COALESCE(rule_id::text, '~') || '|' || COALESCE(matched_field, '~') || '|' || COALESCE(matched_value, '~') "
            + "FROM config.query_tag_map WHERE server_id = " + serverId.ToString(CultureInfo.InvariantCulture) + " ORDER BY key_kind COLLATE \"C\", key COLLATE \"C\"",
            env.Store);
        await using var reader = await command.ExecuteReaderAsync(env.Ct);
        while (await reader.ReadAsync(env.Ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    private static async Task<long> BlocksOfAsync(Env env, string table) =>
        long.Parse(await ScalarAsync(env, $"SELECT pg_relation_size('{table}') / current_setting('block_size')::bigint"), CultureInfo.InvariantCulture);

    [Fact]
    public async Task AGroupedRebuild_GivesEveryServerTheMapItsOwnRebuildGives_InGroupsOfOne_OfTwo_AndOfAll_AtPagesOfOneBlockAndOfTheWholeTable()
    {
        await WithStoreAsync(async env =>
        {
            await SeedGroupServersAsync(env);
            Assert.True(await BlocksOfAsync(env, "collect.query_tag_sightings") >= 9, "the sightings are under 9 blocks");
            Assert.True(await BlocksOfAsync(env, "collect.query_tag_sightings_slim") >= 9, "the slim rows are under 9 blocks");

            /* Each server rebuilt alone, in a pass of its own. */
            var alone = new Dictionary<int, List<string>>();
            foreach (int serverId in GroupServers)
            {
                Assert.True(await new QueryTagMapBuilder(env.Source).RunMapPassAsync(new[] { serverId }, env.Ct), $"the rebuild of server {serverId} alone failed");
                alone[serverId] = await WholeMapOfAsync(env, serverId);
            }

            /* The four maps differ, a key of two servers is tagged by each server's own caller, and every key of the last
               server took the caller its ordered rows give first, which the heap gives second. */
            Assert.Empty(alone[NoRows]);
            Assert.Equal(900, alone[SlimOnly].Count);
            Assert.Equal(400, alone[Both].Count);
            Assert.Equal(150, alone[Ordered].Count);
            Assert.All(alone[SlimOnly], row => Assert.EndsWith("|application|RptS", row, StringComparison.Ordinal));
            Assert.Equal(200, alone[Both].Count(row => row.EndsWith("|application|RptC", StringComparison.Ordinal)));
            Assert.Equal(200, alone[Both].Count(row => row.EndsWith("|application|RptOld", StringComparison.Ordinal)));
            Assert.All(alone[Ordered], row => Assert.EndsWith("|application|RptA", row, StringComparison.Ordinal));

            foreach (var (budget, groups) in new[] { (BudgetOfOne, "7310 / 7311 / 7312 / 7313"), (BudgetOfTwo, "7310,7311 / 7312,7313"), (BudgetOfAll, "7310,7311,7312,7313") })
            {
                Assert.Equal(groups, await GroupsAsync(env, GroupServers, budget));
                foreach (int pageBlocks in new[] { 1, 1_000_000 })
                {
                    /* A tag write bumps the rules version, so the pass rebuilds every server, and the maps are emptied first,
                       so a map the pass did not write is not the map it is compared with. */
                    await NewTagAsync(env, $"Bump{budget}x{pageBlocks}");
                    await ExecAsync(env, "DELETE FROM config.query_tag_map");
                    var builder = new QueryTagMapBuilder(env.Source, rebuildPageBlocks: pageBlocks, rebuildGroupRows: budget);
                    Assert.True(await builder.RunMapPassAsync(GroupServers, env.Ct), $"the pass with a budget of {budget} rows and pages of {pageBlocks} blocks failed");
                    foreach (int serverId in GroupServers)
                    {
                        Assert.True(
                            alone[serverId].SequenceEqual(await WholeMapOfAsync(env, serverId)),
                            $"server {serverId} has another map than its own rebuild gives, with a budget of {budget} rows and pages of {pageBlocks} blocks");
                    }
                }
            }
        });
    }

    [Fact]
    public async Task APassThatRebuildsFourServers_ReadsEachTablesPagesOnceAGroup_NotOnceAServer()
    {
        await WithStoreAsync(async env =>
        {
            await SeedGroupServersAsync(env);

            /* The page statements the store receives, told by the store's own statement text. A page with an upper bound is
               the same text with more after it, so each counter counts both kinds of page of its table. */
            using var slimPages = new NpgsqlCommandCounter(env.Store.Database!, QueryTagMapStore.RebuildSlimSightings.LastPageSql);
            using var sightingsPages = new NpgsqlCommandCounter(env.Store.Database!, QueryTagMapStore.RebuildSightings.LastPageSql);

            /* The control: one read of each table through the store's reader, the whole table a page, is one page statement of
               that table and none of the other. */
            await using (var read = await QueryTagMapStore.BeginRebuildReadAsync(env.Store, env.Ct))
            {
                await foreach (var row in QueryTagMapStore.ReadRebuildRowsAsync(env.Store, GroupServers, QueryTagMapStore.RebuildSlimSightings, 1_000_000, env.Ct))
                {
                    Assert.Contains(row.ServerId, GroupServers);
                }

                Assert.Equal((1L, 0L), (slimPages.Count, sightingsPages.Count));
                await foreach (var row in QueryTagMapStore.ReadRebuildRowsAsync(env.Store, GroupServers, QueryTagMapStore.RebuildSightings, 1_000_000, env.Ct))
                {
                    Assert.Contains(row.ServerId, GroupServers);
                }

                Assert.Equal((1L, 1L), (slimPages.Count, sightingsPages.Count));
                await read.CommitAsync(env.Ct);
            }

            /* The page statements of one pass over the four servers. A tag write bumps the rules version, so it rebuilds them all. */
            int passes = 0;
            async Task<(long Slim, long Sightings)> PagesOfAPassAsync(int budget, int pageBlocks)
            {
                await NewTagAsync(env, "Bump" + (++passes).ToString(CultureInfo.InvariantCulture));
                long slimBefore = slimPages.Count;
                long sightingsBefore = sightingsPages.Count;
                var builder = new QueryTagMapBuilder(env.Source, rebuildPageBlocks: pageBlocks, rebuildGroupRows: budget);
                Assert.True(await builder.RunMapPassAsync(GroupServers, env.Ct), $"the pass with a budget of {budget} rows failed");
                return (slimPages.Count - slimBefore, sightingsPages.Count - sightingsBefore);
            }

            /* With the whole table a page, a group is one page statement of each table: one group of four servers reads each
               table once and not four times, two groups twice, and four groups of one four times. */
            Assert.Equal("7310,7311,7312,7313", await GroupsAsync(env, GroupServers, BudgetOfAll));
            Assert.Equal((1L, 1L), await PagesOfAPassAsync(BudgetOfAll, 1_000_000));
            Assert.Equal("7310,7311 / 7312,7313", await GroupsAsync(env, GroupServers, BudgetOfTwo));
            Assert.Equal((2L, 2L), await PagesOfAPassAsync(BudgetOfTwo, 1_000_000));
            Assert.Equal("7310 / 7311 / 7312 / 7313", await GroupsAsync(env, GroupServers, BudgetOfOne));
            Assert.Equal((4L, 4L), await PagesOfAPassAsync(BudgetOfOne, 1_000_000));

            /* With a block a page, one group reads each block of each table in one statement, once. */
            long slimBlocks = await BlocksOfAsync(env, "collect.query_tag_sightings_slim");
            long sightingsBlocks = await BlocksOfAsync(env, "collect.query_tag_sightings");
            Assert.True(slimBlocks >= 9 && sightingsBlocks >= 9, $"the tables are only {slimBlocks} and {sightingsBlocks} blocks");
            Assert.Equal((slimBlocks, sightingsBlocks), await PagesOfAPassAsync(BudgetOfAll, 1));
        });
    }

    /* The servers of the two failure tests: the three that have rows, which the shipped budget puts in one group. */
    private static readonly int[] FailureServers = { SlimOnly, Both, Ordered };

    /* Builds the three maps, then takes ten keys from every server's rows and bumps the rules version: the next pass rebuilds
       all three, and each new map is the old one without those ten keys. Returns the old maps and the old stored cursors. */
    private static async Task<(Dictionary<int, List<string>> Maps, Dictionary<int, QueryTagMapStoredCursor?> Cursors)> BuildThenChangeGroupAsync(Env env, QueryTagMapBuilder builder)
    {
        await SeedGroupServersAsync(env);
        Assert.Equal("7311,7312,7313", await GroupsAsync(env, FailureServers, QueryTagMapStore.RebuildGroupRows));
        Assert.True(await builder.RunMapPassAsync(FailureServers, env.Ct));

        var maps = new Dictionary<int, List<string>>();
        var cursors = new Dictionary<int, QueryTagMapStoredCursor?>();
        foreach (int serverId in FailureServers)
        {
            maps[serverId] = await WholeMapOfAsync(env, serverId);
            cursors[serverId] = await QueryTagMapStore.ReadCursorAsync(env.Store, serverId, env.Ct);
            Assert.Contains(maps[serverId], row => row.StartsWith("hash|K0010|", StringComparison.Ordinal));
            Assert.NotNull(cursors[serverId]);
        }

        await ExecAsync(env, "DELETE FROM collect.query_tag_sightings WHERE key < 'K0011'");
        await ExecAsync(env, "DELETE FROM collect.query_tag_sightings_slim WHERE key < 'K0011'");
        await NewTagAsync(env, "Bump");
        return (maps, cursors);
    }

    private static List<string> WithoutTheTenKeys(List<string> map) =>
        map.Where(row => string.CompareOrdinal(row.Split('|')[1], "K0011") >= 0).ToList();

    [Fact]
    public async Task AMapWriteThatFailsForOneServerOfAGroup_LeavesThatServerItsOldMapAndCursor_AndWritesTheOthers()
    {
        await WithStoreAsync(async env =>
        {
            var builder = new QueryTagMapBuilder(env.Source);
            var (oldMaps, oldCursors) = await BuildThenChangeGroupAsync(env, builder);

            /* The write of the group's second server fails: the delete of its map rows raises. */
            await FailMapDeleteForAsync(env, Both);
            Assert.False(await builder.RunMapPassAsync(FailureServers, env.Ct));

            Assert.Equal(oldMaps[Both], await WholeMapOfAsync(env, Both));
            Assert.Equal(oldCursors[Both], await QueryTagMapStore.ReadCursorAsync(env.Store, Both, env.Ct));
            foreach (int serverId in new[] { SlimOnly, Ordered })
            {
                Assert.Equal(WithoutTheTenKeys(oldMaps[serverId]), await WholeMapOfAsync(env, serverId));
                Assert.NotEqual(oldCursors[serverId], await QueryTagMapStore.ReadCursorAsync(env.Store, serverId, env.Ct));
            }

            /* With the failure gone the next pass writes the server that failed. */
            await ExecAsync(env, "DROP TRIGGER fail_map_delete ON config.query_tag_map");
            Assert.True(await builder.RunMapPassAsync(FailureServers, env.Ct));
            foreach (int serverId in FailureServers)
            {
                Assert.Equal(WithoutTheTenKeys(oldMaps[serverId]), await WholeMapOfAsync(env, serverId));
            }
        });
    }

    [Fact]
    public async Task AGroupReadThatFailsOnOneServersRow_LeavesThatServerItsOldMapAndCursor_AndRebuildsTheOthersAloneInTheSamePass()
    {
        await WithStoreAsync(async env =>
        {
            var builder = new QueryTagMapBuilder(env.Source);
            var (oldMaps, oldCursors) = await BuildThenChangeGroupAsync(env, builder);

            /* The slim table of this scratch store takes a row no read can take, a key that is NULL, under the group's
               second server. The read of the group fails on it, and so does that server's read alone. A read of either
               other server alone never asks for it. */
            await ExecAsync(env, "ALTER TABLE collect.query_tag_sightings_slim ALTER COLUMN key DROP NOT NULL");
            await ExecAsync(env, $"INSERT INTO collect.query_tag_sightings_slim (server_id, key_kind, key, last_seen) VALUES ({Both}, 'hash', NULL, now())");
            using var slimPages = new NpgsqlCommandCounter(env.Store.Database!, QueryTagMapStore.RebuildSlimSightings.LastPageSql);
            using var sightingsPages = new NpgsqlCommandCounter(env.Store.Database!, QueryTagMapStore.RebuildSightings.LastPageSql);
            Assert.False(await builder.RunMapPassAsync(FailureServers, env.Ct));

            /* The server whose own read fails keeps its map and cursor, and the two others have their new maps already. */
            Assert.Equal(oldMaps[Both], await WholeMapOfAsync(env, Both));
            Assert.Equal(oldCursors[Both], await QueryTagMapStore.ReadCursorAsync(env.Store, Both, env.Ct));
            foreach (int serverId in new[] { SlimOnly, Ordered })
            {
                Assert.Equal(WithoutTheTenKeys(oldMaps[serverId]), await WholeMapOfAsync(env, serverId));
                Assert.NotEqual(oldCursors[serverId], await QueryTagMapStore.ReadCursorAsync(env.Store, serverId, env.Ct));
            }

            /* The slim table was read four times, once for the group and once for each server alone, and the sightings
               table twice, for the two servers whose slim read went through. */
            Assert.Equal((4L, 2L), (slimPages.Count, sightingsPages.Count));

            /* Without that row the next pass rebuilds the server that failed. */
            await ExecAsync(env, "DELETE FROM collect.query_tag_sightings_slim WHERE key IS NULL");
            Assert.True(await builder.RunMapPassAsync(FailureServers, env.Ct));
            foreach (int serverId in FailureServers)
            {
                Assert.Equal(WithoutTheTenKeys(oldMaps[serverId]), await WholeMapOfAsync(env, serverId));
                Assert.NotEqual(oldCursors[serverId], await QueryTagMapStore.ReadCursorAsync(env.Store, serverId, env.Ct));
            }
        });
    }

    [Fact]
    public async Task AnAgePickedServerInAPassWithAGroupOfTwo_IsReadAloneAndBacksOffWhenItsRebuildFails_AndTheGroupIsReadOnce()
    {
        await WithStoreAsync(async env =>
        {
            await SeedGroupServersAsync(env);
            Assert.True(await new QueryTagMapBuilder(env.Source).RunMapPassAsync(FailureServers, env.Ct));
            var oldMaps = new Dictionary<int, List<string>>();
            foreach (int serverId in FailureServers)
            {
                oldMaps[serverId] = await WholeMapOfAsync(env, serverId);
            }

            /* Two servers lose their stored cursors, so a new builder rebuilds them, and the estimates put them in one
               group. The third keeps its cursor, rebuilt eight days ago, so the same pass picks it for age, and the write of
               its rebuild fails. Ten keys leave every server's rows, and the third server sights a new key. */
            await QueryTagMapStore.DropCursorsOutsideAsync(env.Store, new[] { Both }, env.Ct);
            await StoreRebuiltAtAsync(env, Both, TimeSpan.FromDays(8));
            await FailMapDeleteForAsync(env, Both);
            await ExecAsync(env, "DELETE FROM collect.query_tag_sightings WHERE key < 'K0011'");
            await ExecAsync(env, "DELETE FROM collect.query_tag_sightings_slim WHERE key < 'K0011'");
            await SightOnAsync(env, Both, HashSightings("0xCC", "RptNew"));
            Assert.Equal("7311,7313", await GroupsAsync(env, new[] { SlimOnly, Ordered }, QueryTagMapStore.RebuildGroupRows));

            using var slimPages = new NpgsqlCommandCounter(env.Store.Database!, QueryTagMapStore.RebuildSlimSightings.LastPageSql);
            using var sightingsPages = new NpgsqlCommandCounter(env.Store.Database!, QueryTagMapStore.RebuildSightings.LastPageSql);
            var builder = new QueryTagMapBuilder(env.Source, rebuildStartupGrace: TimeSpan.Zero);
            Assert.False(await builder.RunMapPassAsync(FailureServers, env.Ct));

            /* Each table was read twice: once for the group of two and once for the age-picked server alone. */
            Assert.Equal((2L, 2L), (slimPages.Count, sightingsPages.Count));
            foreach (int serverId in new[] { SlimOnly, Ordered })
            {
                Assert.Equal(WithoutTheTenKeys(oldMaps[serverId]), await WholeMapOfAsync(env, serverId));
            }

            /* The age-picked server's failed rebuild left its map, the ten keys still in it, and it was extended from its
               cursor: the new key is mapped. */
            var extended = await WholeMapOfAsync(env, Both);
            Assert.Contains(extended, row => row.StartsWith("hash|K0010|", StringComparison.Ordinal));
            Assert.Contains(extended, row => row.StartsWith("hash|0xCC|", StringComparison.Ordinal));

            /* It is backed off: the next pass picks no server for age, reads no page and is clean. */
            Assert.True(await builder.RunMapPassAsync(FailureServers, env.Ct));
            Assert.Equal((2L, 2L), (slimPages.Count, sightingsPages.Count));
        });
    }

    /* The node types of a plan and of every plan under it. */
    private static IEnumerable<string> PlanNodeTypes(System.Text.Json.JsonElement plan)
    {
        yield return plan.GetProperty("Node Type").GetString()!;
        if (plan.TryGetProperty("Plans", out var inner))
        {
            foreach (var type in inner.EnumerateArray().SelectMany(PlanNodeTypes))
            {
                yield return type;
            }
        }
    }

    [Fact]
    public async Task APageStatementOfThreeServers_IsOneTidRangeScan_InTheRebuildsReadTransaction()
    {
        await WithStoreAsync(async env =>
        {
            await SeedGroupServersAsync(env);

            /* The plan the store gives the statement the rebuild sends, with its parameters, inside the read transaction
               the rebuild opens: a page with an upper bound and the last page, of each table, for three servers. */
            await using var connection = await env.Source.OpenConnectionAsync(env.Ct);
            await using var read = await QueryTagMapStore.BeginRebuildReadAsync(connection, env.Ct);
            foreach (var table in new[] { QueryTagMapStore.RebuildSlimSightings, QueryTagMapStore.RebuildSightings })
            {
                long blocks = await BlocksOfAsync(env, table.Table);
                Assert.True(blocks >= 9, $"{table.Table} is only {blocks} blocks");
                foreach (var (from, to) in new (long, long?)[] { (2, 3), (blocks - 1, null) })
                {
                    await using var command = QueryTagMapStore.RebuildPageCommand(connection, table, FailureServers, from, to);
                    command.CommandText = "EXPLAIN (FORMAT JSON) " + command.CommandText;
                    using var plan = System.Text.Json.JsonDocument.Parse((string)(await command.ExecuteScalarAsync(env.Ct))!);
                    Assert.Equal(new[] { "Tid Range Scan" }, PlanNodeTypes(plan.RootElement[0].GetProperty("Plan")).ToArray());
                }
            }

            await read.CommitAsync(env.Ct);
        });
    }

    [Fact]
    public async Task ASlimTableThatIsNotAPlainTable_GivesNoEstimate_SoEveryServerIsAGroupOfOne()
    {
        await WithStoreAsync(async env =>
        {
            await SeedGroupServersAsync(env);
            Assert.Equal("7310,7311,7312,7313", await GroupsAsync(env, GroupServers, QueryTagMapStore.RebuildGroupRows));

            /* The slim table of this scratch store becomes a partitioned table whose one partition holds its rows: the
               table of that name has no blocks of its own, which is what an empty table looks like. */
            await ExecAsync(env, "ALTER TABLE collect.query_tag_sightings_slim RENAME TO query_tag_sightings_slim_rows");
            await ExecAsync(env, "CREATE TABLE collect.query_tag_sightings_slim (LIKE collect.query_tag_sightings_slim_rows) PARTITION BY RANGE (server_id)");
            await ExecAsync(env, "ALTER TABLE collect.query_tag_sightings_slim ATTACH PARTITION collect.query_tag_sightings_slim_rows DEFAULT");
            await ExecAsync(env, "ANALYZE collect.query_tag_sightings_slim");

            Assert.Empty(await QueryTagMapStore.ReadRebuildRowEstimatesAsync(env.Store, GroupServers, env.Ct));
            Assert.Equal("7310 / 7311 / 7312 / 7313", await GroupsAsync(env, GroupServers, QueryTagMapStore.RebuildGroupRows));
        });
    }

    [Fact]
    public async Task WhenTheRowEstimatesCannotBeRead_ThePassWarnsOnce_ReadsEachServerAlone_AndWritesEveryMap()
    {
        await WithStoreAsync(async env =>
        {
            await SeedGroupServersAsync(env);
            Assert.Equal("7310,7311,7312,7313", await GroupsAsync(env, GroupServers, QueryTagMapStore.RebuildGroupRows));

            /* A new session of this scratch database gives up a wait for a lock after 300 ms. The pool's idle sessions are
               closed, so the session the builder reads the estimates on is a new one. The setting is taken back, and the
               pool's idle sessions closed again, inside the builder's first warning, so that session is the only one that
               has it. */
            await ExecAsync(env, $"ALTER DATABASE \"{env.Store.Database}\" SET lock_timeout = '300ms'");
            env.Source.Clear();

            using var slimPages = new NpgsqlCommandCounter(env.Store.Database!, QueryTagMapStore.RebuildSlimSightings.LastPageSql);
            using var sightingsPages = new NpgsqlCommandCounter(env.Store.Database!, QueryTagMapStore.RebuildSightings.LastPageSql);

            /* The estimate asks for the blocks the slim table has now, which waits for a lock on the table. This session holds
               the whole table locked, so that statement fails, and lets go inside the log call of the builder's first warning:
               the builder goes on only after the table is free, and reads it. */
            await using var holder = await env.Store.BeginTransactionAsync(env.Ct);
            await ExecAsync(env, "LOCK TABLE collect.query_tag_sightings_slim IN ACCESS EXCLUSIVE MODE");
            var logger = new RecordingLogger(insideTheFirstWarning: () =>
            {
                holder.Rollback();
                using var reset = new NpgsqlCommand($"ALTER DATABASE \"{env.Store.Database}\" RESET lock_timeout", env.Store);
                reset.ExecuteNonQuery();
                env.Source.Clear();
            });
            var builder = new QueryTagMapBuilder(env.Source, logger, rebuildPageBlocks: 1_000_000);
            Assert.True(await builder.RunMapPassAsync(GroupServers, env.Ct));

            /* One warning, and with the whole table a page each of the four servers was read in a group of its own: four page
               statements a table, where the estimates give one group and one statement. */
            Assert.Equal(1, logger.Warnings);
            Assert.Equal((4L, 4L), (slimPages.Count, sightingsPages.Count));
            await using (var later = await env.Source.OpenConnectionAsync(env.Ct))
            await using (var show = new NpgsqlCommand("SHOW lock_timeout", later))
            {
                Assert.Equal("0", (string)(await show.ExecuteScalarAsync(env.Ct))!);
            }

            Assert.Empty(await WholeMapOfAsync(env, NoRows));
            Assert.Equal(900, (await WholeMapOfAsync(env, SlimOnly)).Count);
            Assert.Equal(400, (await WholeMapOfAsync(env, Both)).Count);
            Assert.Equal(150, (await WholeMapOfAsync(env, Ordered)).Count);
        });
    }

    [Fact]
    public async Task ATableAnalyzedEmptyAndFilledSince_IsTakenAtTheMostItsBlocksCanHold_AndOneAnalyzedAndGrownSince_IsEstimatedByTheBlocksItHasNow()
    {
        await WithStoreAsync(async env =>
        {
            const int other = 7304;
            var servers = new[] { Server, other };
            Task<Dictionary<int, double>> EstimatesAsync() => QueryTagMapStore.ReadRebuildRowEstimatesAsync(env.Store, servers, env.Ct);
            Task FillSlimAsync(int from, int to) => ExecAsync(env,
                "INSERT INTO collect.query_tag_sightings_slim (server_id, key_kind, key, database_name, application_name, login_name, host_name, last_seen) "
                + $"SELECT s.id, 'hash', 'K' || lpad(i::text, 6, '0'), 'Sales', 'App', 'svc', 'H1', now() FROM generate_series({from}, {to}) AS i CROSS JOIN (VALUES ({Server}), ({other})) AS s(id)");

            /* Only this test analyzes the scratch store's two tables. */
            await ExecAsync(env, "ALTER TABLE collect.query_tag_sightings SET (autovacuum_enabled = off)");
            await ExecAsync(env, "ALTER TABLE collect.query_tag_sightings_slim SET (autovacuum_enabled = off)");

            /* Both tables analyzed empty: each server has no rows. */
            await ExecAsync(env, "ANALYZE collect.query_tag_sightings");
            await ExecAsync(env, "ANALYZE collect.query_tag_sightings_slim");
            var empty = await EstimatesAsync();
            Assert.Equal(0, empty[Server], 6);
            Assert.Equal(0, empty[other], 6);

            /* The slim table filled and not analyzed: the count still says no rows in no blocks, and the column has no
               statistics. Each server is taken at the most the table's blocks can hold, which is over the 4,000 rows it has. */
            await FillSlimAsync(1, 2000);
            long blocks = await BlocksOfAsync(env, "collect.query_tag_sightings_slim");
            int blockSize = int.Parse(await ScalarAsync(env, "SHOW block_size"), CultureInfo.InvariantCulture);
            var filled = await EstimatesAsync();
            Assert.Equal((double)(blocks * QueryTagRebuildGroups.MaxHeapTuplesPerPage(blockSize)), filled[Server], 6);
            Assert.Equal(filled[Server], filled[other], 6);
            Assert.True(filled[Server] >= 4000, $"the ceiling of {blocks} blocks is {filled[Server]} rows, under the 4,000 the table has");

            /* Analyzed at 2,000 rows a server, then grown to 10,000 a server and not analyzed: the count says 2,000 and the
               estimate follows the table's blocks to about 10,000. */
            await ExecAsync(env, "ANALYZE collect.query_tag_sightings_slim");
            var counted = await EstimatesAsync();
            Assert.InRange(counted[Server], 1900, 2100);
            Assert.InRange(counted[other], 1900, 2100);
            await FillSlimAsync(2001, 10_000);
            var grown = await EstimatesAsync();
            Assert.InRange(grown[Server], 9000, 11_000);
            Assert.InRange(grown[other], 9000, 11_000);
        });
    }
}
