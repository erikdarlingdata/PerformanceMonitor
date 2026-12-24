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
/// #12130: a log entry whose SQLSTATE is XX001 (data_corrupted) or XX002 (index_corrupted) is the <c>corruption</c> family, judged by the code and
/// never the wording, on csvlog and jsonlog (which always carry it). Another XX state, and stderr with no SQLSTATE, are not.
/// </summary>
public sealed class PgCorruptionClassifierTests
{
    /* csvlog columns through backend_type, as PgServerLogCsvParserTests' RealRecord writes them; only severity, state and message vary. */
    private static string CsvRecord(string severity, string state, string message) =>
        "2026-09-24 01:54:43.008 UTC,\"app\",\"appdb\",83,\"::1:35192\",6ab482e3.53,1,\"SELECT\","
        + "2026-09-24 01:54:43 UTC,3/3,0," + severity + "," + state + ",\"" + message.Replace("\"", "\"\"") + "\","
        + ",,,,,,,,\"\",\"client backend\",,0\n";

    private static string JsonRecord(string severity, string state, string message) =>
        "{\"timestamp\":\"2026-09-24 01:54:43.008 UTC\",\"user\":\"app\",\"dbname\":\"appdb\",\"pid\":83,\"error_severity\":\""
        + severity + "\",\"state_code\":\"" + state + "\",\"message\":\"" + message.Replace("\"", "\\\"") + "\"}\n";

    private static List<PgLogEvent> Classify(IReadOnlyList<PgLogEntry> entries) =>
        new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(entries);

    [Theory]
    [InlineData("XX001", "ERROR", "invalid page in block 4 of relation base/16384/16385")]
    [InlineData("XX001", "WARNING", "page verification failed, calculated checksum 1 but expected 2")]
    [InlineData("XX002", "ERROR", "index \"orders_pk\" contains unexpected zero page at block 0")]
    public void ACsvlogEntryWithADataOrIndexCorruptedState_IsTheCorruptionFamily(string state, string severity, string message)
    {
        var entries = PgServerLogCsvParser.Parse(CsvRecord(severity, state, message), out _);

        var kept = Assert.Single(Classify(entries));

        Assert.Equal(PgLogFamilies.Corruption, kept.Family);
        Assert.Equal(state, kept.SqlState);
        Assert.Equal(severity, kept.Severity);
        Assert.Equal("appdb", kept.DatabaseName);
    }

    [Theory]
    [InlineData("XX001", "ERROR", "invalid page in block 4 of relation base/16384/16385")]
    [InlineData("XX002", "ERROR", "index \"orders_pk\" contains unexpected zero page at block 0")]
    public void AJsonlogEntryWithADataOrIndexCorruptedState_IsTheCorruptionFamily(string state, string severity, string message)
    {
        var entries = PgServerLogJsonParser.Parse(JsonRecord(severity, state, message), out _);

        var kept = Assert.Single(Classify(entries));

        Assert.Equal(PgLogFamilies.Corruption, kept.Family);
        Assert.Equal(state, kept.SqlState);
    }

    [Fact]
    public void AnotherXxState_IsAnErrorEvent_AndNotCorruption()
    {
        /* XX000 is internal_error: the same class (XX) as the two corruption codes, a different finding. */
        var csv = Classify(PgServerLogCsvParser.Parse(CsvRecord("ERROR", "XX000", "invalid page in block 4 of relation base/16384/16385"), out _));
        var json = Classify(PgServerLogJsonParser.Parse(JsonRecord("ERROR", "XX000", "cache lookup failed for relation 16385"), out _));

        Assert.Equal(PgLogFamilies.Error, Assert.Single(csv).Family);
        Assert.Equal(PgLogFamilies.Error, Assert.Single(json).Family);
    }

    [Fact]
    public void AStderrEntryWithNoSqlState_IsNotClassifiedByItsEnglishWording()
    {
        var kept = Assert.Single(new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(
            "2026-09-24 01:54:43.008 UTC [83] ERROR:  invalid page in block 4 of relation base/16384/16385\n"));

        Assert.Equal(PgLogFamilies.Error, kept.Family);
        Assert.Null(kept.SqlState);
    }

    [Fact]
    public void ACorruptionLogWithTheStatePrefix_IsTheCorruptionFamily()
    {
        var kept = Assert.Single(new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(
            "2026-09-24 01:54:43.008 UTC [83] XX001 ERROR:  invalid page in block 4 of relation base/16384/16385\n",
            logTimezoneIsUtc: true, logLinePrefix: "%m [%p] %e ", foreignZoneLines: out _));

        Assert.Equal(PgLogFamilies.Corruption, kept.Family);
    }

    [Theory]
    [InlineData("invalid page in block 4 of relation base/16384/16385", "base/16384/16385", 4L)]
    [InlineData("could not read block 9 in file \"base/16384/16385\": read only 0 of 8192 bytes", "base/16384/16385", 9L)]
    [InlineData("index \"orders_pk\" contains unexpected zero page at block 0", "orders_pk", 0L)]
    [InlineData("invalid page in block 4 of relation base/16384/16385; zeroing out page", "base/16384/16385", 4L)]
    [InlineData("ungueltige Seite", null, null)]
    public void TheNewestMessageNamesTheRelationAndBlock_WhenItCarriesThem(string message, string? target, long? block)
    {
        var (found, number) = PgTargetFactCollector.LiftCorruptionTarget(message);

        Assert.Equal(target, found);
        Assert.Equal(block, number);
    }

    [Fact]
    public void TheFactScoresCritical_AndItsAdviceNamesTheRelationTheBlockAndAmcheck()
    {
        var fact = new Fact
        {
            Source = PgTargetSources.DatabaseSource,
            Key = PgTargetFactKeys.CorruptionLogEvents,
            Value = 3,
            DatabaseName = "appdb",
            ObjectName = "base/16384/16385",
            Metadata = { ["databases_affected"] = 1, ["window_hours"] = 24, ["block"] = 4 },
        };

        Assert.Equal(PgTargetScorer.CorruptionLogEventsBand, PgTargetScorer.ScoreBase(fact));
        Assert.Equal(1.5, PgTargetScorer.CorruptionLogEventsBand);

        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.CorruptionLogEvents, new Dictionary<string, Fact> { [fact.Key] = fact });
        Assert.NotNull(advice);
        Assert.Contains("3 data corruption errors", advice!.Headline, StringComparison.Ordinal);
        Assert.Contains("appdb", advice.Headline, StringComparison.Ordinal);
        Assert.Contains("base/16384/16385, block 4", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("amcheck on base/16384/16385", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("bt_index_check", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("verify_heapam", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("restore the table from a backup", advice.Remediation, StringComparison.Ordinal);

        var unnamed = new Fact
        {
            Source = PgTargetSources.DatabaseSource,
            Key = PgTargetFactKeys.CorruptionLogEvents,
            Value = 1,
            Metadata = { ["window_hours"] = 24 },
        };
        var plain = PgTargetAdvice.Compose(PgTargetFactKeys.CorruptionLogEvents, new Dictionary<string, Fact> { [unnamed.Key] = unnamed });
        Assert.Contains("1 data corruption error ", plain!.Headline, StringComparison.Ordinal);
        Assert.Contains("amcheck on the relation the messages name", plain.Remediation, StringComparison.Ordinal);
    }
}

/// <summary>#12130: the fact reads stored corruption rows once each, inside the window, and names the newest one's relation and block.</summary>
[Collection("live-postgres")]
public sealed class PgCorruptionFactLiveTests
{
    private const string ServerName = "pgtarget-corruption-events";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Fact]
    public async Task StoredCorruptionRows_AreOneCriticalFact_CountedOnceEach_NamingTheNewestsRelation()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the corruption log fact test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-6);

            /* appdb: an older XX001 seen by two overlapping tail reads (the same hash twice, one event) and a newer XX002.
               otherdb: one. A row before the window, and an error-family row, count for nothing. */
            await PlantAsync(connection, start.AddHours(1), "appdb", "corruption", "invalid page in block 4 of relation base/16384/16385", "h1", ct);
            await PlantAsync(connection, start.AddHours(1).AddMinutes(1), "appdb", "corruption", "invalid page in block 4 of relation base/16384/16385", "h1", ct);
            await PlantAsync(connection, start.AddHours(4), "appdb", "corruption", "index \"orders_pk\" contains unexpected zero page at block 0", "h2", ct);
            await PlantAsync(connection, start.AddHours(2), "otherdb", "corruption", "invalid page in block 9 of relation base/16390/16391", "h3", ct);
            await PlantAsync(connection, start.AddHours(-3), "appdb", "corruption", "invalid page in block 1 of relation base/1/2", "h4", ct);
            await PlantAsync(connection, start.AddHours(3), "appdb", "error", "invalid page in block 7 of relation base/1/3", "h5", ct);

            var facts = await CollectAsync(postgres, start, end);

            var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.CorruptionLogEvents);
            Assert.Equal(3, fact.Value);
            Assert.Equal("appdb", fact.DatabaseName);
            Assert.Equal("orders_pk", fact.ObjectName);
            Assert.Equal(0, fact.Metadata["block"]);
            Assert.Equal(2, fact.Metadata["databases_affected"]);
            Assert.Equal(2, fact.Metadata["top_database_count"]);
            Assert.Equal(PgTargetScorer.CorruptionLogEventsBand, PgTargetScorer.ScoreBase(fact));

            await DeleteRowsAsync(connection, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, "postgres", 18, ct);
            await PlantAsync(connection, start.AddHours(3), "appdb", "error", "invalid page in block 7 of relation base/1/3", "h6", ct);
            Assert.DoesNotContain(await CollectAsync(postgres, start, end), f => f.Key == PgTargetFactKeys.CorruptionLogEvents);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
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

    /* collection_time is the event's time plus a minute: the reader's own order of events, and inside the window for every planted row. */
    private static async Task PlantAsync(
        NpgsqlConnection connection, DateTime at, string database, string family, string message, string hash, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, sqlstate, database_name, message, raw_line_hash)
VALUES ($1,$2,$3,$4,$5,$6,'ERROR','XX001',$7,$8,$9)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at.AddMinutes(1));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(family);
        command.Parameters.AddWithValue(database);
        command.Parameters.AddWithValue(message);
        command.Parameters.AddWithValue(hash);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_log_events WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_findings WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_muted WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
