/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #8817: <c>get_store_metrics</c> names the largest relations it does not enumerate (<c>inventory.largest_unenumerated</c>), and
/// asking for one of them by <c>object_name</c> used to answer <c>empty</c>, because the series has no row for a relation the
/// sweep sums into the one <c>other</c> row. Every relation the tool names can now be asked for by the name it gives.
/// </summary>
public sealed class StoreMetricsUnenumeratedNameLiveTests
{
    /* A plain table no named row sizes, created by the test and a couple of MB so it is always among the ten largest un-enumerated relations. (The oversized plan backlog used to be the example here and has its own row since the second part of #8817.) */
    private const string Backlog = "collect.zz_unenumerated_probe";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task<NpgsqlDataSource> SeededStoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using (var probe = new NpgsqlCommand("CREATE TABLE collect.zz_unenumerated_probe AS SELECT g, repeat('x', 1000) AS filler FROM generate_series(1, 4000) AS g", connection))
        {
            await probe.ExecuteNonQueryAsync(ct);
        }

        /* One sweep, so the tool has self-metrics to answer from: the store row and the catch-all rows. No row for the relation under test. */
        await using var insert = new NpgsqlCommand($@"
INSERT INTO collect.store_metrics (metric_time, object_name, object_kind, total_bytes, size_estimated) VALUES
    ($1, 'store',  '{StoreSelfMetrics.StoreObjectKind}',  10000000000, NULL),
    ($1, '{StoreSelfMetrics.OtherObjectName}', '{StoreSelfMetrics.OtherObjectKind}', 9000000000, NULL),
    ($1, 'system', '{StoreSelfMetrics.SystemObjectKind}', 1000000000, NULL)", connection);
        insert.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-2), DateTimeKind.Unspecified));
        await insert.ExecuteNonQueryAsync(ct);

        return NpgsqlDataSource.Create(scratch.ConnectionString);
    }

    [Theory]
    [InlineData("zz_unenumerated_probe")]
    [InlineData("collect.zz_unenumerated_probe")]
    [InlineData("COLLECT.ZZ_Unenumerated_Probe")]
    public async Task AnUnenumeratedRelation_IsFoundByTheNameTheToolGives_AgainstDevPostgres(string objectName)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #8817 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var dataSource = await SeededStoreAsync(scratch, ct);

        using var document = JsonDocument.Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, object_name: objectName));
        var root = document.RootElement;
        Assert.False(root.TryGetProperty("status", out var status) && status.GetString() == "empty",
            $"the tool answered empty for '{objectName}', a relation it names in inventory.largest_unenumerated: {root}");
        Assert.Equal("unenumerated_relation", root.GetProperty("view").GetString());
        Assert.Equal("none", root.GetProperty("history").GetString());
        Assert.Equal(1, root.GetProperty("relations_matched").GetInt32());
        var relation = root.GetProperty("relations").EnumerateArray().Single();
        Assert.Equal(Backlog, relation.GetProperty("relation").GetString());
        Assert.True(relation.GetProperty("total_bytes").GetInt64() > 0);
        Assert.Contains("no growth history", root.GetProperty("note").GetString(), StringComparison.Ordinal);

        /* as_of is the last sweep's time and total_bytes is read live, so the reply carries the time of that read under its own name. */
        var asOf = DateTime.Parse(root.GetProperty("as_of").GetString()!, null, System.Globalization.DateTimeStyles.RoundtripKind);
        var sizeReadAt = DateTime.Parse(root.GetProperty("size_read_at").GetString()!, null, System.Globalization.DateTimeStyles.RoundtripKind);
        Assert.True(sizeReadAt > asOf, $"size_read_at {sizeReadAt:o} is not after the sweep time as_of {asOf:o}");
        Assert.True(sizeReadAt <= DateTime.UtcNow);
    }

    [Theory]
    [InlineData("zz_unenumerated_probe", 1, "collect.zz_unenumerated_probe")]
    [InlineData("collect.zz_unenumerated_probe", 1, "collect.zz_unenumerated_probe")]
    [InlineData("zz_unenumerated_pro", 2, null)]
    [InlineData("zz%probe", 0, null)]
    public async Task ThePlainStoreLookup_FindsTheSameRowsAsTheTimescaleDbLookup_AgainstDevPostgres(string objectName, int expectedMatched, string? expectedFirst)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #8817 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var dataSource = await SeededStoreAsync(scratch, ct);

        /* A second table whose name contains the first one's: an exact name must still answer with the one table, a partial name with both. */
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        await using (var second = new NpgsqlCommand("CREATE TABLE collect.zz_unenumerated_probe_two AS SELECT g FROM generate_series(1, 10) AS g", connection))
        {
            await second.ExecuteNonQueryAsync(ct);
        }

        var plain = new DarlingStoreMetricsReader.JobExecutionLoggingReading(DarlingStoreMetricsReader.JobExecutionLoggingStatus.NotRegistered, null, null, null);
        var timescale = new DarlingStoreMetricsReader.JobExecutionLoggingReading(DarlingStoreMetricsReader.JobExecutionLoggingStatus.On, null, null, null);

        var plainFound = await DarlingStoreMetricsReader.GetUnenumeratedByNameAsync(dataSource, plain, objectName, 10, ct);
        var timescaleFound = await DarlingStoreMetricsReader.GetUnenumeratedByNameAsync(dataSource, timescale, objectName, 10, ct);

        Assert.NotNull(plainFound);
        Assert.NotNull(timescaleFound);
        Assert.Equal(expectedMatched, plainFound!.Matched);
        Assert.Equal(expectedMatched, plainFound.Relations.Count);
        if (expectedFirst is not null)
        {
            Assert.Equal(expectedFirst, plainFound.Relations.Single().Relation);
        }

        Assert.Equal(
            timescaleFound!.Relations.Select(r => (r.Relation, r.RelKind)).ToArray(),
            plainFound.Relations.Select(r => (r.Relation, r.RelKind)).ToArray());
        Assert.Equal(timescaleFound.Matched, plainFound.Matched);
    }

    [Fact]
    public async Task EveryRelationTheInventoryNames_CanBeAskedForByThatName_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #8817 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var dataSource = await SeededStoreAsync(scratch, ct);

        string[] named;
        using (var summary = JsonDocument.Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource)))
        {
            named = summary.RootElement.GetProperty("inventory").GetProperty("largest_unenumerated").EnumerateArray()
                .Select(r => r.GetProperty("relation").GetString()!).ToArray();
        }

        Assert.Contains(Backlog, named);
        foreach (var relation in named)
        {
            using var asked = JsonDocument.Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, object_name: relation));
            Assert.Equal("unenumerated_relation", asked.RootElement.GetProperty("view").GetString());
            Assert.Contains(asked.RootElement.GetProperty("relations").EnumerateArray(),
                r => string.Equals(r.GetProperty("relation").GetString(), relation, StringComparison.Ordinal));
        }
    }

    [Fact]
    public async Task ANameThatMatchesNothing_StillAnswersEmpty_AndSaysTheUnenumeratedRelationsWereChecked_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #8817 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var dataSource = await SeededStoreAsync(scratch, ct);

        /* The percent sign is a literal character, not a pattern: the name does not match the relation. */
        foreach (var name in new[] { "no_such_relation_anywhere", "zz%probe" })
        {
            using var none = JsonDocument.Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, object_name: name));
            Assert.Equal("empty", none.RootElement.GetProperty("status").GetString());
            Assert.Contains("no un-enumerated relation's name matches it either", none.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
        }

        /* An object_kind other than 'other' asked for a different kind: the reply does not claim a check it skipped. */
        using var otherKind = JsonDocument.Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(
            dataSource, object_kind: StoreSelfMetrics.TableObjectKind, object_name: "zz_unenumerated_probe"));
        Assert.Equal("empty", otherKind.RootElement.GetProperty("status").GetString());
        Assert.DoesNotContain("un-enumerated relation", otherKind.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);

        /* object_kind other is where the relation's bytes live, so the name is looked up there. */
        using var inOther = JsonDocument.Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(
            dataSource, object_kind: StoreSelfMetrics.OtherObjectKind, object_name: "zz_unenumerated_probe"));
        Assert.Equal("unenumerated_relation", inOther.RootElement.GetProperty("view").GetString());
    }

    /* #10086: the MCP response budget, as a literal so this file compiles at a commit that has no budget constant. */
    private const int BudgetBytes = 32768;

    private const string ManyPrefix = "zz_budget_probe_";

    private const int ManyRelations = 700;

    /* 700 empty tables whose names share a prefix: a short name matches all of them, each is about 80 bytes of answer, and every one is 0 bytes, so the answer's order is by name. */
    private static async Task<NpgsqlDataSource> StoreWithManyRelationsAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var dataSource = await SeededStoreAsync(scratch, ct);
        await using var connection = await dataSource.OpenConnectionAsync(ct);
        await using var many = new NpgsqlCommand(
            $"DO $$ BEGIN FOR i IN 1..{ManyRelations} LOOP EXECUTE format('CREATE TABLE collect.{ManyPrefix}%s (g integer)', lpad(i::text, 4, '0')); END LOOP; END $$", connection);
        await many.ExecuteNonQueryAsync(ct);
        return dataSource;
    }

    [Fact]
    public async Task AnUnenumeratedNameMatchingManyRelations_FitsTheResponseBudget_AndKeepsTheLeadingRows_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var dataSource = await StoreWithManyRelationsAsync(scratch, ct);

        var json = await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, object_name: ManyPrefix, limit: 1000);
        var bytes = Encoding.UTF8.GetByteCount(json);
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        var flag = root.TryGetProperty("budget_truncated", out var truncatedFlag) ? truncatedFlag.ToString() : "absent";
        Assert.True(bytes <= BudgetBytes,
            $"the {ManyPrefix} un-enumerated answer is {bytes:N0} bytes, over the {BudgetBytes:N0}-byte response budget, and its budget_truncated is {flag}");
        Assert.Equal("unenumerated_relation", root.GetProperty("view").GetString());
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(ManyRelations, root.GetProperty("relations_matched").GetInt32());

        /* The leading rows are kept: the names run from 0001 with no gap, and the counts say how many that is. */
        var kept = root.GetProperty("relations").EnumerateArray().Select(r => r.GetProperty("relation").GetString()).ToArray();
        Assert.InRange(kept.Length, 1, ManyRelations - 1);
        Assert.Equal(kept.Length, root.GetProperty("relations_returned").GetInt32());
        Assert.True(root.GetProperty("truncated").GetBoolean());
        for (var i = 0; i < kept.Length; i++)
        {
            Assert.Equal($"collect.{ManyPrefix}{i + 1:0000}", kept[i]);
        }

        var note = root.GetProperty("budget_note").GetString()!;
        Assert.Contains($"over the {BudgetBytes:N0}-byte response budget", note, StringComparison.Ordinal);
        Assert.Contains($"relations: {ManyRelations - kept.Length:N0} of {ManyRelations:N0} relations left out", note, StringComparison.Ordinal);
        Assert.Contains("ask for fewer with limit", note, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheUnenumeratedAnswer_IsWholeWithNoBudget_AndWhenTheMatchFits_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var dataSource = await StoreWithManyRelationsAsync(scratch, ct);

        /* The web reads with no budget: every relation, no budget field. It is over the budget, which is what the MCP answer is cut from. */
        var web = await DarlingMcpStoreMetricsTools.GetStoreMetrics(
            dataSource, days_back: 30, object_kind: null, object_name: ManyPrefix, limit: 1000, wal_hours_back: 24,
            table_activity: false, hours_back: 24, rank_by: null, as_of: null, summary_section: null, responseByteBudget: null, cancellationToken: ct);
        Assert.True(Encoding.UTF8.GetByteCount(web) > BudgetBytes, "the seeded match is not over the budget, so it proves nothing");
        using (var whole = JsonDocument.Parse(web))
        {
            Assert.Equal(ManyRelations, whole.RootElement.GetProperty("relations").GetArrayLength());
            Assert.Equal(ManyRelations, whole.RootElement.GetProperty("relations_returned").GetInt32());
            Assert.False(whole.RootElement.TryGetProperty("budget_truncated", out _));
            Assert.False(whole.RootElement.TryGetProperty("budget_note", out _));
        }

        /* A limit that fits is whole under the budget too, with the field written false and no note. */
        var small = await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, object_name: ManyPrefix, limit: 50);
        Assert.True(Encoding.UTF8.GetByteCount(small) <= BudgetBytes);
        using var smallDocument = JsonDocument.Parse(small);
        Assert.False(smallDocument.RootElement.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, smallDocument.RootElement.GetProperty("budget_note").ValueKind);
        Assert.Equal(50, smallDocument.RootElement.GetProperty("relations").GetArrayLength());
    }
}
