/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

public sealed partial class DarlingSpeedBudgetStateTests
{
    /// <summary>
    /// #11715: a settled store's Query Store reads answer from the interval table, because the service's own fill (<c>QueryStoreIntervalWide</c>, one apply per
    /// collected batch) wrote its coverage ledger. The seed wrote the table directly and left <c>query_store_interval_wide_coverage</c> empty, so
    /// <c>ResolveReadAsync</c> answered the raw tier for every read the harness times. After the seed's steps the busy server has a coverage row that starts at
    /// the window's first hour, and the gate answers the table tier for the 24 hour window. The 7 day window needs clause 3 of the gate too, which a mature
    /// store (a table kept 10 days, a coverage claim older than its floor) clears and a table that began with the window does not: its floor sits at the
    /// window's start, so neither raw's floor nor the start less the purge edge margin is above it. The seed gives the Query Store family
    /// <see cref="DarlingSpeedBudgetStore.QueryStoreExtraDays"/> more days and a coverage claim that old, and the server is not a young one for the gate.
    /// </summary>
    [Fact]
    public async Task TheSeed_FillsTheQueryStoreWideTableThroughTheService_SoTheGateAnswersTheTableTier_For24Hours_And7Days()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrWhiteSpace(BaseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string with TimescaleDB.");

        var priorLogging = await PriorLoggingAsync(BaseConnectionString!, ct);
        DarlingSeeded? seeded = null;
        try
        {
            var end = DateTime.UtcNow;
            seeded = await DarlingSpeedBudgetStore.SeedAsync(BaseConnectionString!, end, 0.01, new DarlingSpeedBudgetState(), ct);

            var busy = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);
            await using var connection = new NpgsqlConnection(seeded.ConnectionString);
            await connection.OpenAsync(ct);

            await using var coverage = new NpgsqlCommand(
                "SELECT count(*), min(filled_since), max(applied_through) FROM collect.query_store_interval_wide_coverage WHERE server_id = $1", connection);
            coverage.Parameters.AddWithValue(busy.ServerId);
            await using var reader = await coverage.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            var rows = reader.GetInt64(0);
            var filledSince = reader.IsDBNull(1) ? (DateTime?)null : reader.GetDateTime(1);
            await reader.CloseAsync();

            await using var floorCommand = new NpgsqlCommand(QueryStoreIntervalWide.PlainTableFloorSql, connection);
            floorCommand.Parameters.AddWithValue(busy.ServerId);
            var tableFloor = await floorCommand.ExecuteScalarAsync(ct) is DateTime floor ? floor : (DateTime?)null;

            var report = $"coverage rows {rows}, filled_since {filledSince:o}, table floor {tableFloor:o}, seed {seeded.StartUtc:o} to {seeded.EndUtc:o}";
            Assert.True(rows == 1, report);
            Assert.True(filledSince <= seeded.StartUtc.AddHours(1), report);

            /* The service fills the latest-snapshot table beside the wide one for every batch. A 24 hour regression read starts its cost baseline from it
               (RegressionSpans.CostFromLatest), and PlanRegressionDaily builds from it, so its claim is as old as the wide table's and nothing is left pending. */
            await using var latestCoverage = new NpgsqlCommand(
                $@"SELECT count(*), min(filled_since), max(applied_through),
                          (SELECT count(*) FROM collect.{QueryStoreIntervalLatest.TableName} WHERE server_id = $1),
                          (SELECT count(*) FROM collect.{QueryStoreIntervalLatest.PendingTableName} WHERE server_id = $1)
                   FROM collect.{QueryStoreIntervalLatest.CoverageTableName} WHERE server_id = $1", connection);
            latestCoverage.Parameters.AddWithValue(busy.ServerId);
            await using var latestReader = await latestCoverage.ExecuteReaderAsync(ct);
            await latestReader.ReadAsync(ct);
            var latestReport = $"latest coverage rows {latestReader.GetInt64(0)}, filled_since {(latestReader.IsDBNull(1) ? "-" : latestReader.GetDateTime(1).ToString("o"))}, "
                + $"applied_through {(latestReader.IsDBNull(2) ? "-" : latestReader.GetDateTime(2).ToString("o"))}, table rows {latestReader.GetInt64(3)}, pending {latestReader.GetInt64(4)}; wide filled_since {filledSince:o}";
            Assert.True(latestReader.GetInt64(0) == 1 && !latestReader.IsDBNull(1) && latestReader.GetDateTime(1) == filledSince, latestReport);
            Assert.True(latestReader.GetInt64(3) > 0 && latestReader.GetInt64(4) == 0, latestReport);
            await latestReader.CloseAsync();

            var windowEnd = seeded.EndUtc;
            foreach (var window in new[] { TimeSpan.FromHours(24), TimeSpan.FromDays(7) })
            {
                var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                    connection, busy.ServerId, windowEnd - window, windowEnd, null, QueryStoreIntervalWide.TopMinWindow,
                    120, NullLogger.Instance, QueryStoreIntervalWide.LegacyRows.Allow, ct);
                Assert.True(plan.UseTable, $"the {window.TotalHours} h window answers raw (decision failed {plan.DecisionFailed} {plan.DecisionFault}): {report}");
            }

            /* A mature server for clause 3: its floor is further from its coverage claim than a young server's, so the gate does not lower the floor to the
               whole table's, and the 7 day answer above is the mature store's own. */
            Assert.True(filledSince is DateTime f && tableFloor is DateTime h && !QueryStoreIntervalWide.IsYoungFloor(f, h), "the seeded server is a young one for the gate: " + report);
        }
        finally
        {
            if (seeded is not null)
            {
                await DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None);
            }

            await RestoreLoggingAsync(BaseConnectionString!, priorLogging);
        }
    }

    /// <summary>
    /// #11715: the Query Store reads the first-call budget times answer data on the seeded store. The harness resolves the history and plan tools' query id and
    /// database as ONE pair of query_store_stats that has a stored plan (the two columns resolved apart named a query of SeedDb001 in SeedDb000, which the
    /// store never held, so history, plan and plan XML answered nothing). And the week's cumulative counters are the week's own, whatever days come before it,
    /// so the 24 hour regression read still finds the regression the seeded rates make (the extra days once moved the week up their length, and the recent
    /// day's rate fell under twice the baseline's).
    /// </summary>
    [Fact]
    public async Task TheSeed_GivesTheQueryStoreToolsAQueryWithHistoryAndAPlan_AndThe24HourRegressionReadFindsRows()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrWhiteSpace(BaseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string with TimescaleDB.");

        var priorLogging = await PriorLoggingAsync(BaseConnectionString!, ct);
        DarlingSeeded? seeded = null;
        try
        {
            var end = DateTime.UtcNow;
            seeded = await DarlingSpeedBudgetStore.SeedAsync(BaseConnectionString!, end, 0.01, new DarlingSpeedBudgetState(), ct);
            var busy = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);

            var facts = new DarlingFirstCallBudgetHarness.StoreFacts(seeded.ConnectionString);
            await facts.LoadAsync(ct);
            var windowEnd = seeded.EndUtc;
            var windowStart = windowEnd.AddHours(-24);
            await using var connection = new NpgsqlConnection(seeded.ConnectionString);
            await connection.OpenAsync(ct);
            foreach (var name in new[] { "get_query_store_query_history", "analyze_query_store_plan", "get_query_store_plan_xml" })
            {
                var tool = new DarlingFirstCallBudgetHarness.ToolSpec(name, [
                    new DarlingFirstCallBudgetHarness.Param("database_name", "string", true, null, null),
                    new DarlingFirstCallBudgetHarness.Param("query_id", "integer", true, null, null)]);
                var (args, missing, _) = await DarlingFirstCallBudgetHarness.ResolveArgumentsAsync(tool, busy, windowEnd, facts, ct);
                Assert.Empty(missing);
                var database = args["database_name"]!.GetValue<string>();
                var queryId = args["query_id"]!.GetValue<long>();

                await using var history = new NpgsqlCommand(
                    "SELECT count(*), count(*) FILTER (WHERE EXISTS (SELECT 1 FROM collect.query_store_plan_map m JOIN collect.query_plan_dim d ON d.digest = m.digest "
                    + "WHERE m.server_id = s.server_id AND m.database_name = s.database_name AND m.plan_id = s.plan_id)) "
                    + "FROM collect.query_store_stats s WHERE s.server_id = $1 AND s.database_name = $2 AND s.query_id = $3 AND s.collection_time >= $4 AND s.collection_time <= $5", connection);
                history.Parameters.AddWithValue(busy.ServerId);
                history.Parameters.AddWithValue(database);
                history.Parameters.AddWithValue(queryId);
                history.Parameters.AddWithValue(windowStart);
                history.Parameters.AddWithValue(windowEnd);
                await using var reader = await history.ExecuteReaderAsync(ct);
                await reader.ReadAsync(ct);
                var rows = reader.GetInt64(0);
                var withPlan = reader.GetInt64(1);
                await reader.CloseAsync();
                Assert.True(rows > 0, $"{name}: query {queryId} of {database} has no history in the 24 hours before {windowEnd:o}");
                Assert.True(withPlan > 0, $"{name}: query {queryId} of {database} has no stored plan for its plan ids in that window");
            }

            await using var data = NpgsqlDataSource.Create(seeded.ConnectionString);
            var baselineStart = windowStart.AddDays(-DarlingQueryStoreRegressionReader.BaselineLookbackDays);
            var dataStart = await DarlingMcpWindowNotice.Probe(data, "query_store_stats", busy.ServerName, baselineStart, windowEnd, ct);
            var regressions = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
                data, busy.ServerId, windowStart, windowEnd, DatabaseFilter.All, 51, baselineStart, dataStart, ct);
            if (regressions.Rows.Count == 0)
            {
                var facts2 = new System.Collections.Generic.List<string>();
                foreach (var table in new[] { "query_store_stats", QueryStoreIntervalWide.TableName, QueryStoreIntervalLatest.TableName })
                {
                    var timeColumn = table == "query_store_stats" ? "collection_time" : "last_execution_time";
                    await using var probe = new NpgsqlCommand($"SELECT count(*), min({timeColumn}), max({timeColumn}) FROM collect.{table} WHERE server_id = $1", connection);
                    probe.Parameters.AddWithValue(busy.ServerId);
                    await using var probeReader = await probe.ExecuteReaderAsync(ct);
                    await probeReader.ReadAsync(ct);
                    facts2.Add($"{table}: {probeReader.GetInt64(0)} rows {(probeReader.IsDBNull(1) ? "-" : probeReader.GetDateTime(1).ToString("o"))} to {(probeReader.IsDBNull(2) ? "-" : probeReader.GetDateTime(2).ToString("o"))}");
                }

                var covered = await DarlingQueryStoreRegressionReader.GetTableCoverageAsync(data, busy.ServerId, windowStart, windowEnd, regressions.Spans!, DatabaseFilter.All, ct);
                facts2.Add($"coverage baseline {covered.HasBaseline} recent {covered.HasRecent}, spans {regressions.Spans}");
                var gapFloorDay = DateTime.SpecifyKind(seeded.StartUtc.AddDays(-DarlingSpeedBudgetStore.QueryStoreExtraDays).Date, DateTimeKind.Unspecified);
                await using var gap = new NpgsqlCommand(QueryStoreIntervalWide.MaxCollectionGapSql, connection);
                gap.Parameters.AddWithValue(busy.ServerId);
                gap.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, gapFloorDay);
                gap.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, gapFloorDay.AddDays(QueryStoreIntervalWide.GapCacheWindowDays));
                facts2.Add($"largest query_store log gap in the three days from {gapFloorDay:o}: {await gap.ExecuteScalarAsync(ct)} s");
                Assert.Fail($"the 24 hour regression read ({regressions.Source}) finds no query on the seeded store: " + string.Join("; ", facts2));
            }
        }
        finally
        {
            if (seeded is not null)
            {
                await DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None);
            }

            await RestoreLoggingAsync(BaseConnectionString!, priorLogging);
        }
    }

    /// <summary>
    /// #11715: a settled store holds <see cref="TimescaleSupport.RawRetentionSpan"/> of raw query_stats, procedure_stats and query_store_stats, because the service
    /// drops the older chunks (<c>DarlingWorker.TriggerRawPurgeCoreAsync</c>) once the rollups cover them. The seed kept its whole week and the Query Store's extra days
    /// in raw, so the Query Store wide table's gate (clause 3 of <c>QueryStoreIntervalWide.UseTable</c>: raw's floor above the table's floor, or the window start less
    /// the purge margin at or above it) found the two floors equal and answered raw for the 24 hour and the 7 day regression reads, a store shape the field never has.
    /// After the seed's raw retention step each raw table's oldest row is no older than the span plus one chunk, the wide table still reaches back past the
    /// 7 day window, and both regression reads answer from the interval table.
    /// </summary>
    [Fact]
    public async Task TheSeed_LeavesTheRawTablesAtTheRetentionSpan_AndTheWideTableDeeper_SoTheRegressionReadsAnswerTheTable()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrWhiteSpace(BaseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string with TimescaleDB.");

        var priorLogging = await PriorLoggingAsync(BaseConnectionString!, ct);
        DarlingSeeded? seeded = null;
        try
        {
            var end = DateTime.UtcNow;
            var state = new DarlingSpeedBudgetState();
            seeded = await DarlingSpeedBudgetStore.SeedAsync(BaseConnectionString!, end, 0.01, state, ct);
            var busy = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);
            await using var connection = new NpgsqlConnection(seeded.ConnectionString);
            await connection.OpenAsync(ct);

            var report = await RetentionReportAsync(connection, ct);
            var reportPath = Environment.GetEnvironmentVariable("PM_RETENTION_REPORT");
            if (!string.IsNullOrEmpty(reportPath))
            {
                var timings = string.Concat(state.Timings.Select(t => string.Create(CultureInfo.InvariantCulture, $"step {t.Key}: {t.Value.TotalSeconds:0.0} s\n")));
                await System.IO.File.WriteAllTextAsync(reportPath, report + timings, ct);
            }

            /* One chunk of the three raw tables is a day (their chunk interval), and the purge keeps a chunk until its end is past the span. */
            var oldestAllowed = seeded.EndUtc - TimescaleSupport.RawRetentionSpan - TimeSpan.FromDays(1);
            foreach (var table in TimescaleSupport.RolledRawTables)
            {
                await using var oldest = new NpgsqlCommand($"SELECT min(collection_time) FROM collect.{table}", connection);
                var min = await oldest.ExecuteScalarAsync(ct) as DateTime?;
                Assert.True(min is DateTime m && m >= oldestAllowed, $"{table} holds rows from {min:o}, older than the retention span plus a chunk ({oldestAllowed:o}).\n{report}");
            }

            await using var wideFloor = new NpgsqlCommand(QueryStoreIntervalWide.PlainTableFloorSql, connection);
            wideFloor.Parameters.AddWithValue(busy.ServerId);
            var tableFloor = await wideFloor.ExecuteScalarAsync(ct) as DateTime?;
            var windowEnd = seeded.EndUtc;
            Assert.True(tableFloor is DateTime floor && floor < windowEnd.AddDays(-7), $"the wide table's floor {tableFloor:o} does not reach past the 7 day window.\n{report}");

            await using var data = NpgsqlDataSource.Create(seeded.ConnectionString);
            foreach (var hours in new[] { 24, 168 })
            {
                var windowStart = windowEnd.AddHours(-hours);
                var baselineStart = windowStart.AddDays(-DarlingQueryStoreRegressionReader.BaselineLookbackDays);
                var dataStart = await DarlingMcpWindowNotice.Probe(data, "query_store_stats", busy.ServerName, baselineStart, windowEnd, ct);
                var read = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
                    data, busy.ServerId, windowStart, windowEnd, DatabaseFilter.All, 51, baselineStart, dataStart, ct);
                Assert.True(read.Source == ReadScope.SourceIntervalTable, $"the {hours} h regression read answered from {read.Source}.\n{report}");
            }
        }
        finally
        {
            if (seeded is not null)
            {
                await DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None);
            }

            await RestoreLoggingAsync(BaseConnectionString!, priorLogging);
        }
    }

    /// <summary>The raw tables' oldest row, and for every hypertable with a retention job its schedule flag, horizon, chunk count and oldest chunk, so a failure names what the store held.</summary>
    private static async Task<string> RetentionReportAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var lines = new System.Text.StringBuilder();
        foreach (var table in TimescaleSupport.RolledRawTables)
        {
            await using var oldest = new NpgsqlCommand($"SELECT min(collection_time), count(*) FROM collect.{table}", connection);
            await using var reader = await oldest.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            lines.Append(CultureInfo.InvariantCulture, $"raw {table}: oldest {(reader.IsDBNull(0) ? "none" : reader.GetDateTime(0).ToString("o", CultureInfo.InvariantCulture))}, rows {reader.GetInt64(1)}\n");
        }

        await using (var latest = new NpgsqlCommand(
            $@"SELECT count(*), min(first_execution_time), max(first_execution_time), (SELECT min(filled_since) FROM collect.{QueryStoreIntervalLatest.CoverageTableName}) FROM collect.{QueryStoreIntervalLatest.TableName}", connection))
        await using (var latestReader = await latest.ExecuteReaderAsync(ct))
        {
            await latestReader.ReadAsync(ct);
            lines.Append(CultureInfo.InvariantCulture,
                $"latest table: rows {latestReader.GetInt64(0)}, first_execution_time {(latestReader.IsDBNull(1) ? "none" : latestReader.GetDateTime(1).ToString("o", CultureInfo.InvariantCulture))} to {(latestReader.IsDBNull(2) ? "none" : latestReader.GetDateTime(2).ToString("o", CultureInfo.InvariantCulture))}, coverage filled_since {(latestReader.IsDBNull(3) ? "none" : latestReader.GetDateTime(3).ToString("o", CultureInfo.InvariantCulture))}\n");
        }

        await using var jobs = new NpgsqlCommand(
            @"SELECT j.hypertable_name, j.scheduled, j.config->>'drop_after', j.config->>'darling_armed',
                     (SELECT count(*) FROM timescaledb_information.chunks c WHERE c.hypertable_schema = j.hypertable_schema AND c.hypertable_name = j.hypertable_name),
                     (SELECT min(c.range_start) FROM timescaledb_information.chunks c WHERE c.hypertable_schema = j.hypertable_schema AND c.hypertable_name = j.hypertable_name)
              FROM timescaledb_information.jobs j
              WHERE j.proc_name = 'policy_retention' AND j.hypertable_schema = 'collect'
              ORDER BY j.hypertable_name", connection);
        await using var jobReader = await jobs.ExecuteReaderAsync(ct);
        while (await jobReader.ReadAsync(ct))
        {
            lines.Append(CultureInfo.InvariantCulture,
                $"retention {jobReader.GetString(0)}: scheduled {jobReader.GetBoolean(1)}, drop_after {(jobReader.IsDBNull(2) ? "-" : jobReader.GetString(2))}, armed {(jobReader.IsDBNull(3) ? "-" : jobReader.GetString(3))}, chunks {jobReader.GetInt64(4)}, oldest chunk {(jobReader.IsDBNull(5) ? "none" : jobReader.GetDateTime(5).ToString("o", CultureInfo.InvariantCulture))}\n");
        }

        return lines.ToString();
    }
}
