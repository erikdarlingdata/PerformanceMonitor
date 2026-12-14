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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10112: the job-history read takes each server's newest runs and cuts the fleet's page on the key columns alone, then reads the names,
/// the status text and the message for the page's rows. These tests hold the rows to a statement that carries every column through the
/// per-server read and the cut (its text is kept here), in every column and in order, and hold the per-server read to the key columns.
/// </summary>
[Collection("live-postgres")]
public sealed class JobHistoryPageKeysLiveTests
{
    private const int ServerA = -1_011_201;
    private const int ServerB = -1_011_202;
    private const int ServerNoOffset = -1_011_203;
    private const int ServerQuiet = -1_011_204;
    private const int ServerUnregistered = -1_011_205;

    /// <summary>The offset the store holds for each server, in minutes: what the statement moves a run's local time by.</summary>
    private static readonly Dictionary<int, int> StoredOffsets = new()
    {
        [ServerA] = -300,
        [ServerB] = 60,
        [ServerNoOffset] = 0,
        [ServerQuiet] = 0,
        [ServerUnregistered] = 120,
    };

    private static readonly string[] WideColumns = ["message", "job_name", "step_name", "category_name", "run_status_desc", "server_name"];

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed record Row(string Key, string Text, string? Message);

    /// <summary>
    /// Every pair of the read's settings, on a hypertable with its older chunks compressed and on a plain table: window (1 hour, 24 hours,
    /// 30 days), statement shape (single read or narrow first, each with and without the daily summary), scope (fleet, one busy server, one
    /// quiet server), filter (none, Category, Status), the per-server share on and off, and a cap the window fills and one it does not.
    /// The store holds runs that share a sort key, runs that share every key column (identical twins, and copies that differ in the
    /// message or the status), runs with no instance id and runs with a NULL message. Each cell's rows equal the kept statement's rows, in
    /// every column and in order (runs the statement's own ORDER BY ties are compared as a set), no page holds more of a seeded copy than the store does, and every copy and a NULL message are on some cell's page.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ThePagesRows_AreTheRowsOfTheReadThatCarriesEveryColumn(bool hypertable)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the #10112 job-history live tests (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PrepareAsync(connection, scratch.ConnectionString, hypertable, ct);

        var now = LiveClock.Now();
        var windows = new[] { TimeSpan.FromHours(1), TimeSpan.FromHours(24), TimeSpan.FromDays(30) };
        var shapes = new[] { (Narrow: false, Rollup: false), (Narrow: true, Rollup: false), (Narrow: false, Rollup: true), (Narrow: true, Rollup: true) };
        var scopes = new int?[] { null, ServerA, ServerQuiet };
        var filters = new (string Name, string? Category, int? Status)[] { ("none", null, null), ("category", "ETL", null), ("status", null, 0) };
        var cells = 0;
        var copies = new (string Message, int Held)[]
        {
            ("dup-a", 1), ("dup-b", 1), ("twin", 2), ("copy-1", 1), ("copy-2", 1), ("copy-failed", 1), ("copy-ok", 1),
            ("null-instance", 1), ("null-dup-a", 1), ("null-dup-b", 1),
        };
        var cellsHolding = copies.ToDictionary(c => c.Message, _ => 0);
        var cellsWithNullMessage = 0;

        /* #10711: the cross is 432 independent read-only comparisons, each on a connection of its own, four at a time. Run one after another
           they took 49 s on the hypertable. Every cell keeps its own label and assertions, and the counters are summed under a lock. */
        var gate = new SemaphoreSlim(4);
        var tally = new object();
        var groups = new List<Task>();
        foreach (var window in windows)
        {
            var sinceUtc = DateTime.SpecifyKind(now - window, DateTimeKind.Utc);
            foreach (var (narrow, rollup) in shapes)
            {
                groups.Add(Task.Run(async () =>
                {
                    await gate.WaitAsync(ct);
                    try
                    {
                        await using var own = new NpgsqlConnection(scratch.ConnectionString);
                        await own.OpenAsync(ct);
                        foreach (var scope in scopes)
                        {
                            foreach (var (filterName, category, status) in filters)
                            {
                                foreach (var share in new[] { false, true })
                                {
                                    foreach (var limit in new[] { 40, 700 })
                                    {
                                        var filter = new JobHistoryFilter(Category: category, RunStatus: status, ShareCapPerServer: share);
                                        var label = $"hypertable={hypertable} window={window} narrow={narrow} rollup={rollup} scope={scope} filter={filterName} share={share} limit={limit}";
                                        var rows = await CompareAsync(own, sinceUtc, scope, limit, filter, narrow, rollup, label, ct);

                                        /* The seeded copies on this page: never more of one than the store holds, and the cells that hold one whole are counted. */
                                        lock (tally)
                                        {
                                            cells++;
                                            foreach (var (message, held) in copies)
                                            {
                                                var onPage = rows.Count(r => r.Message == message);
                                                Assert.True(onPage <= held, $"{label}: {onPage} rows carry the message '{message}', the store holds {held}");
                                                if (onPage == held)
                                                {
                                                    cellsHolding[message]++;
                                                }
                                            }

                                            if (rows.Any(r => r.Message is null))
                                            {
                                                cellsWithNullMessage++;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    finally
                    {
                        gate.Release();
                    }
                }, ct));
            }
        }

        await Task.WhenAll(groups);

        /* The filters the cross above leaves out, on the single read: a job name, a minimum duration, and a window that ended in the past. */
        var monthAgo = DateTime.SpecifyKind(now.AddDays(-30), DateTimeKind.Utc);
        foreach (var share in new[] { false, true })
        {
            await CompareAsync(connection, monthAgo, null, 700, new JobHistoryFilter(JobName: "JOB 0", ShareCapPerServer: share), false, false, $"job name share={share}", ct);
            await CompareAsync(connection, monthAgo, null, 700, new JobHistoryFilter(MinDurationSeconds: 150, ShareCapPerServer: share), false, false, $"minimum duration share={share}", ct);
            await CompareAsync(connection, monthAgo, null, 700, new JobHistoryFilter(UntilUtc: now.AddDays(-3), ShareCapPerServer: share), false, false, $"ended in the past share={share}", ct);
            await CompareAsync(connection, monthAgo, ServerQuiet, 700, new JobHistoryFilter(UntilUtc: now.AddDays(-3), ShareCapPerServer: share), false, true, $"ended in the past, quiet server share={share}", ct);
            cells += 4;
        }

        Assert.Equal(440, cells);

        /* The comparison ran over every seeded copy and over NULL messages: each is on the page, whole, in some of the cells. */
        foreach (var (message, _) in copies)
        {
            Assert.True(cellsHolding[message] > 0, $"no cell's page holds the seeded copy '{message}'");
        }

        Assert.True(cellsWithNullMessage > 0, "no cell's page holds a run with a NULL message");
    }

    /// <summary>
    /// The per-server read and the cut carry the key columns only. The share cut reads <c>top_by_server</c> twice, so the planner holds it
    /// as a CTE: neither that CTE nor any scan of it outputs the message or another wide text column.
    /// RED when the per-server read carries every column: the CTE outputs the message and the names.
    /// </summary>
    [Fact]
    public async Task ThePerServerReadAndTheCut_CarryNoWideColumn()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the #10112 job-history live tests (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PrepareAsync(connection, scratch.ConnectionString, hypertable: true, ct);

        var sinceUtc = DateTime.SpecifyKind(LiveClock.Now().AddHours(-24), DateTimeKind.Utc);
        var filter = new JobHistoryFilter(ShareCapPerServer: true);
        await using var command = new NpgsqlCommand("EXPLAIN (VERBOSE, COSTS OFF, FORMAT JSON) " + DarlingJobHistoryReader.BuildJobHistorySql(false, filter), connection);
        Bind(command, sinceUtc, null, 2000, filter);
        var json = Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;

        using var plan = JsonDocument.Parse(json);
        var outputs = new List<string>();
        var nodes = 0;
        Collect(plan.RootElement, outputs, ref nodes);

        Assert.True(nodes > 0, "the plan holds no top_by_server CTE and no scan of one");
        var wide = outputs.Where(o => WideColumns.Any(w => o.Contains(w, StringComparison.Ordinal))).Distinct(StringComparer.Ordinal).ToList();
        Assert.True(wide.Count == 0, $"the per-server read carries {wide.Count} wide column(s) into the cut: {string.Join(", ", wide)}");
    }

    private static void Collect(JsonElement element, List<string> outputs, ref int nodes)
    {
        if (element.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in element.EnumerateArray())
            {
                Collect(item, outputs, ref nodes);
            }

            return;
        }

        if (element.ValueKind != JsonValueKind.Object)
        {
            return;
        }

        var isCte = element.TryGetProperty("Subplan Name", out var subplan) && subplan.GetString() == "CTE top_by_server";
        var isScan = element.TryGetProperty("CTE Name", out var cte) && cte.GetString() == "top_by_server";
        if ((isCte || isScan) && element.TryGetProperty("Output", out var output))
        {
            nodes++;
            outputs.AddRange(output.EnumerateArray().Select(o => o.GetString() ?? string.Empty));
        }

        foreach (var property in element.EnumerateObject())
        {
            if (property.Value.ValueKind is JsonValueKind.Array or JsonValueKind.Object)
            {
                Collect(property.Value, outputs, ref nodes);
            }
        }
    }

    private static async Task<List<Row>> CompareAsync(
        NpgsqlConnection connection, DateTime sinceUtc, int? serverId, int limit, JobHistoryFilter filter, bool narrow, bool rollup, string label,
        CancellationToken ct)
    {
        var kept = await ReadAsync(connection, DevJobHistorySql(serverId.HasValue, filter, narrow, rollup), sinceUtc, serverId, limit, filter, ct);
        var shipped = await ReadAsync(connection, DarlingJobHistoryReader.BuildJobHistorySql(serverId.HasValue, filter, narrow, rollup), sinceUtc, serverId, limit, filter, ct);

        Assert.True(kept.Count > 0, $"{label}: the kept statement returns no rows, so the cell proves nothing");
        Assert.True(kept.Select(r => r.Key).SequenceEqual(shipped.Select(r => r.Key), StringComparer.Ordinal),
            $"{label}: the order differs, kept {kept.Count} rows, shipped {shipped.Count} rows, first difference at {FirstDifference(kept.ConvertAll(r => r.Key), shipped.ConvertAll(r => r.Key))}");

        var keptRows = Canonical(kept);
        var shippedRows = Canonical(shipped);
        Assert.True(keptRows.SequenceEqual(shippedRows, StringComparer.Ordinal),
            $"{label}: the rows differ, kept {kept.Count} rows, shipped {shipped.Count} rows, first difference at {FirstDifference(keptRows, shippedRows)}");
        return shipped;
    }

    /// <summary>The rows as text, with each run of rows the statement's ORDER BY ties (same UTC run time and instance id) put in text order.</summary>
    private static List<string> Canonical(List<Row> rows)
    {
        var result = new List<string>(rows.Count);
        var start = 0;
        while (start < rows.Count)
        {
            var end = start;
            while (end < rows.Count && string.Equals(rows[end].Key, rows[start].Key, StringComparison.Ordinal))
            {
                end++;
            }

            result.AddRange(rows.GetRange(start, end - start).Select(r => r.Text).OrderBy(t => t, StringComparer.Ordinal));
            start = end;
        }

        return result;
    }

    private static string FirstDifference(List<string> a, List<string> b)
    {
        for (var i = 0; i < Math.Max(a.Count, b.Count); i++)
        {
            var left = i < a.Count ? a[i] : "<none>";
            var right = i < b.Count ? b[i] : "<none>";
            if (!string.Equals(left, right, StringComparison.Ordinal))
            {
                return $"row {i}: {left} vs {right}";
            }
        }

        return "none";
    }

    private static void Bind(NpgsqlCommand command, DateTime sinceUtc, int? serverId, int limit, JobHistoryFilter filter)
    {
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingMcpTestData.Naive(sinceUtc) });
        if (serverId is { } id)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = id });
        }

        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(sinceUtc) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        foreach (var p in filter.Parameters())
        {
            command.Parameters.Add(p);
        }
    }

    private static async Task<List<Row>> ReadAsync(
        NpgsqlConnection connection, string sql, DateTime sinceUtc, int? serverId, int limit, JobHistoryFilter filter, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.CommandTimeout = 120;
        Bind(command, sinceUtc, serverId, limit, filter);

        var rows = new List<Row>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var text = new StringBuilder();
            for (var i = 0; i < reader.FieldCount; i++)
            {
                text.Append('|').Append(reader.IsDBNull(i) ? "<null>" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture));
            }

            /* Columns 0, 2 and 11 are server_id, instance_id and the run's local time: the statement orders by the local time less the
               server's stored offset, then by the instance id. */
            var approxUtc = reader.GetDateTime(11).AddMinutes(-StoredOffsets[reader.GetInt32(0)]);
            var key = approxUtc.ToString("O", CultureInfo.InvariantCulture) + "#" + (reader.IsDBNull(2) ? "<null>" : reader.GetInt64(2).ToString(CultureInfo.InvariantCulture));
            rows.Add(new Row(key, text.ToString(), reader.IsDBNull(14) ? null : reader.GetString(14)));
        }

        return rows;
    }

    private static async Task PrepareAsync(NpgsqlConnection connection, string connectionString, bool hypertable, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        var timescale = hypertable && await LiveTimescaleProbe.TryEnableAsync(connectionString, ct);
        if (timescale)
        {
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await using var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection);
            await stop.ExecuteNonQueryAsync(ct);
        }

        await SeedAsync(connection, ct);

        if (timescale)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "ALTER TABLE collect.job_history SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id', timescaledb.compress_orderby = 'collection_time');",
                Array.Empty<object?>());
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "SELECT count(*) FROM (SELECT compress_chunk(ch, if_not_compressed => true) FROM show_chunks('collect.job_history', older_than => interval '2 days') AS ch) AS x;",
                Array.Empty<object?>());
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE job_history;", Array.Empty<object?>());
    }

    /// <summary>
    /// The store, relative to its own clock. Four servers run a job every 5 minutes for 32 days and a quiet one every 3 hours; each run is
    /// an outcome row and a step row at the same run time. A's clock is 5 hours behind UTC, B's an hour ahead, one server has no offset
    /// row and a clock 10 hours ahead, and one has an offset row and no registry row, so its name comes from its own rows. A third of the
    /// runs have no category, a seventh failed, a fifth have a NULL message and one in eleven a long one. Server A's newest runs are the
    /// copies: two runs that share a run time and an instance id, two identical rows, two rows that share every key column and differ in
    /// the message, and two that differ in the status. Server B's newest runs have no instance id, two of them at the same run time.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        /* The store's clock is the test clock the reads' windows are cut from, not the database's now(): with the clock pinned ahead of
           the real one (the late-hour pass) rows seeded at now() sit before a one-hour window and its cells return nothing. */
        var clock = "timestamp '" + LiveClock.Now().ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";
        foreach (var id in new[] { ServerA, ServerB, ServerNoOffset, ServerQuiet })
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, id, "darling-10112-" + (-id).ToString(CultureInfo.InvariantCulture), ct);
        }

        foreach (var id in new[] { ServerA, ServerB, ServerQuiet, ServerUnregistered })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                $@"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes)
                  VALUES ($1, {clock}, $2, $3, $4)",
                10_112_000_000L + (-id), id, "srv" + (-id).ToString(CultureInfo.InvariantCulture), StoredOffsets[id]);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, $@"
INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id, job_id, job_name, job_enabled, category_name,
                         step_id, step_name, run_status, run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
SELECT
    10112000000 + row_number() OVER (),
    r.run_utc + interval '5 minutes',
    r.server_id, 'srv' || (-r.server_id), r.instance_base + r.k * 2 + st.step_id,
    'job_' || (r.k % 4), 'Job ' || (r.k % 4), r.k % 9 <> 0,
    CASE r.k % 3 WHEN 0 THEN 'ETL' WHEN 1 THEN NULL ELSE 'Maintenance' END,
    st.step_id, CASE st.step_id WHEN 0 THEN '(Job outcome)' ELSE 'step one' END,
    CASE WHEN r.k % 7 = 0 THEN 0 ELSE 1 END, CASE WHEN r.k % 7 = 0 THEN 'Failed' ELSE 'Succeeded' END,
    r.run_utc + make_interval(mins => r.clock_minutes), 10 + r.k % 200, r.k % 2,
    CASE WHEN r.k % 5 = 0 THEN NULL WHEN r.k % 11 = 0 THEN repeat('long message ' || r.k || ' ', 300) ELSE 'message ' || r.k || ' step ' || st.step_id END
FROM (
    SELECT s.server_id, s.clock_minutes, s.instance_base, g.k,
           {clock} - make_interval(mins => g.k * s.step) - interval '30 seconds' AS run_utc
    FROM (VALUES
        (-1011201, -300, 5,   1000000000::bigint),
        (-1011202,   60, 5,   2000000000::bigint),
        (-1011203,  600, 5,   3000000000::bigint),
        (-1011204,    0, 180, 4000000000::bigint),
        (-1011205,  120, 5,   5000000000::bigint)
    ) AS s(server_id, clock_minutes, step, instance_base)
    CROSS JOIN LATERAL generate_series(0, 32 * 24 * 60 / s.step) AS g(k)
    /* #10711: the 5-minute servers keep every run of their newest 2 days (the 1-hour and 24-hour windows, and the chunks the store leaves
       uncompressed) and 2 runs in 13 of the older days (the 30-day window and the compressed chunks). 13 shares no factor with the
       k % 2, 3, 4, 5, 7, 9 and 11 columns below, so the older runs still hold every category, status, NULL message and long message. */
    WHERE s.step > 5 OR g.k * s.step <= 2 * 24 * 60 OR g.k % 13 < 2
) AS r
CROSS JOIN (VALUES (0), (1)) AS st(step_id);

INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id, job_id, job_name, job_enabled, category_name,
                         step_id, step_name, run_status, run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
SELECT
    c.id, {clock} + interval '5 minutes', c.server_id, 'srv' || (-c.server_id), c.instance_id,
    'job_0', 'Job 0', true, 'ETL', 0, '(Job outcome)', c.run_status, CASE c.run_status WHEN 0 THEN 'Failed' ELSE 'Succeeded' END,
    {clock} - make_interval(secs => c.seconds_ago) + make_interval(mins => c.clock_minutes), 20, 0, c.message
FROM (VALUES
    (10112900001, -1011201, -300, 7000000001::bigint, 5, 1, 'dup-a'),
    (10112900002, -1011201, -300, 7000000001::bigint, 5, 1, 'dup-b'),
    (10112900003, -1011201, -300, 7000000002::bigint, 6, 1, 'twin'),
    (10112900003, -1011201, -300, 7000000002::bigint, 6, 1, 'twin'),
    (10112900004, -1011201, -300, 7000000003::bigint, 7, 1, 'copy-1'),
    (10112900004, -1011201, -300, 7000000003::bigint, 7, 1, 'copy-2'),
    (10112900005, -1011201, -300, 7000000004::bigint, 8, 0, 'copy-failed'),
    (10112900005, -1011201, -300, 7000000004::bigint, 8, 1, 'copy-ok'),
    (10112900006, -1011202,   60, NULL::bigint,       9, 1, 'null-instance'),
    (10112900007, -1011202,   60, NULL::bigint,      10, 1, 'null-dup-a'),
    (10112900008, -1011202,   60, NULL::bigint,      10, 1, 'null-dup-b')
) AS c(id, server_id, clock_minutes, instance_id, seconds_ago, run_status, message);", Array.Empty<object?>());
    }

    private static string DevJobHistorySql(bool scopedToServer, JobHistoryFilter? filter = null, bool narrowFirst = false, bool rollup = false, bool jobStatsOnly = false)
    {
        var serverFilter = scopedToServer ? "AND   jh.server_id = $2" : string.Empty;
        var floorParam = scopedToServer ? "$3" : "$2";
        var limitParam = scopedToServer ? "$4" : "$3";
        var firstFilterParam = scopedToServer ? 5 : 4;
        var allowedServerSql = string.Empty;
        if (filter?.AllowedServerIds is not null)
        {
            // Reserve the grant's slot before the optional job filters.
            allowedServerSql = $"AND   jh.server_id = ANY(${firstFilterParam++})";
        }

        var filterSql = filter?.Clauses(firstFilterParam) ?? string.Empty;
        var statsUntilSql = filter?.StatsClause(firstFilterParam) ?? string.Empty;
        var baseCutSql = filter is null ? new JobHistoryFilter().BaseCutSql(limitParam) : filter.BaseCutSql(limitParam);
        /* #9110: where the narrow read is proven to hold the whole window's cut, that cut IS the answer, so base takes it as it stands
           and the cut over top_by_server (a second sort of the same rows) is never run. */
        if (narrowFirst)
        {
            baseCutSql = $@"    SELECT * FROM narrow_cut WHERE (SELECT ok FROM narrow_proof)
    UNION ALL
    SELECT * FROM (
{baseCutSql}
    ) AS full_cut WHERE NOT (SELECT ok FROM narrow_proof)";
        }

        var latestOffsetSql = DarlingJobHistoryReader.LatestOffsetSql("a.server_id");
        var offsetKnownSql = narrowFirst ? ", svr.utc_offset_minutes IS NOT NULL AS offset_known" : string.Empty;
        var topByServerSql = narrowFirst ? DevNarrowFirstTopByServerSql(floorParam, limitParam, filterSql, filter ?? new JobHistoryFilter()) : $@"top_by_server AS (
    SELECT
        so.server_id,
        COALESCE(so.display_name, top.server_name) AS server_name,
        top.instance_id,
        top.job_id,
        top.job_name,
        top.job_enabled,
        top.category_name,
        top.step_id,
        top.step_name,
        top.run_status,
        top.run_status_desc,
        top.run_datetime AS run_datetime_local,
        top.run_datetime - make_interval(mins => so.offset_minutes) AS approx_run_utc,
        top.run_duration_seconds,
        top.retries_attempted,
        top.message
    FROM server_offsets AS so
    CROSS JOIN LATERAL (
        SELECT
            jh.server_name,
            jh.instance_id,
            jh.job_id,
            jh.job_name,
            jh.job_enabled,
            jh.category_name,
            jh.step_id,
            jh.step_name,
            jh.run_status,
            jh.run_status_desc,
            jh.run_datetime,
            jh.run_duration_seconds,
            jh.retries_attempted,
            jh.message
        FROM job_history AS jh
        WHERE jh.server_id = so.server_id
        AND   jh.collection_time >= {floorParam}
        AND   jh.run_datetime >= $1 + make_interval(mins => so.offset_minutes) - interval '1 hour'{filterSql}
        ORDER BY jh.run_datetime DESC, jh.instance_id DESC
        LIMIT {limitParam}
    ) AS top
),";


        /* #9110: with the summary, job_stats reads whole days from it and only the rest from job_history. */
        var jobStatsSql = rollup
            ? DarlingJobHistoryReader.BuildRollupJobStatsSql(floorParam, statsUntilSql, filter?.StatsUntilParam(firstFilterParam))
            : $@"job_stats AS (
    SELECT
        so.server_id,
        js.job_id,
        js.avg_success_duration,
        js.last_success_run_local
    FROM (SELECT server_id, array_agg(DISTINCT job_id) AS job_ids FROM base GROUP BY server_id) AS b
    JOIN server_offsets AS so ON so.server_id = b.server_id
    CROSS JOIN LATERAL (
        SELECT
            jh.job_id,
            AVG(jh.run_duration_seconds) AS avg_success_duration,
            MAX(jh.run_datetime) AS last_success_run_local
        FROM job_history AS jh
        WHERE jh.server_id = b.server_id
        AND   jh.job_id = ANY (b.job_ids)
        AND   jh.step_id = 0
        AND   jh.run_status = 1
        AND   jh.collection_time >= {floorParam}
        AND   jh.run_datetime > $1 + make_interval(mins => so.offset_minutes){statsUntilSql}
        GROUP BY jh.job_id
    ) AS js
)";


        var withSql = $@"
WITH active_servers AS (
    SELECT DISTINCT jh.server_id
    FROM job_history AS jh
    WHERE jh.collection_time >= {floorParam}
    {serverFilter}
    {allowedServerSql}
),
server_offsets AS (
    SELECT
        a.server_id,
        reg.display_name,
        COALESCE(svr.utc_offset_minutes, 0) AS offset_minutes{offsetKnownSql}
    FROM active_servers AS a
    LEFT JOIN LATERAL ({latestOffsetSql}) AS svr ON true
    LEFT JOIN servers AS reg ON reg.server_id = a.server_id
),
{topByServerSql}
base AS (
{baseCutSql}
),
{jobStatsSql}
";

        /* #9110: a test reads the CTE's own output, to compare the average and the last success of the two statements digit for digit
           (the row type carries no average). Same statement and parameters; only the final SELECT differs. */
        if (jobStatsOnly)
        {
            return withSql + "SELECT server_id, job_id, avg_success_duration::text, last_success_run_local FROM job_stats ORDER BY server_id, job_id";
        }

        return withSql + @"SELECT
    base.server_id,
    base.server_name,
    base.instance_id,
    base.job_id,
    base.job_name,
    base.job_enabled,
    base.category_name,
    base.step_id,
    base.step_name,
    base.run_status,
    base.run_status_desc,
    base.run_datetime_local,
    base.run_duration_seconds,
    base.retries_attempted,
    base.message,
    job_stats.last_success_run_local,
    CASE
        WHEN base.step_id = 0
        AND  job_stats.avg_success_duration IS NOT NULL
        AND  job_stats.avg_success_duration > 0
        AND  base.run_duration_seconds > job_stats.avg_success_duration * 2
        AND  base.run_duration_seconds > 60
        THEN true
        ELSE false
    END AS is_long_running
FROM base
LEFT JOIN job_stats
    ON  job_stats.server_id = base.server_id
    AND job_stats.job_id = base.job_id
ORDER BY base.approx_run_utc DESC, base.instance_id DESC";
    }

    private static string DevNarrowFirstTopByServerSql(string floorParam, string limitParam, string filterSql, JobHistoryFilter cutFilter)
    {
        const string columns = @"
            jh.server_name,
            jh.instance_id,
            jh.job_id,
            jh.job_name,
            jh.job_enabled,
            jh.category_name,
            jh.step_id,
            jh.step_name,
            jh.run_status,
            jh.run_status_desc,
            jh.run_datetime,
            jh.run_duration_seconds,
            jh.retries_attempted,
            jh.message";
        var narrowStartSql = $"now() AT TIME ZONE 'UTC' - interval '{(int)DarlingJobHistoryReader.NarrowReadSpan.TotalHours} hours'";

        /* #9110: with the per-server share the fleet cut also guarantees every server its first share of rows (CEIL(limit / servers)), so the
           proof adds: every server with rows in the window has a row in the narrow read (the server count, and so the share, is the
           same), and each server's share-th newest narrow row is later than anything it collected before the narrow window. */
        var shareProofSql = cutFilter.ShareCapPerServer
            ? $@"
        AND (SELECT count(*) FROM server_offsets) = (SELECT count(DISTINCT server_id) FROM narrow_top)
        AND NOT EXISTS (
            SELECT 1
            FROM server_offsets AS so2
            LEFT JOIN (
                SELECT r.server_id, r.approx_run_utc
                FROM (
                    SELECT t.server_id, t.approx_run_utc, row_number() OVER (PARTITION BY t.server_id ORDER BY t.run_datetime_local DESC, t.instance_id DESC) AS rk
                    FROM narrow_top AS t
                ) AS r
                WHERE r.rk = CEIL({limitParam}::numeric / (SELECT count(DISTINCT server_id) FROM narrow_top))
            ) AS sth ON sth.server_id = so2.server_id
            WHERE sth.approx_run_utc IS NULL
            OR    sth.approx_run_utc < b.narrow_start + make_interval(mins => CASE WHEN so2.offset_known THEN 60 ELSE 840 + 60 END)
        )"
            : string.Empty;

        return $@"bounds AS (
    SELECT GREATEST({floorParam}::timestamp, {narrowStartSql}) AS narrow_start
),
narrow AS MATERIALIZED (
    SELECT
        so.server_id,
        so.display_name,
        so.offset_minutes,
        top.*
    FROM server_offsets AS so
    CROSS JOIN LATERAL (
        SELECT{columns}
        FROM job_history AS jh
        WHERE jh.server_id = so.server_id
        AND   jh.collection_time >= {floorParam}
        AND   jh.collection_time >= {narrowStartSql}
        AND   jh.run_datetime >= $1 + make_interval(mins => so.offset_minutes) - interval '1 hour'{filterSql}
        ORDER BY jh.run_datetime DESC, jh.instance_id DESC
        LIMIT {limitParam}
    ) AS top
),
narrow_top AS (
    SELECT
        n.server_id,
        COALESCE(n.display_name, n.server_name) AS server_name,
        n.instance_id,
        n.job_id,
        n.job_name,
        n.job_enabled,
        n.category_name,
        n.step_id,
        n.step_name,
        n.run_status,
        n.run_status_desc,
        n.run_datetime AS run_datetime_local,
        n.run_datetime - make_interval(mins => n.offset_minutes) AS approx_run_utc,
        n.run_duration_seconds,
        n.retries_attempted,
        n.message
    FROM narrow AS n
),
narrow_cut AS (
{cutFilter.BaseCutSql(limitParam, "narrow_top")}
),
narrow_proof AS (
    SELECT COALESCE(
        b.narrow_start > {floorParam}::timestamp
        AND (SELECT count(*) FROM narrow_cut) = {limitParam}
        AND (SELECT min(approx_run_utc) FROM narrow_cut) >= b.narrow_start + make_interval(mins => sl.max_slack){shareProofSql},
        false) AS ok
    FROM bounds AS b
    CROSS JOIN (
        SELECT COALESCE(max(CASE WHEN offset_known THEN 60 ELSE 840 + 60 END), 0) AS max_slack
        FROM server_offsets
    ) AS sl
),
narrow_state AS (
    SELECT
        so.server_id,
        so.display_name,
        so.offset_minutes,
        (
            NOT (SELECT ok FROM narrow_proof)
            AND b.narrow_start > {floorParam}::timestamp
            AND NOT COALESCE(
                c.row_count >= {limitParam}
                AND c.oldest_run >= b.narrow_start + make_interval(mins => CASE WHEN so.offset_known THEN so.offset_minutes ELSE 840 END + 60),
                false)
        ) AS needs_full
    FROM server_offsets AS so
    CROSS JOIN bounds AS b
    LEFT JOIN (
        SELECT n.server_id, count(*) AS row_count, min(n.run_datetime) AS oldest_run
        FROM narrow AS n
        GROUP BY n.server_id
    ) AS c ON c.server_id = so.server_id
),
top_by_server AS (
    SELECT
        n.server_id,
        COALESCE(n.display_name, n.server_name) AS server_name,
        n.instance_id,
        n.job_id,
        n.job_name,
        n.job_enabled,
        n.category_name,
        n.step_id,
        n.step_name,
        n.run_status,
        n.run_status_desc,
        n.run_datetime AS run_datetime_local,
        n.run_datetime - make_interval(mins => n.offset_minutes) AS approx_run_utc,
        n.run_duration_seconds,
        n.retries_attempted,
        n.message
    FROM narrow AS n
    JOIN narrow_state AS s ON s.server_id = n.server_id AND NOT s.needs_full
    UNION ALL
    SELECT
        so.server_id,
        COALESCE(so.display_name, top.server_name),
        top.instance_id,
        top.job_id,
        top.job_name,
        top.job_enabled,
        top.category_name,
        top.step_id,
        top.step_name,
        top.run_status,
        top.run_status_desc,
        top.run_datetime,
        top.run_datetime - make_interval(mins => so.offset_minutes),
        top.run_duration_seconds,
        top.retries_attempted,
        top.message
    FROM narrow_state AS so
    CROSS JOIN LATERAL (
        SELECT{columns}
        FROM job_history AS jh
        WHERE jh.server_id = so.server_id
        AND   jh.collection_time >= {floorParam}
        AND   jh.run_datetime >= $1 + make_interval(mins => so.offset_minutes) - interval '1 hour'{filterSql}
        ORDER BY jh.run_datetime DESC, jh.instance_id DESC
        LIMIT {limitParam}
    ) AS top
    WHERE so.needs_full
),";
    }
}
