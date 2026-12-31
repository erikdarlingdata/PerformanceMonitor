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
using System.IO;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11344: the timing harness for an on-demand <c>analyze_server</c> pass with <c>hours_back</c> 168 and <c>as_of</c> on a busy
/// store. It seeds one busy SQL Server target (30 days of waits, 8 days of query, procedure, counter, plan cache and active
/// query rows at the collectors' own one-minute cadence, and Query Store plans with built days), runs the pass with the
/// shipped budgets, runs it again with none, and prints each family and detector left out, the slowest statements the store
/// saw and an EXPLAIN (ANALYZE, BUFFERS) of the family statements. Its seed must match its plan and the shipped-budget pass must leave nothing out (#11360). It seeds a large store, so it does
/// nothing unless PM_TIMING_HARNESS=1. The reading goes to the test output and, when PM_TIMING_OUT names a file, to it.
/// </summary>
/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows.
   It runs in the timing collection, alone, and only when PM_TIMING_HARNESS=1. */
[Collection("timing")]
public sealed class AnalyzeServerAsOfBudgetTimingHarness
{
    private const string ServerName = "asof-budget-busy-11344";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    /* #11360: the plan the seed runs from. Each table's row count is worked out from these numbers (SeedPlan), and the test asserts
       the store holds exactly that many rows for the server before it times anything, so a seed that came up short, or a store
       that dropped rows, cannot pass for a busy store. */
    private const int WaitDays = 30, WaitTypes = 12;
    private const int RecentDays = 8, QueryCount = 60, ColdStepMinutes = 30;
    private const int ProcedureCount = 40, CounterCount = 25;
    private const int PlanCacheStepMinutes = 5, CacheObjectTypes = 4;
    private const int SnapshotDays = 7, SessionCount = 30;
    private const int StorePlans = 20000, StoreDays = 15;

    private static long Points(TimeSpan span, TimeSpan step) => (span.Ticks / step.Ticks) + 1;

    /// <summary>The rows each seeded table holds for the target: a generate_series of the span at the step, crossed with the keys.</summary>
    private static Dictionary<string, long> SeedPlan() => new()
    {
        ["wait_stats"] = Points(TimeSpan.FromDays(WaitDays), TimeSpan.FromMinutes(1)) * WaitTypes,
        ["query_stats"] = (Points(TimeSpan.FromDays(RecentDays), TimeSpan.FromMinutes(1))
            + Points(TimeSpan.FromDays(WaitDays - RecentDays) - TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(ColdStepMinutes))) * QueryCount,
        ["procedure_stats"] = Points(TimeSpan.FromDays(RecentDays), TimeSpan.FromMinutes(1)) * ProcedureCount,
        ["perfmon_stats"] = Points(TimeSpan.FromDays(RecentDays), TimeSpan.FromMinutes(1)) * CounterCount,
        ["plan_cache_stats"] = Points(TimeSpan.FromDays(RecentDays), TimeSpan.FromMinutes(PlanCacheStepMinutes)) * CacheObjectTypes,
        ["query_snapshots"] = Points(TimeSpan.FromDays(SnapshotDays), TimeSpan.FromMinutes(1)) * SessionCount,
        ["plan_regression_daily"] = (long)StoreDays * StorePlans,
        ["query_store_interval_latest"] = StorePlans,
    };

    private static string Env(string name, string fallback) => Environment.GetEnvironmentVariable(name) is { Length: > 0 } v ? v : fallback;

    [Fact]
    public async Task AColdAsOfPassAt168Hours_OnABusyStore_ReadsEveryFamilyInItsBudget()
    {
        Assert.SkipUnless(Env("PM_TIMING_HARNESS", "") == "1", "Set PM_TIMING_HARNESS=1 (and DARLING_TEST_PG) to run the #11344 timing harness.");
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        var report = new StringBuilder();
        void Say(string line)
        {
            report.AppendLine(line);
            Console.WriteLine(line);
        }

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var now = LiveClock.Now(); // the census wants a live test that reads plans to anchor through the live clock (#5608)
        var anchor = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified);
        var asOf = DateTime.SpecifyKind(anchor.AddHours(-1), DateTimeKind.Utc);
        var asOfText = asOf.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

        var seedWatch = System.Diagnostics.Stopwatch.StartNew();
        await SeedAsync(connection, anchor, Say, ct);
        Say($"seeded in {seedWatch.ElapsedMilliseconds} ms");

        /* #11360: the pass is timed on the store the plan describes, or not at all. */
        var plan = SeedPlan();
        var seeded = new List<string>();
        foreach (var (table, expected) in plan)
        {
            await using var count = new NpgsqlCommand($"SELECT count(*) FROM collect.{table} WHERE server_id = @s", connection);
            count.Parameters.AddWithValue("s", ServerId);
            var actual = (long)(await count.ExecuteScalarAsync(ct))!;
            Say($"seeded {table}: {actual} rows, the plan says {expected}");
            if (actual != expected)
                seeded.Add($"{table} holds {actual} rows for the target, the seed plan says {expected}");
        }

        async Task WriteReportAsync()
        {
            if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } outPath)
                await File.WriteAllTextAsync(outPath, report.ToString(), ct);
        }

        if (seeded.Count > 0)
            await WriteReportAsync();
        Assert.True(seeded.Count == 0, "The seeded store does not match the seed plan: " + string.Join("; ", seeded));

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var statementsAvailable = true;
        try
        {
            await ExecAsync(connection, "SELECT pg_stat_statements_reset()", ct);
        }
        catch (PostgresException ex)
        {
            statementsAvailable = false;
            Say("pg_stat_statements unavailable: " + ex.MessageText);
        }

        /* The shipped budgets, a cold service (no baseline cache, no pooled connection beyond the seed's). */
        var service = new DarlingAnalysisService(postgres);
        using var log = new StatementLog();
        var passStart = DateTime.UtcNow;
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var reply = await DarlingMcpTools.AnalyzeServer(service, postgres, ServerName, 168, asOfText, null, ct);
        var budgetMs = watch.ElapsedMilliseconds;
        log.Print("budgeted pass", passStart, Say);
        Say($"PASS shipped budgets: {budgetMs} ms, facts {service.LastFactCount}, families {service.LastCollectionFamilyCount}");
        Say("families left out: " + string.Join(",", service.LastFamiliesLeftOutForTime));
        Say("stage cuts: " + service.LastStageCuts);
        Say("reply head: " + Regex.Replace(reply.Length > 600 ? reply[..600] : reply, @"\s+", " "));
        if (statementsAvailable)
            await PrintStatementsAsync(connection, "after the budgeted pass", Say, ct);

        /* The same pass with no budget: every family and detector runs, so each statement has its own time. */
        if (statementsAvailable)
            await ExecAsync(connection, "SELECT pg_stat_statements_reset()", ct);
        var open = new DarlingAnalysisService(postgres).WithNoStageBudgets();
        log.Rows.Clear();
        passStart = DateTime.UtcNow;
        watch.Restart();
        _ = await DarlingMcpTools.AnalyzeServer(open, postgres, ServerName, 168, asOfText, null, ct);
        Say($"PASS no budgets: {watch.ElapsedMilliseconds} ms, facts {open.LastFactCount}, families {open.LastCollectionFamilyCount}");
        log.Print("unbudgeted pass", passStart, Say);
        if (statementsAvailable)
            await PrintStatementsAsync(connection, "after the unbudgeted pass", Say, ct);

        await ExecAsync(connection, "ANALYZE", ct);
        var start = DateTime.SpecifyKind(asOf.AddHours(-168), DateTimeKind.Unspecified);
        var end = DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified);
        var statements = new (string Name, string Sql)[]
        {
            ("QueryStatsSql", PgFactCollector.QueryStatsSql),
            ("QuerySpillsRankedSql", PgFactCollector.QuerySpillsRankedSql),
            ("BadActorSql", PgFactCollector.BadActorSql),
            ("ParameterSensitivitySql", PgFactCollector.ParameterSensitivitySql),
            ("ProcedureStatsSql", PgFactCollector.ProcedureStatsSql),
            ("PerfmonSql", PgFactCollector.PerfmonSql),
            ("PlanCacheStatsSql", PgFactCollector.PlanCacheStatsSql),
            ("ActiveQuerySql", PgFactCollector.ActiveQuerySql),
        };
        foreach (var (name, sql) in statements)
            await ExplainAsync(connection, name, sql, ServerId, start, end, Say, ct);

        /* #11360: the report is written first, so a failed assert below still leaves the reading. The shipped budgets are meant to
           cover this store: a pass that names a family, a detector, a compare, a drill-down or a read it left out for time, or
           that ended without an answer, is the defect the harness exists to find. */
        var cut = new List<string>();
        if (service.LastFamiliesLeftOutForTime.Count > 0)
            cut.Add("families left out: " + string.Join(",", service.LastFamiliesLeftOutForTime));
        if (service.LastStageCuts.Any)
            cut.Add("stage cuts: " + StageTimeBudget.Describe(service.LastStageCuts));
        if (service.LastPassLeftOutForTime)
            cut.Add("the pass reports it left something out for time");
        if (service.LastCollectionFamilyCount == 0)
            cut.Add("the pass collected no family at all");
        Say(cut.Count == 0 ? "BUDGET OK: nothing left out" : "BUDGET FAILED: " + string.Join("; ", cut));
        await WriteReportAsync();
        Assert.True(cut.Count == 0, $"The as_of pass with the shipped budgets took {budgetMs} ms and left work out: " + string.Join("; ", cut));
    }

    /// <summary>Every Npgsql command the process runs while it is alive: start, duration and the text as Npgsql sends it (with its $n placeholders).</summary>
    private sealed class StatementLog : IDisposable
    {
        private readonly System.Diagnostics.ActivityListener _listener;

        public List<(DateTime Start, double Ms, string Sql)> Rows { get; } = [];

        public StatementLog()
        {
            _listener = new System.Diagnostics.ActivityListener
            {
                ShouldListenTo = source => source.Name == "Npgsql",
                Sample = (ref System.Diagnostics.ActivityCreationOptions<System.Diagnostics.ActivityContext> _) => System.Diagnostics.ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity =>
                {
                    foreach (var tag in activity.TagObjects)
                    {
                        if (tag.Key == "db.query.text" && tag.Value is string sql)
                        {
                            lock (Rows)
                                Rows.Add((activity.StartTimeUtc, activity.Duration.TotalMilliseconds, sql));
                        }
                    }
                }
            };
            System.Diagnostics.ActivitySource.AddActivityListener(_listener);
        }

        public void Print(string label, DateTime passStart, Action<string> say)
        {
            List<(DateTime Start, double Ms, string Sql)> rows;
            lock (Rows)
                rows = Rows.OrderBy(r => r.Start).ToList();
            say($"--- {label}: {rows.Count} statements, start offset ms / duration ms / first 200 chars");
            foreach (var (start, ms, sql) in rows.Where(r => r.Ms >= 40))
            {
                var flat = Regex.Replace(sql, @"\s+", " ").Trim();
                say($"+{(start - passStart).TotalMilliseconds,6:F0} {ms,6:F0} ms  {(flat.Length > 200 ? flat[..200] : flat)}");
            }

            say($"=====FULLTEXT {label} (statements of 200 ms or more)");
            foreach (var (start, ms, sql) in rows.Where(r => r.Ms >= 200))
            {
                say($"##### +{(start - passStart).TotalMilliseconds:F0} ms, {ms:F0} ms");
                say(sql);
            }

            say("=====END FULLTEXT");
        }

        public void Dispose() => _listener.Dispose();
    }

    private static async Task ExecAsync(NpgsqlConnection c, string sql, System.Threading.CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 1800 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task PrintStatementsAsync(NpgsqlConnection c, string label, Action<string> say, System.Threading.CancellationToken ct)
    {
        say($"--- slowest statements {label} (calls, max ms, shared hit, shared read)");
        await using var cmd = new NpgsqlCommand(@"
SELECT left(regexp_replace(query, '\s+', ' ', 'g'), 110), calls, max_exec_time, shared_blks_hit, shared_blks_read
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
AND   query !~* 'pg_stat_statements|pg_catalog|information_schema'
ORDER BY max_exec_time DESC
LIMIT 25", c);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
            say($"{r.GetDouble(2),8:F0} ms  calls {r.GetInt64(1),3}  hit {r.GetInt64(3)}  read {r.GetInt64(4)}  {r.GetString(0)}");
    }

    private static async Task ExplainAsync(NpgsqlConnection c, string name, string sql, int serverId, DateTime start, DateTime end, Action<string> say, System.Threading.CancellationToken ct)
    {
        say($"--- EXPLAIN {name}");
        try
        {
            await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) " + sql, c) { CommandTimeout = 300 };
            cmd.Parameters.AddWithValue(serverId);
            cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, start);
            cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, end);
            if (sql == PgFactCollector.QueryStatsSql)
            {
                cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = DBNull.Value });
            }

            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
                say(r.GetString(0));
        }
        catch (PostgresException ex)
        {
            say("EXPLAIN failed: " + ex.MessageText);
        }
    }

    /// <summary>One INSERT ... SELECT. A NOT NULL column with no default that the map does not name gets a zero of its type, so the seed
    /// needs only the columns the reads touch.</summary>
    private static async Task InsertAsync(NpgsqlConnection c, string table, Dictionary<string, string> columns, string from, DateTime anchor, Action<string> say, System.Threading.CancellationToken ct)
    {
        var missing = new List<(string Column, string Type)>();
        await using (var q = new NpgsqlCommand(@"
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'collect' AND table_name = @t AND is_nullable = 'NO' AND column_default IS NULL AND is_identity = 'NO' AND is_generated = 'NEVER'", c))
        {
            q.Parameters.AddWithValue("t", table);
            await using var r = await q.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
                if (!columns.ContainsKey(r.GetString(0)))
                    missing.Add((r.GetString(0), r.GetString(1)));
        }

        var all = new Dictionary<string, string>(columns);
        foreach (var (col, type) in missing)
            all[col] = type switch
            {
                "text" or "character varying" or "character" => "''",
                "boolean" => "false",
                "timestamp without time zone" or "timestamp with time zone" => "@n",
                "date" => "@n::date",
                "uuid" => "gen_random_uuid()",
                "bytea" => "''::bytea",
                _ => "0"
            };

        var sql = $"INSERT INTO collect.{table} ({string.Join(", ", all.Keys)}) SELECT {string.Join(", ", all.Values)} FROM {from}";
        var watch = System.Diagnostics.Stopwatch.StartNew();
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 1800 };
        cmd.Parameters.AddWithValue("n", NpgsqlTypes.NpgsqlDbType.Timestamp, anchor);
        cmd.Parameters.AddWithValue("s", ServerId);
        cmd.Parameters.AddWithValue("sn", ServerName);
        var rows = await cmd.ExecuteNonQueryAsync(ct);
        say($"seed {table}: {rows} rows, {watch.ElapsedMilliseconds} ms" + (missing.Count > 0 ? " (defaulted: " + string.Join(",", missing.Select(m => m.Column)) + ")" : ""));
    }

    private static async Task SeedAsync(NpgsqlConnection c, DateTime anchor, Action<string> say, System.Threading.CancellationToken ct)
    {
        await using (var register = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (@s, @sn, @sn, TRUE, 15, @n, @n)", c))
        {
            register.Parameters.AddWithValue("s", ServerId);
            register.Parameters.AddWithValue("sn", ServerName);
            register.Parameters.AddWithValue("n", NpgsqlTypes.NpgsqlDbType.Timestamp, anchor.AddDays(-31));
            await register.ExecuteNonQueryAsync(ct);
        }

        const string Common = "(@cid + row_number() OVER ())";
        Dictionary<string, string> Base() => new()
        {
            ["collection_id"] = Common.Replace("@cid", "1000000000"),
            ["server_id"] = "@s",
            ["server_name"] = "@sn",
        };
        string Minutes(string span) => $"generate_series(@n - interval '{span}', @n, interval '1 minute') AS t (t)";

        /* 30 days of waits, one row per wait type a minute. */
        var waits = Base();
        waits["collection_time"] = "t.t";
        waits["wait_type"] = "CASE w.w WHEN 1 THEN 'CXPACKET' WHEN 2 THEN 'PAGEIOLATCH_SH' WHEN 3 THEN 'LCK_M_X' WHEN 4 THEN 'SOS_SCHEDULER_YIELD' ELSE 'WAIT_' || w.w END";
        waits["delta_waiting_tasks"] = "50 + (w.w * 13 + extract(minute FROM t.t)::int) % 400";
        waits["delta_wait_time_ms"] = "100 + (w.w * 977 + extract(minute FROM t.t)::int * 31) % 9000";
        waits["sample_interval_seconds"] = "60";
        await InsertAsync(c, "wait_stats", waits, Minutes($"{WaitDays} days") + $" CROSS JOIN generate_series(1, {WaitTypes}) AS w (w)", anchor, say, ct);

        /* Query stats: eight days a minute, sixty distinct queries in every snapshot, then the rest of the 30 days every half hour. */
        var qs = Base();
        qs["collection_time"] = "t.t";
        qs["database_name"] = "'db' || (q.q % 6)";
        qs["query_hash"] = "'0x' || lpad(to_hex(q.q), 16, '0')";
        qs["query_plan_hash"] = "'0x' || lpad(to_hex(q.q + 100000), 16, '0')";
        qs["sql_handle"] = "'0x' || lpad(to_hex(q.q + 200000), 16, '0')";
        qs["plan_handle"] = "'0x' || lpad(to_hex(q.q + 300000), 16, '0')";
        qs["creation_time"] = "@n - interval '40 days'";
        qs["delta_execution_count"] = "5 + (q.q * 7 + extract(minute FROM t.t)::int) % 50";
        qs["delta_worker_time"] = "(5 + (q.q * 7 + extract(minute FROM t.t)::int) % 50) * (1000 + q.q * 100)";
        qs["delta_elapsed_time"] = "(5 + (q.q * 7 + extract(minute FROM t.t)::int) % 50) * (2000 + q.q * 150)";
        qs["delta_logical_reads"] = "(5 + (q.q * 7 + extract(minute FROM t.t)::int) % 50) * (100 + q.q * 40)";
        qs["delta_spills"] = "CASE WHEN q.q % 7 = 0 THEN 3 ELSE 0 END";
        qs["min_dop"] = "1";
        qs["max_dop"] = "CASE WHEN q.q % 9 = 0 THEN 8 ELSE 1 END";
        qs["sample_interval_seconds"] = "60";
        await InsertAsync(c, "query_stats", qs, $"generate_series(@n - interval '{RecentDays} days', @n, interval '1 minute') AS t (t) CROSS JOIN generate_series(1, {QueryCount}) AS q (q)", anchor, say, ct);
        qs["sample_interval_seconds"] = "1800";
        await InsertAsync(c, "query_stats", qs, $"generate_series(@n - interval '{WaitDays} days', @n - interval '{RecentDays} days' - interval '1 minute', interval '{ColdStepMinutes} minutes') AS t (t) CROSS JOIN generate_series(1, {QueryCount}) AS q (q)", anchor, say, ct);

        var ps = Base();
        ps["collection_time"] = "t.t";
        ps["database_name"] = "'db' || (p.p % 6)";
        ps["object_name"] = "'proc' || p.p";
        ps["delta_execution_count"] = "5 + (p.p * 3 + extract(minute FROM t.t)::int) % 40";
        ps["delta_worker_time"] = "(5 + (p.p * 3 + extract(minute FROM t.t)::int) % 40) * (900 + p.p * 80)";
        ps["delta_elapsed_time"] = "(5 + (p.p * 3 + extract(minute FROM t.t)::int) % 40) * (1800 + p.p * 90)";
        ps["delta_logical_reads"] = "(5 + (p.p * 3 + extract(minute FROM t.t)::int) % 40) * (80 + p.p * 20)";
        ps["sample_interval_seconds"] = "60";
        await InsertAsync(c, "procedure_stats", ps, $"generate_series(@n - interval '{RecentDays} days', @n, interval '1 minute') AS t (t) CROSS JOIN generate_series(1, {ProcedureCount}) AS p (p)", anchor, say, ct);

        var pm = Base();
        pm["collection_time"] = "t.t";
        pm["counter_name"] = "CASE k.k WHEN 1 THEN 'Batch Requests/sec' WHEN 2 THEN 'SQL Compilations/sec' WHEN 3 THEN 'SQL Re-Compilations/sec' ELSE 'Counter ' || k.k END";
        pm["cntr_value"] = "1000 + k.k * 10 + extract(minute FROM t.t)::int";
        pm["delta_cntr_value"] = "60 + k.k + extract(minute FROM t.t)::int";
        pm["sample_interval_seconds"] = "60";
        await InsertAsync(c, "perfmon_stats", pm, $"generate_series(@n - interval '{RecentDays} days', @n, interval '1 minute') AS t (t) CROSS JOIN generate_series(1, {CounterCount}) AS k (k)", anchor, say, ct);

        var pc = Base();
        pc["collection_time"] = "t.t";
        pc["cacheobjtype"] = "CASE k.k WHEN 1 THEN 'Compiled Plan' WHEN 2 THEN 'Compiled Plan Stub' WHEN 3 THEN 'Parse Tree' ELSE 'Extended Proc' END";
        pc["total_plans"] = "20000 + k.k * 100";
        pc["single_use_plans"] = "9000 + k.k * 30";
        pc["total_size_mb"] = "800 + k.k * 10";
        pc["single_use_size_mb"] = "300 + k.k * 5";
        await InsertAsync(c, "plan_cache_stats", pc, $"generate_series(@n - interval '{RecentDays} days', @n, interval '{PlanCacheStepMinutes} minutes') AS t (t) CROSS JOIN generate_series(1, {CacheObjectTypes}) AS k (k)", anchor, say, ct);

        var qsn = Base();
        qsn["collection_time"] = "t.t";
        qsn["session_id"] = "50 + s.s";
        qsn["total_elapsed_time_ms"] = "(s.s * 997 + extract(minute FROM t.t)::int * 211) % 60000";
        qsn["blocking_session_id"] = "CASE WHEN s.s % 11 = 0 THEN 51 ELSE 0 END";
        qsn["dop"] = "CASE WHEN s.s % 5 = 0 THEN 4 ELSE 1 END";
        qsn["program_name"] = "'app' || (s.s % 4)";
        await InsertAsync(c, "query_snapshots", qsn, $"generate_series(@n - interval '{SnapshotDays} days', @n, interval '1 minute') AS t (t) CROSS JOIN generate_series(1, {SessionCount}) AS s (s)", anchor, say, ct);

        /* Query Store: fifteen days of per-day totals and built days, the open day's intervals after its watermark. */
        var today = anchor.AddHours(-1).Date;
        var watermark = anchor.AddHours(-2) > today ? anchor.AddHours(-2) : today;
        var windowStart = today.AddDays(1 - StoreDays);
        const int plans = StorePlans;
        await using (var cmd = new NpgsqlCommand(@"
INSERT INTO collect.plan_regression_daily
    (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs, cpu_us_sum, dur_us_sum, last_exec, is_forced_plan, force_failure_count)
SELECT @s, d.d::date, 'db' || (n % 6), (n + 1) / 2, n, NULL, 'hash' || n, 100, 100 * 10000 * (1 + (n % 2) * 3), 100 * 30000, d.d + interval '12 hours', false, 0
FROM generate_series(@f::timestamp, @t::timestamp, interval '1 day') AS d (d)
CROSS JOIN generate_series(1, @p) AS n;
INSERT INTO collect.plan_regression_daily_built (server_id, day, late_seq, built_seq, partial_seq, built_at, source_rows, built_through)
SELECT @s, d.d::date, 0, CASE WHEN d.d = @t THEN NULL ELSE 0 END, CASE WHEN d.d = @t THEN 0 END, d.d, 0, CASE WHEN d.d = @t THEN @w END
FROM generate_series(@f::timestamp, @t::timestamp, interval '1 day') AS d (d);
INSERT INTO collect.query_store_interval_latest_coverage (server_id, filled_since, applied_through) VALUES (@s, @f - interval '5 days', @f - interval '5 days');
ALTER TABLE collect.query_store_interval_latest DISABLE TRIGGER trg_plan_regression_daily_late;
INSERT INTO collect.query_store_interval_latest
(
    server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time,
    collection_time, query_plan_hash, query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
    last_execution_time, is_forced_plan, force_failure_count
)
SELECT @s, 'db' || (n % 6), (n + 1) / 2, n, NULL, 1, @w + (n % 50) * interval '1 minute', @w + interval '55 minutes',
       'hash' || n, 'qh' || ((n + 1) / 2), 10, 10000 * (1 + (n % 2) * 3), 30000, @w + (n % 50) * interval '1 minute' + interval '5 minutes', false, 0
FROM generate_series(1, @p) AS n;
ALTER TABLE collect.query_store_interval_latest ENABLE TRIGGER trg_plan_regression_daily_late;", c) { CommandTimeout = 1800 })
        {
            cmd.Parameters.AddWithValue("s", ServerId);
            cmd.Parameters.AddWithValue("f", NpgsqlTypes.NpgsqlDbType.Timestamp, windowStart);
            cmd.Parameters.AddWithValue("t", NpgsqlTypes.NpgsqlDbType.Timestamp, today);
            cmd.Parameters.AddWithValue("w", NpgsqlTypes.NpgsqlDbType.Timestamp, watermark);
            cmd.Parameters.AddWithValue("p", plans);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        say($"seed query store: {StoreDays * plans} daily rows, {plans} open-day interval rows");
        await ExecAsync(c, "ANALYZE", ct);
    }
}
