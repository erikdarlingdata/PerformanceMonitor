/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11909 timing harness for the statement read under get_object_usage: seeds a Query Store history (hot rows with the text in the
/// dimension, the older days in parquet archive files carrying the text inline), then profiles the statement SQL and its variants.
/// Skipped unless PM_STMT_HARNESS=1. Writes its report to the file named by PM_STMT_OUT.
/// </summary>
public sealed class ObjectUsageStatementHarness
{
    private static int Env(string name, int fallback) =>
        int.TryParse(Environment.GetEnvironmentVariable(name), NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) ? v : fallback;

    [Fact]
    public async Task ProfileTheStatementRead()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_STMT_HARNESS") == "1", "Set PM_STMT_HARNESS=1 to run the #11909 profile.");
        var days = Env("PM_STMT_DAYS", 60);
        var hotDays = Env("PM_STMT_HOT_DAYS", 7);
        var rowsPerCollection = Env("PM_STMT_ROWS", 500);
        var pool = Env("PM_STMT_POOL", 20000);
        var textPad = Env("PM_STMT_PAD", 300);
        var databases = Env("PM_STMT_DBS", 30);
        var windowDays = Env("PM_STMT_WINDOW", 90);
        var outPath = Environment.GetEnvironmentVariable("PM_STMT_OUT") ?? "stmt-out.txt";
        var report = new StringBuilder();
        void Say(string s) { report.AppendLine(s); }

        var root = Path.Combine(Path.GetTempPath(), "pm-stmt-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(root);
        try
        {
            var storePath = Path.Combine(root, "monitor.duckdb");
            using var duckDb = new DuckDbInitializer(storePath);
            await duckDb.InitializeFromTemplateAsync();
            const int serverId = 4242;
            var end = DateTime.UtcNow;
            var endLiteral = "TIMESTAMP '" + end.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";
            var collections = days * 288;
            var seedStarted = Stopwatch.StartNew();
            using (duckDb.AcquireReadLock())
            using (var c = duckDb.CreateConnection())
            {
                c.Open();
                void Run(string sql)
                {
                    using var cmd = c.CreateCommand();
                    cmd.CommandText = sql;
                    cmd.ExecuteNonQuery();
                }

                /* One text per query of the pool: a statement name, a padding block, and for every 40th query a three-part mention of Db0. */
                Run("CREATE TEMP TABLE qpool AS SELECT q, 'Db' || (q % " + databases + ") AS db, " +
                    "'SELECT o.col_' || (q % 20) || ', c.name FROM dbo.Orders' || (q % 400) || ' AS o JOIN dbo.Customers' || q || ' AS c ON c.id = o.customer_id " +
                    "WHERE o.k = ' || q || (CASE WHEN q % 40 = 7 THEN ' /* from Db0.dbo.vMention */' ELSE '' END) || repeat(' /* pad ' || q || ' */', " + textPad + ") AS t " +
                    "FROM range(0, " + pool + ") AS r(q)");
                Run("INSERT INTO query_text_dim (digest, query_text) SELECT unhex(sha256(t)), t FROM qpool");
                Run("CREATE TEMP TABLE qdig AS SELECT q, db, t, unhex(sha256(t)) AS dg FROM qpool");
                Run("INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, module_name, " +
                    "execution_count, last_execution_time, runtime_stats_interval_id, interval_start_time_utc, first_execution_time, query_text_digest) " +
                    "SELECT -(k::BIGINT * " + rowsPerCollection + " + j), ts, " + serverId + ", 'HarnessSrv', d.db, d.q, d.q, 'Regular', " +
                    "CASE WHEN d.q % 25 = 0 THEN 'dbo.usp_' || (d.q % 50) ELSE 'Adhoc' END, 1 + ((k % 12) * 3 + d.q % 7), ts, (k // 12), " +
                    "date_trunc('hour', ts), date_trunc('hour', ts), d.dg " +
                    "FROM (SELECT k, j, " + endLiteral + " - to_seconds((k::BIGINT * 300)::BIGINT + 20) AS ts, ((j + k * 37) % " + pool + ") AS q " +
                    "FROM range(0, " + collections + ") AS c(k), range(0, " + rowsPerCollection + ") AS r(j)) AS s JOIN qdig d ON d.q = s.q");
            }

            Say($"seeded in {seedStarted.Elapsed.TotalSeconds:0.0} s: days {days}, hot days {hotDays}, rows/collection {rowsPerCollection}, pool {pool}, pad {textPad}");

            var archive = new ArchiveService(duckDb, duckDb.ArchivePath);
            var archiveStarted = Stopwatch.StartNew();
            var cuts = new List<int>();
            for (var cut = days - 10; cut > hotDays; cut -= 10) cuts.Add(cut);
            cuts.Add(hotDays);
            foreach (var cut in cuts)
            {
                archive.TimestampForTests = end.AddDays(-cut).ToString("yyyyMMdd_HHmm", CultureInfo.InvariantCulture);
                await archive.ArchiveOldDataAsync(hotDataHours: cut * 24);
            }

            Say($"archived in {archiveStarted.Elapsed.TotalSeconds:0.0} s, files {(Directory.Exists(duckDb.ArchivePath) ? Directory.GetFiles(duckDb.ArchivePath, "*query_store_stats*.parquet").Length : 0)}");

            var data = new LocalDataService(duckDb);
            var windowStart = DateTime.SpecifyKind(end.AddDays(-windowDays), DateTimeKind.Unspecified);
            var only = Environment.GetEnvironmentVariable("PM_STMT_ONLY");
            var variants = new (string Name, string Sql)[]
            {
                ("OLD", OldSql),
                ("NEW1", New1Sql),
                ("NEW2", New2Sql),
            }.Where(v => only is null || v.Name == "OLD" || only.Split(',').Contains(v.Name)).ToArray();
            var threads = Env("PM_STMT_THREADS", 0);
            var answers = new Dictionary<string, List<string>>();
            foreach (var (name, sql) in variants)
            {
                var times = new List<double>();
                long rows = 0;
                for (var i = 0; i < Env("PM_STMT_TRIES", 3); i++)
                {
                    using var conn = await data.OpenConnectionAsync();
                    if (threads > 0)
                    {
                        using var t = conn.CreateCommand();
                        t.CommandText = "SET threads TO " + threads;
                        t.ExecuteNonQuery();
                    }

                    using var cmd = conn.CreateCommand();
                    cmd.CommandText = sql;
                    cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                    cmd.Parameters.Add(new DuckDBParameter { Value = "Db0" });
                    cmd.Parameters.Add(new DuckDBParameter { Value = windowStart });
                    var sw = Stopwatch.StartNew();
                    using var reader = await cmd.ExecuteReaderAsync();
                    var has = await reader.ReadAsync();
                    times.Add(sw.Elapsed.TotalMilliseconds);
                    rows = 0;
                    var lines = new List<string>();
                    while (has)
                    {
                        rows++;
                        lines.Add(string.Join("|", Enumerable.Range(0, 4).Select(n => reader.IsDBNull(n) ? "<null>" : Convert.ToString(reader.GetValue(n), CultureInfo.InvariantCulture))));
                        has = await reader.ReadAsync();
                    }

                    lines.Sort(StringComparer.Ordinal);
                    answers[name] = lines;
                }

                Say($"{name}: execute ms {string.Join(", ", times.Select(t => t.ToString("0")))} (median {times.OrderBy(t => t).ElementAt(times.Count / 2):0}), rows {rows}");
            }

            foreach (var name in answers.Keys.Where(k => k != "OLD"))
            {
                Say("OLD and " + name + " rows: " + (answers["OLD"].SequenceEqual(answers[name]) ? "IDENTICAL (" + answers["OLD"].Count + " rows)" : "DIFFER, old-only " + answers["OLD"].Except(answers[name]).Count() + " new-only " + answers[name].Except(answers["OLD"]).Count()));
            }

            if (Environment.GetEnvironmentVariable("PM_STMT_PROFILE") is null) return;

            /* The profile of the old read: operator, time and cardinality, flattened from DuckDB's JSON. */
            var profilePath = Path.Combine(root, "profile.json").Replace('\\', '/');
            using (var conn = await data.OpenConnectionAsync())
            {
                void Exec(string sql)
                {
                    using var cmd = conn.CreateCommand();
                    cmd.CommandText = sql;
                    cmd.ExecuteNonQuery();
                }

                Exec("PRAGMA enable_profiling = 'json'");
                Exec("PRAGMA profiling_output = '" + profilePath + "'");
                using var query = conn.CreateCommand();
                query.CommandText = variants.First(v => v.Name == Environment.GetEnvironmentVariable("PM_STMT_PROFILE")).Sql;
                query.Parameters.Add(new DuckDBParameter { Value = serverId });
                query.Parameters.Add(new DuckDBParameter { Value = "Db0" });
                query.Parameters.Add(new DuckDBParameter { Value = windowStart });
                using (var r = await query.ExecuteReaderAsync())
                {
                    while (await r.ReadAsync()) { }
                }

                Exec("PRAGMA disable_profiling");
            }

            if (File.Exists(profilePath))
            {
                using var doc = JsonDocument.Parse(File.ReadAllText(profilePath));
                Flatten(doc.RootElement, 0, Say);
            }
            else
            {
                Say("no profile file written");
            }
        }
        finally
        {
            File.WriteAllText(outPath, report.ToString());
            try { Directory.Delete(root, recursive: true); } catch (IOException) { /* temp */ }
        }
    }

    /// <summary>The statement read before #11909 (taken from origin/dev at c236b42ed's successor), for the timing and the row comparison.</summary>
    private const string OldSql = @"
WITH deduped AS
(
    SELECT
        database_name,
        query_id,
        query_text,
        execution_count,
        last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   (database_name = $2 OR contains(lower(query_text), lower($2)))
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
)
SELECT
    database_name,
    CAST(SUM(execution_count) AS BIGINT),
    MAX(last_execution_time),
    MAX(query_text)
FROM deduped
WHERE rn = 1
AND   database_name IS NOT NULL
GROUP BY
    database_name,
    query_id";

    /// <summary>One text per statement key, tested once, then the snapshots read without their text.</summary>
    private const string New1Sql = @"
WITH texts AS
(
    SELECT
        database_name,
        query_id,
        any_value(query_text) AS query_text
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
    GROUP BY
        database_name,
        query_id
),
wanted AS
(
    SELECT database_name, query_id, query_text
    FROM texts
    WHERE database_name = $2
    OR    contains(lower(query_text), lower($2))
),
deduped AS
(
    SELECT
        s.database_name,
        s.query_id,
        s.execution_count,
        s.last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY s.database_name, s.query_id, s.plan_id, s.runtime_stats_interval_id, s.first_execution_time, s.execution_type_desc, s.replica_role
            ORDER BY s.collection_time DESC, s.execution_count DESC
        ) AS rn
    FROM v_query_store_stats AS s
    JOIN wanted AS w
      ON  w.database_name = s.database_name
      AND w.query_id IS NOT DISTINCT FROM s.query_id
    WHERE s.server_id = $1
    AND   COALESCE(s.interval_start_time_utc, s.collection_time) >= $3
    AND   s.collection_time >= $3 - INTERVAL '1 day'
)
SELECT
    d.database_name,
    CAST(SUM(d.execution_count) AS BIGINT),
    MAX(d.last_execution_time),
    ANY_VALUE(w.query_text)
FROM deduped AS d
JOIN wanted AS w
  ON  w.database_name = d.database_name
  AND w.query_id IS NOT DISTINCT FROM d.query_id
WHERE d.rn = 1
GROUP BY
    d.database_name,
    d.query_id";

    /// <summary>Every distinct text of a key tested once (keyed on the text hash), then the snapshots read without their text.</summary>
    private const string New2Sql = @"
WITH texts AS
(
    SELECT
        database_name,
        query_id,
        any_value(query_text) AS query_text
    FROM v_query_store_stats
    WHERE server_id = $1
    AND   COALESCE(interval_start_time_utc, collection_time) >= $3
    AND   collection_time >= $3 - INTERVAL '1 day'
    GROUP BY
        database_name,
        query_id,
        hash(query_text)
),
wanted AS
(
    SELECT database_name, query_id, any_value(query_text) AS query_text
    FROM texts
    WHERE database_name = $2
    OR    contains(lower(query_text), lower($2))
    GROUP BY
        database_name,
        query_id
),
deduped AS
(
    SELECT
        s.database_name,
        s.query_id,
        s.execution_count,
        s.last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY s.database_name, s.query_id, s.plan_id, s.runtime_stats_interval_id, s.first_execution_time, s.execution_type_desc, s.replica_role
            ORDER BY s.collection_time DESC, s.execution_count DESC
        ) AS rn
    FROM v_query_store_stats AS s
    JOIN wanted AS w
      ON  w.database_name = s.database_name
      AND w.query_id IS NOT DISTINCT FROM s.query_id
    WHERE s.server_id = $1
    AND   COALESCE(s.interval_start_time_utc, s.collection_time) >= $3
    AND   s.collection_time >= $3 - INTERVAL '1 day'
)
SELECT
    d.database_name,
    CAST(SUM(d.execution_count) AS BIGINT),
    MAX(d.last_execution_time),
    ANY_VALUE(w.query_text)
FROM deduped AS d
JOIN wanted AS w
  ON  w.database_name = d.database_name
  AND w.query_id IS NOT DISTINCT FROM d.query_id
WHERE d.rn = 1
GROUP BY
    d.database_name,
    d.query_id";

    private static void Flatten(JsonElement node, int depth, Action<string> say)
    {
        if (node.ValueKind != JsonValueKind.Object) return;
        var label = new[] { "operator_type", "operator_name", "name" }
            .Select(k => node.TryGetProperty(k, out var v) ? v.ToString() : null).FirstOrDefault(s => !string.IsNullOrEmpty(s)) ?? "?";
        var parts = new List<string>();
        foreach (var k in new[] { "latency", "operator_timing", "operator_cardinality", "cpu_time", "cumulative_cardinality", "rows_returned", "result_set_size" })
        {
            if (node.TryGetProperty(k, out var v)) parts.Add(k + "=" + v);
        }

        say(new string(' ', depth * 2) + label + " " + string.Join(" ", parts));
        if (node.TryGetProperty("children", out var kids) && kids.ValueKind == JsonValueKind.Array)
        {
            foreach (var kid in kids.EnumerateArray()) Flatten(kid, depth + 1, say);
        }
    }
}
