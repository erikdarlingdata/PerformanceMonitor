/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11245: the by-key query text read asks the archive view for the rows of every day in ONE statement. The statement over the view
/// pays the footer of every archive file each time it runs, so a statement per day paid that again for each day. The one statement
/// carries one time range per day, so its scan still emits only the rows of those ranges, not the files' rows.
/// </summary>
public sealed class QueryStoreTextByRowOneStatementTests : IDisposable
{
    private const int ServerId = 7;
    private const int Days = 5;
    private static readonly DateTime LastDay = new(2026, 11, 20, 0, 0, 0, DateTimeKind.Utc);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsTextOne_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private static DateTime DayOf(int d) => LastDay.AddDays(d - (Days - 1));

    /// <summary>One row of day d: collection c of that day (four of them, 15 minutes apart) and row r of the collection (600 of them, a second apart).</summary>
    private static (long Id, DateTime Time) KeyOf(int d, int c, int r) => (d * 1_000_000L + c * 1_000L + r, DayOf(d).AddMinutes(c * 15).AddSeconds(r));

    private void Exec(string sql)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private long Count(string sql)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    /// <summary>Five archive files, one per day, of 2,400 rows each with text that is different on every row. The hot table is empty.</summary>
    private async Task SeedAsync()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        Directory.CreateDirectory(_duckDb.ArchivePath);
        for (var d = 0; d < Days; d++)
        {
            var day = DayOf(d).ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            Exec($@"INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash,
     execution_count, avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count)
SELECT CAST({d} AS BIGINT) * 1000000 + c * 1000 + r, ts, {ServerId}, 'S', 'Db1', r, r, 'Regular', ts - INTERVAL 1 HOUR, ts, ts + INTERVAL 1 HOUR, 1,
       'text of ' || ({d} * 1000000 + c * 1000 + r) || ' ' || repeat('x', 200), '0xH' || r, 10, 1000, 2000, 10, '0xP' || r, false, 0
FROM (SELECT c, r, TIMESTAMP '{day}' + to_minutes(c * 15) + to_seconds(r) AS ts FROM range(0, 4) AS cc(c) CROSS JOIN range(0, 600) AS rr(r)) s");
            var file = Path.Combine(_duckDb.ArchivePath, DayOf(d).ToString("yyyyMMdd", CultureInfo.InvariantCulture) + "_query_store_stats.parquet").Replace('\\', '/');
            Exec($"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{file}' ({ParquetCompaction.ArchiveCopyOptions})");
            Exec("DELETE FROM query_store_stats");
        }

        await _duckDb.CreateArchiveViewsAsync();
    }

    /// <summary>The profile files one read wrote: how many were parquet scans, and the rows each scan emitted.</summary>
    private static List<long> ParquetScanOutputs(string folder)
    {
        var outputs = new List<long>();
        foreach (var file in Directory.GetFiles(folder, "query-store-top-text-by-row-*.json"))
        {
            using var profile = JsonDocument.Parse(File.ReadAllText(file));
            Collect(profile.RootElement);

            void Collect(JsonElement node)
            {
                if (node.TryGetProperty("operator_type", out var type) && type.GetString() == "TABLE_SCAN"
                    && node.TryGetProperty("extra_info", out var info) && info.ValueKind == JsonValueKind.Object
                    && info.TryGetProperty("Function", out var function) && function.GetString() == "READ_PARQUET")
                {
                    outputs.Add(node.GetProperty("operator_cardinality").GetInt64());
                }

                if (node.TryGetProperty("children", out var children))
                    foreach (var child in children.EnumerateArray())
                        Collect(child);
            }
        }

        return outputs;
    }

    [Fact]
    public async Task KeysOnThreeDays_AreReadByOneArchiveStatement_ThatScansOnlyTheDaysRanges_AndAnswersWhatThePerDayStatementsAnswered()
    {
        await SeedAsync();
        var keys = new List<(long Id, DateTime Time)>
        {
            KeyOf(0, 1, 10), KeyOf(0, 2, 20),
            KeyOf(2, 1, 30), KeyOf(2, 2, 40),
            KeyOf(4, 1, 50), KeyOf(4, 2, 60),
        };
        var profiles = Path.Combine(_tempDir, "profiles");

        Dictionary<(long CollectionId, DateTime CollectionTime), string?> texts;
        var service = new LocalDataService(_duckDb!);
        using (var connection = await service.OpenConnectionAsync())
        using (DuckDbReadProfile.ScopeForTests(on: true, profiles))
        {
            texts = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, keys, "v_query_store_stats");
        }

        /* Rows: every key found, with its own text. */
        Assert.Equal(keys.Count, texts.Count);
        foreach (var (id, time) in keys)
            Assert.StartsWith($"text of {id} ", texts[(id, time)], StringComparison.Ordinal);

        /* One statement over the archive: the hot table is empty, so the first statement of the read found nothing and the second is the only scan of files. */
        var scans = ParquetScanOutputs(profiles);
        Assert.Single(scans);

        /* The scan emitted the rows of the three days' ranges and not the rest of the files: the rows between each day's first and last key. */
        long inRanges = 0;
        foreach (var day in keys.GroupBy(k => k.Time.Date))
        {
            string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";
            inRanges += Count($"SELECT count(*) FROM v_query_store_stats WHERE collection_time >= {Ts(day.Min(k => k.Time))} AND collection_time <= {Ts(day.Max(k => k.Time))}");
        }

        var inFiles = Count("SELECT count(*) FROM v_query_store_stats");
        Assert.Equal(Days * 2400, inFiles);
        Assert.InRange(scans[0], 1, inRanges);
        Assert.True(inRanges < inFiles / 2, $"the ranges ({inRanges} rows) are a small part of the files ({inFiles} rows)");

        /* The answer the per-day statements gave: one statement per day over the same view. */
        var perDay = new Dictionary<(long, DateTime), string?>();
        using (var readLock = _duckDb!.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            connection.Open();
            foreach (var day in keys.GroupBy(k => k.Time.Date))
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = LocalDataService.TextByRowSql(day.Select(k => k.Id));
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = ServerId });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = day.Min(k => k.Time) });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = day.Max(k => k.Time) });
                using var reader = cmd.ExecuteReader();
                while (reader.Read())
                    perDay[(reader.GetInt64(0), reader.GetDateTime(1))] = reader.IsDBNull(2) ? null : reader.GetString(2);
            }
        }

        Assert.Equal(perDay.OrderBy(kv => kv.Key.Item1).ToList(),
            texts.OrderBy(kv => kv.Key.CollectionId).Select(kv => KeyValuePair.Create((kv.Key.CollectionId, kv.Key.CollectionTime), kv.Value)).ToList());
    }
}
