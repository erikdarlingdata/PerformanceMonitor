/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14293: the Parquet files of the object usage day sums, on real files in a folder whose name has a quote and a space.</summary>
public sealed class ObjectUsageDayFilesTests : IDisposable
{
    private const int Server = 7;
    private const string Print = "00000000000000aa";
    private static readonly DateOnly Day = new(2026, 1, 10);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_O'Neil Pat_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly string _archive;
    private readonly DuckDBConnection _connection = new("DataSource=:memory:");

    public ObjectUsageDayFilesTests()
    {
        _archive = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archive);
        _connection.Open();
        Exec(@"CREATE TABLE src (server_id INTEGER, collection_time TIMESTAMP, interval_start_time_utc TIMESTAMP, first_execution_time TIMESTAMP,
last_execution_time TIMESTAMP, database_name VARCHAR, query_id BIGINT, plan_id BIGINT, runtime_stats_interval_id BIGINT, execution_type_desc VARCHAR,
replica_role VARCHAR, module_name VARCHAR, execution_count BIGINT, query_text VARCHAR)");
    }

    public void Dispose()
    {
        _connection.Dispose();
        try
        {
            Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private string Folder => ObjectUsageDayFiles.FolderFor(_archive, Server);

    private void Exec(string sql)
    {
        using var command = _connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static List<string> Rows(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        var rows = new List<string>();
        while (reader.Read())
        {
            rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? "NULL" : reader.GetValue(i).ToString())));
        }

        return rows;
    }

    private static string Quoted(string path) => "'" + path.Replace("\\", "/").Replace("'", "''") + "'";

    /// <summary>One snapshot of interval <paramref name="interval"/>, collected <paramref name="hour"/> hours into the day.</summary>
    private void Snapshot(DateOnly day, int hour, long queryId, long interval, long executions, string? text, string? module, int server = Server, string database = "db")
    {
        string Sql(string? value) => value is null ? "NULL" : "'" + value.Replace("'", "''") + "'";
        var start = $"TIMESTAMP '{day:yyyy-MM-dd} 00:00:00'";
        Exec($"INSERT INTO src VALUES ({server}, {start} + INTERVAL {hour} HOUR, {start}, {start}, {start} + INTERVAL {hour} HOUR, {Sql(database)}, {queryId}, 1, {interval}, 'Regular', NULL, {Sql(module)}, {executions}, {Sql(text)})");
    }

    private ObjectUsageDayFiles.DayWrite Copy(DateOnly day, string print = Print)
    {
        var write = ObjectUsageDayFiles.Begin(_archive, Server, day, print);
        ObjectUsageDayFiles.CopyNewTexts(_connection, "(SELECT * FROM src)", write);
        ObjectUsageDayFiles.CopyDay(_connection, "(SELECT * FROM src)", write);
        return write;
    }

    private void Build(DateOnly day, string print = Print) => ObjectUsageDayFiles.Commit(Copy(day, print), logger: null);

    private ObjectUsageDayFiles.Listing Listed() => ObjectUsageDayFiles.ListServer(_archive, Server);

    private List<string> Texts() => Listed().Texts
        .SelectMany(t => Rows(_connection, $"SELECT query_text FROM read_parquet({Quoted(t.Path)})"))
        .OrderBy(t => t, StringComparer.Ordinal).ToList();

    [Fact]
    public void ADayRoundTrips()
    {
        /* The newest snapshot of an interval counts, under its newest text, and its older text keeps a row with no executions. */
        Snapshot(Day, 1, 1, 100, 5, "select 'old'", "dbo.p");
        Snapshot(Day, 2, 1, 100, 9, "select 'new'", "dbo.p");
        Snapshot(Day, 3, 1, 101, 4, "select 'new'", "dbo.p");
        Snapshot(Day, 3, 2, 102, 3, null, "Adhoc");
        Snapshot(Day, 3, 3, 103, 50, "select 'other server'", "dbo.x", server: 8);
        Snapshot(Day.AddDays(1), 3, 4, 104, 60, "select 'other day'", "dbo.y");
        Build(Day);

        var file = Assert.Single(Listed().Days).Value;
        Assert.Equal((Day, Print, false), (file.Day, file.Fingerprint, file.IsMarker));
        Assert.Equal(
            ["dbo.p|db|NULL|NULL|13|3", "NULL|db|1|select 'new'|13|3", "NULL|db|1|select 'old'|NULL|NULL", "NULL|db|2|NULL|3|3"],
            Rows(_connection, $@"SELECT d.module_name, d.database_name, d.query_id, t.query_text, d.executions, hour(d.last_execution_time)
FROM read_parquet({Quoted(file.Path)}) AS d LEFT JOIN read_parquet({Quoted(Assert.Single(Listed().Texts).Path)}) AS t ON t.text_hash = d.text_hash
WHERE d.module_name IS NOT NULL OR d.has_text = (d.text_hash IS NOT NULL)
ORDER BY d.module_name NULLS LAST, d.query_id, t.query_text"));
        Assert.Equal(["select 'new'", "select 'old'"], Texts());
    }

    [Fact]
    public void ALaterDayWritesOnlyTheTextsItsMonthLacks()
    {
        Snapshot(Day, 1, 1, 100, 5, "a", null);
        Snapshot(Day.AddDays(1), 1, 1, 101, 5, "a", null);
        Snapshot(Day.AddDays(1), 1, 2, 102, 5, "b", null);
        Snapshot(Day.AddDays(2), 1, 2, 103, 5, "b", null);
        Snapshot(Day.AddMonths(1), 1, 1, 104, 5, "a", null);

        Build(Day);
        Build(Day.AddDays(1));
        Assert.Equal(["a", "b"], Texts());
        Build(Day.AddDays(2));
        Assert.Equal(2, Listed().Texts.Count);
        Build(Day.AddMonths(1));

        Assert.Equal(["a", "a", "b"], Texts());
        Assert.Equal(4, Listed().Days.Count);
        Assert.DoesNotContain(Directory.GetFiles(Folder), f => f.EndsWith(ObjectUsageDayFiles.TempSuffix, StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AStopBeforeEitherMoveIsFinishedByTheNextWrite(bool textsMoved)
    {
        Snapshot(Day, 1, 1, 100, 5, "a", "dbo.p");
        var stopped = Copy(Day);
        if (textsMoved)
        {
            ObjectUsageDayFiles.MoveTexts(stopped);
        }

        Assert.Empty(Listed().Days);
        Assert.Equal(textsMoved ? 1 : 2, ObjectUsageDayFiles.DeleteTemps(_archive, logger: null));

        Build(Day);

        Assert.Single(Listed().Days);
        Assert.Equal(["a"], Texts());
        Assert.Equal(2, Directory.GetFiles(Folder).Length);
    }

    [Fact]
    public void ASweepTakesOnlyWhatMayGo_AndAnOpenFileAtTheNextSweep()
    {
        var aged = Day.AddMonths(-1);
        Snapshot(aged, 1, 1, 100, 5, "a", null);
        Snapshot(Day, 1, 1, 101, 5, "a", null);
        Build(aged);
        Build(Day);
        ObjectUsageDayFiles.WriteMarker(_archive, Server, Day.AddDays(1), Print);
        var otherToken = Path.Combine(Folder, $"{Day:yyyyMMdd}.{Print}.{Print}.v0-00000000.parquet");
        File.WriteAllText(otherToken, "");
        var agedPath = Listed().Days[(aged, Print)].Path;
        int Sweep(DateOnly firstKept) => ObjectUsageDayFiles.Sweep(
            _archive, Server, d => d.Day < firstKept, month => month.AddMonths(1) <= firstKept, logger: null);

        using (new FileStream(agedPath, FileMode.Open, FileAccess.Read, FileShare.Read))
        {
            Assert.Equal(2, Sweep(Day));
            Assert.True(File.Exists(agedPath));
        }

        Assert.Equal(1, Sweep(Day));
        Assert.Equal([Day, Day.AddDays(1)], Listed().Days.Keys.Select(k => k.Day).Order());
        Assert.Equal(ObjectUsageDayFiles.MonthOf(Day), Assert.Single(Listed().Texts).Month);

        Assert.Equal([Server], ObjectUsageDayFiles.ServersWithFolder(_archive));
        Assert.Equal(3, Sweep(Day.AddYears(1)));
        Assert.Empty(ObjectUsageDayFiles.ServersWithFolder(_archive));
    }

    [Fact]
    public void TheNewestFileOfADayAndFingerprintIsListed()
    {
        Snapshot(Day, 1, 1, 100, 5, "a", null);
        ObjectUsageDayFiles.WriteMarker(_archive, Server, Day, Print);
        Assert.True(Listed().Days[(Day, Print)].IsMarker);
        Build(Day);
        Build(Day, "00000000000000bb");

        Assert.False(Listed().Days[(Day, Print)].IsMarker);
        Assert.Equal(2, Listed().Days.Count);
        Assert.Equal(1, ObjectUsageDayFiles.Sweep(_archive, Server, _ => false, _ => false, logger: null));
        Assert.Equal(2, Listed().Days.Count);
    }

    [Fact]
    public void DeleteUnreadableTakesOnlyDamagedFiles_AndNothingWhenCancelled()
    {
        Snapshot(Day, 1, 1, 100, 5, "a", "dbo.p");
        Snapshot(Day.AddDays(1), 1, 1, 101, 5, "a", "dbo.p");
        Build(Day);
        Build(Day.AddDays(1));
        var damaged = Listed().Days[(Day, Print)].Path;
        /* The footer stays whole: only a read of the values finds the damage. */
        var bytes = File.ReadAllBytes(damaged);
        Array.Fill(bytes, (byte)0xFF, 4, 60);
        File.WriteAllBytes(damaged, bytes);
        var paths = Directory.GetFiles(Folder).Append(Path.Combine(Folder, "gone.parquet")).ToList();

        Assert.Throws<OperationCanceledException>(() => ObjectUsageDayFiles.DeleteUnreadable(paths, logger: null, new CancellationToken(canceled: true)));
        Assert.True(File.Exists(damaged));

        Assert.Equal(1, ObjectUsageDayFiles.DeleteUnreadable(paths, logger: null, TestContext.Current.CancellationToken));
        Assert.Equal(Day.AddDays(1), Assert.Single(Listed().Days).Key.Day);
        Assert.Single(Listed().Texts);

        Assert.Equal(1, ObjectUsageDayFiles.DeleteDaysOfMonth(_archive, Server, ObjectUsageDayFiles.MonthOf(Day), logger: null));
        Assert.Empty(Listed().Days);
    }

    [Fact]
    public async Task AnArchiveViewReturnsTheSameRowsBesideTheFiles()
    {
        using var store = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        await store.InitializeFromTemplateAsync();
        List<string> Read(params string[] statements)
        {
            using var readLock = store.AcquireReadLock();
            using var connection = store.CreateConnection();
            connection.Open();
            foreach (var sql in statements)
            {
                using var command = connection.CreateCommand();
                command.CommandText = sql;
                command.ExecuteNonQuery();
            }

            return Rows(connection, "SELECT collection_id, query_id, execution_count FROM v_query_store_stats ORDER BY ALL");
        }

        string Insert(int id) => $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, module_name, execution_count, query_text)
VALUES ({id}, TIMESTAMP '{Day:yyyy-MM-dd} 0{id}:00:00', {Server}, 'S', 'db', {id}, 1, 'dbo.p', {id}, 'select {id}')";
        Read(Insert(1), $"COPY query_store_stats TO {Quoted(Path.Combine(_archive, "20260111_000000_query_store_stats.parquet"))} (FORMAT PARQUET)", "DELETE FROM query_store_stats", Insert(2));
        await store.CreateArchiveViewsAsync();
        var before = Read();
        Assert.Equal(2, before.Count);

        using (store.AcquireReadLock())
        using (var connection = store.CreateConnection())
        {
            connection.Open();
            var write = ObjectUsageDayFiles.Begin(_archive, Server, Day, Print);
            ObjectUsageDayFiles.CopyNewTexts(connection, "v_query_store_stats", write);
            ObjectUsageDayFiles.CopyDay(connection, "v_query_store_stats", write);
            ObjectUsageDayFiles.Commit(write, logger: null);
        }

        await store.CreateArchiveViewsAsync();
        Assert.Equal(before, Read());
        Assert.Equal(["select 1", "select 2"], Texts());
    }
}
