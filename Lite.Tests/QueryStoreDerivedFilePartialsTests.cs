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
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10263: the pass that keeps the partials beside the derived files. A kill between the partial's write and its move leaves a temp that the
/// next pass removes, the partial of a derived file that was replaced goes with it, and a partial that cannot be built is counted while its
/// derived file stays. Every test runs on a temp folder; the partials are the files in the <c>pa</c> folder of the derived folder.
/// </summary>
public sealed class QueryStoreDerivedFilePartialsTests : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly string _archive;
    private readonly DuckDbInitializer _duckDb;

    public QueryStoreDerivedFilePartialsTests()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _archive = _duckDb.ArchivePath;
        Directory.CreateDirectory(_archive);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
            {
                Directory.Delete(_tempDir, recursive: true);
            }
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private const string Columns =
        "server_id INTEGER, database_name VARCHAR, query_id BIGINT, plan_id BIGINT, replica_role VARCHAR, runtime_stats_interval_id BIGINT, " +
        "first_execution_time TIMESTAMP, execution_type_desc VARCHAR, collection_time TIMESTAMP, execution_count BIGINT, collection_id BIGINT, " +
        "query_plan_hash VARCHAR, avg_cpu_time_us BIGINT, avg_duration_us BIGINT, avg_rowcount BIGINT, last_execution_time TIMESTAMP, " +
        "is_forced_plan BOOLEAN, force_failure_count BIGINT";

    private static string Row(long query, long interval, string collected, long count, long cid, long cpu, string lastExecution) =>
        $"(1, 'db1', {query}, 1, NULL, {interval}, TIMESTAMP '2026-10-01 00:00:00', 'Regular', TIMESTAMP '{collected}', {count}, {cid}, 'h{cid}', {cpu}, 5, 6, " +
        $"TIMESTAMP '{lastExecution}', false, 0)";

    private string WriteSource(string fileName, params string[] rows)
    {
        var path = Path.Combine(_archive, fileName).Replace("\\", "/");
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"CREATE TABLE s ({Columns}); INSERT INTO s VALUES {string.Join(", ", rows)}; COPY s TO '{path}' (FORMAT PARQUET)";
        cmd.ExecuteNonQuery();
        return path;
    }

    private List<string> PartialFiles() =>
        Directory.Exists(QueryStoreDerivedFiles.PartialFolderFor(_archive))
            ? Directory.GetFiles(QueryStoreDerivedFiles.PartialFolderFor(_archive)).Select(Path.GetFileName).Cast<string>().OrderBy(f => f, StringComparer.Ordinal).ToList()
            : [];

    private Task<QueryStoreDerivedFiles.ReconcileResult> PassAsync(Action<string>? beforePartialMove = null) =>
        QueryStoreDerivedFiles.ReconcileAsync(_archive, null, CancellationToken.None, null, null, beforePartialMove);

    /// <summary>
    /// A process that dies after a partial's build wrote its temp and before the move leaves a temp and no partial, so the reader takes the
    /// derived file's rows. The next pass removes the temp and builds the partial.
    /// </summary>
    [Fact]
    public async Task AKillBeforeThePartialMoves_LeavesATemp_AndTheNextPassRemovesItAndBuildsThePartial()
    {
        WriteSource("202610_query_store_stats.parquet", Row(1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));

        await Assert.ThrowsAsync<ArchiveService.SimulatedKillException>(
            () => PassAsync(beforePartialMove: _ => throw new ArchiveService.SimulatedKillException()));

        var temp = Assert.Single(PartialFiles());
        Assert.EndsWith(QueryStoreDerivedFiles.TempSuffix, temp, StringComparison.Ordinal);

        var result = await PassAsync();

        Assert.Equal(0, result.Built);
        Assert.Equal(1, result.PartialsSwept);
        Assert.Equal(1, result.PartialsBuilt);
        Assert.EndsWith(".parquet", Assert.Single(PartialFiles()), StringComparison.Ordinal);
    }

    /// <summary>A derived file whose source was rewritten is a different file, and the partial built for the one it replaced is swept with it.</summary>
    [Fact]
    public async Task AReplacedDerivedFile_TakesItsPartialWithIt_AtTheNextPass()
    {
        var source = WriteSource("202610_query_store_stats.parquet", Row(1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        await PassAsync();
        var oldPartial = Assert.Single(PartialFiles());

        File.Delete(source);
        WriteSource("202610_query_store_stats.parquet",
            Row(1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"),
            Row(1, 10, "2026-10-02 10:00:00", 6, 2, 200, "2026-10-02 09:50:00"));

        var result = await PassAsync();

        Assert.Equal(1, result.Built);
        Assert.Equal(1, result.Swept);
        Assert.Equal(1, result.PartialsSwept);
        Assert.Equal(1, result.PartialsBuilt);
        Assert.NotEqual(oldPartial, Assert.Single(PartialFiles()));
    }

    /// <summary>A derived row of the same shape as <see cref="Row"/> with no plan hash.</summary>
    private static string RowWithoutHash(long query, long interval, string collected, long count, long cid, long cpu, string lastExecution) =>
        $"(1, 'db1', {query}, 1, NULL, {interval}, TIMESTAMP '2026-10-01 00:00:00', 'Regular', TIMESTAMP '{collected}', {count}, {cid}, NULL, {cpu}, 5, 6, " +
        $"TIMESTAMP '{lastExecution}', false, 0)";

    /// <summary>
    /// The aggregate row of a plan's partial carries the time and hash of the newest row that has a hash: a newer row with no hash does not
    /// move the time, so the time stays the one the hash was collected at and the best of the parts' bests is the row the plain read picks.
    /// </summary>
    [Fact]
    public async Task TheAggregateRowOfAPlan_CarriesTheTimeOfTheNewestRowThatHasAHash()
    {
        /* The first and last rows are the file's edges (unclaimed); the two rows between them are claimed slots of one plan. */
        WriteSource("202610_query_store_stats.parquet",
            Row(99, 1, "2026-10-01 08:00:00", 5, 1, 100, "2026-10-01 07:50:00"),
            Row(7, 2, "2026-10-01 10:00:00", 5, 2, 100, "2026-10-01 09:50:00"),
            RowWithoutHash(7, 3, "2026-10-01 11:00:00", 5, 3, 100, "2026-10-01 10:50:00"),
            Row(99, 4, "2026-10-01 12:00:00", 5, 4, 100, "2026-10-01 11:50:00"));
        await PassAsync();
        var partial = Path.Combine(QueryStoreDerivedFiles.PartialFolderFor(_archive), Assert.Single(PartialFiles())).Replace("\\", "/");

        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText =
            $"SELECT pt, ph, n FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(partial)}') WHERE kind = {QueryStoreDerivedFiles.AggregateKind} AND query_id = 7";
        using var reader = cmd.ExecuteReader();

        Assert.True(reader.Read(), "the partial has no aggregate row of the plan");
        Assert.Equal(2, Convert.ToInt64(reader.GetValue(2)));
        Assert.Equal("h2", reader.GetString(1));
        Assert.Equal(new DateTime(2026, 10, 1, 9, 50, 0), reader.GetDateTime(0));
        Assert.False(reader.Read(), "the partial has more than one aggregate row of the plan");
    }

    /// <summary>A partial of the retired version (<c>pa2</c>) is an orphan no derived file names: the pass sweeps it and leaves the current partial.</summary>
    [Fact]
    public async Task APartialOfARetiredVersion_IsSweptAsAnOrphan_AtTheNextPass()
    {
        WriteSource("202610_query_store_stats.parquet", Row(1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        await PassAsync();
        var current = Assert.Single(PartialFiles());
        var retired = current.Replace("." + QueryStoreDerivedFiles.PartialVersion + ".parquet", ".pa2.parquet", StringComparison.Ordinal);
        Assert.NotEqual(current, retired);
        File.WriteAllBytes(Path.Combine(QueryStoreDerivedFiles.PartialFolderFor(_archive), retired), [1, 2, 3]);
        Assert.Equal(2, PartialFiles().Count);

        var result = await PassAsync();

        Assert.Equal(1, result.PartialsSwept);
        Assert.Equal(0, result.PartialsBuilt);
        Assert.Equal(current, Assert.Single(PartialFiles()));
    }

    /// <summary>
    /// A derived file that cannot be read (overwritten or cut short) has a partial that cannot be built: the pass counts the failure, sweeps
    /// the partial built for the earlier content, leaves the derived file where it is, and goes on to build the partial of the next one.
    /// </summary>
    [Fact]
    public async Task AFailedPartialBuild_IsCounted_AndThePassBuildsTheNextOne()
    {
        WriteSource("202610_query_store_stats.parquet", Row(1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        WriteSource("202611_query_store_stats.parquet", Row(2, 11, "2026-11-01 10:00:00", 6, 2, 200, "2026-11-01 09:50:00"));
        await PassAsync();
        var derived = Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(_archive), "*.parquet").OrderBy(f => f, StringComparer.Ordinal).ToList();
        Assert.Equal(2, derived.Count);
        Assert.Equal(2, PartialFiles().Count);

        var next = QueryStoreDerivedFiles.PartialPathFor(_archive, derived[1])!;
        File.Delete(next);
        File.WriteAllBytes(derived[0], Enumerable.Range(0, 257).Select(i => (byte)(i % 251)).ToArray());

        var result = await PassAsync();

        Assert.Equal(1, result.PartialsFailed);
        Assert.Equal(1, result.PartialsBuilt);
        Assert.Equal(1, result.PartialsSwept);
        Assert.True(File.Exists(derived[0]));
        Assert.Equal(Path.GetFileName(next), Assert.Single(PartialFiles()));
    }
}
