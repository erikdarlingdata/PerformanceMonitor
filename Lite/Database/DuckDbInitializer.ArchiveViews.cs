using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

public partial class DuckDbInitializer
{
    /// <summary>
    /// Creates or refreshes views that UNION hot DuckDB tables with archived parquet. Call at startup and after each
    /// archive cycle.
    /// <para>Takes the READ lock (#4262): callers holding no lock would otherwise let this connection outlive a
    /// concurrent <see cref="ResetDatabaseAsync"/> and attach the reopened sentinel to the OLD handle. A caller that
    /// holds the write lock goes straight to <see cref="CreateArchiveViewsCoreAsync"/>. A caller must not hold the read lock:
    /// waiting for the gate with it can deadlock behind a queued writer.</para>
    /// <para>Rebuilds run one after the other (#12954): the loser of a conflict between two would replace a good view with a
    /// table-only one.</para>
    /// </summary>
    public Task CreateArchiveViewsAsync() => RebuildViewsGatedAsync(CreateArchiveViewsCoreAsync);

    /// <summary>
    /// <see cref="CreateArchiveViewsAsync"/> for the end of a pass whose own steps moved <see cref="ArchiveRowsGeneration"/> for the tables
    /// they changed (#13953): a table's number moves here only when its view did not read every file, or reads other name shapes now.
    /// </summary>
    internal Task RefreshArchiveViewsAfterPassAsync() => RebuildViewsGatedAsync(() => RebuildViewsKeepingRowsCoreAsync(null));

    private async Task RebuildViewsGatedAsync(Func<Task> rebuild)
    {
        /* A write-lock holder already excludes every other rebuild. Waiting here would deadlock with a rebuild that waits for the read lock. */
        if (s_dbLock.IsWriteLockHeld)
        {
            await rebuild();
            return;
        }

        await s_archiveViewGate.WaitAsync().ConfigureAwait(false);
        try
        {
            /* Taken after the wait, which can resume on another thread: the lock belongs to the thread that enters it. */
            using var readLock = AcquireReadLock();
            await rebuild();
        }
        finally
        {
            s_archiveViewGate.Release();
        }
    }

    /* Test seam (#4720): invoked at the start of every archive-view rebuild, before the connection opens.
       A test records IsWriteLockHeldForTests in it to see whether the rebuild holds the write lock, or throws
       from it to stand in for a rebuild that fails. */
    internal Action? OnArchiveViewRebuildForTests { get; set; }

    /* Test seam (#12954, #12967): invoked with the rebuild's connection before each try to build a table's view, except the table-only
       fallback. A test holds a rebuild between two views in it, or throws from it to make that try fail. */
    internal Action<DuckDBConnection, string>? BeforeArchiveViewForTests { get; set; }

    /// <summary>
    /// The lock-free body of <see cref="CreateArchiveViewsAsync"/> (#4262), for a caller that already holds the write
    /// lock: <see cref="InitializeCoreAsync"/> and <c>QueryStoreSliceRepairService.PromoteRewrittenFileAsync</c>.
    /// </summary>
    internal async Task CreateArchiveViewsCoreAsync()
    {
        try
        {
            await CreateArchiveViewsBodyAsync();
        }
        catch
        {
            /* The caller changed files before this rebuild, and a later merge does not move the rows numbers for it (#13953). */
            Interlocked.Increment(ref _archiveRowsGeneration);
            throw;
        }

        /* Bumped only after every view is (re)built without an exception escaping, so an answer cached
           from the previous view definitions is never reused against the new ones. */
        BumpArchiveViewGeneration();
    }

    /// <summary>
    /// Rebuilds every view after files were merged, for a caller that holds the write lock (#13953). A merge changes no rows, so
    /// <see cref="ArchiveViewGeneration"/> moves and <see cref="ArchiveRowsGeneration"/> stays. It moves for <paramref name="mergedTable"/> unless
    /// <paramref name="rowsKept"/> and the rebuilt view reads all its files.
    /// </summary>
    internal Task RebuildViewsAfterMergeCoreAsync(string mergedTable, bool rowsKept)
    {
        if (!rowsKept)
        {
            BumpArchiveRows(mergedTable);
        }

        return RebuildViewsKeepingRowsCoreAsync(mergedTable);
    }

    private async Task RebuildViewsKeepingRowsCoreAsync(string? mergedTable)
    {
        var before = ArchivableTables.ToDictionary(t => t, t => _viewSources.GetValueOrDefault(t));
        var rebuilt = false;
        try
        {
            await CreateArchiveViewsBodyAsync();
            rebuilt = true;
            Interlocked.Increment(ref _archiveViewGeneration);
        }
        finally
        {
            /* A view that left files out, before or after, shows other rows now. The merged table's name shapes change with its files. */
            foreach (var table in ArchivableTables)
            {
                var after = _viewSources.GetValueOrDefault(table);
                var sameRows = after is not null && (table == mergedTable ? rebuilt : after == before[table]);
                if (!sameRows)
                {
                    BumpArchiveRows(table);
                }
            }
        }
    }

    /// <summary>Invalidates every cached archive answer of every table: callers that remove rows from a live table, or cannot tell which tables
    /// changed, bump this inside the write lock.</summary>
    internal void BumpArchiveViewGeneration()
    {
        Interlocked.Increment(ref _archiveRowsGeneration);
        Interlocked.Increment(ref _archiveViewGeneration);
    }

    /// <summary><see cref="BumpArchiveViewGeneration"/> for a change of one table's rows (#13953): the kept row answers of the others stay.</summary>
    internal void BumpArchiveViewGeneration(string table)
    {
        BumpArchiveRows(table);
        Interlocked.Increment(ref _archiveViewGeneration);
    }

    /// <summary>Moves <see cref="ArchiveRowsGeneration"/> of <paramref name="table"/> alone, for a merge that may not have kept its rows (#13953).</summary>
    internal void BumpArchiveRows(string table) => _tableRowsGenerations.AddOrUpdate(table, 1, (_, moved) => moved + 1);

    private long _archiveRowsGeneration;
    private readonly ConcurrentDictionary<string, long> _tableRowsGenerations = new();

    /// <summary>
    /// Goes up when rows of <paramref name="table"/> came to or went from what its <c>v_</c> view reads (#13953), and not when its files were
    /// merged. It tags a kept fact about rows (a newest time, a span). What keeps file names or footers uses <see cref="ArchiveViewGeneration"/>.
    /// <para>Sampled before the read, and moved after the change or under its write lock, so an answer read across a change is stale.</para>
    /// </summary>
    internal long ArchiveRowsGeneration(string table)
        => Interlocked.Read(ref _archiveRowsGeneration) + _tableRowsGenerations.GetValueOrDefault(table);

    /// <summary>True when the archive view of <paramref name="table"/> removes copies on a natural key. Such a view can
    /// hide a hot row, so a read of it never swaps the view for the hot table or reasons from the archive's span.</summary>
    internal static bool ArchiveViewDedups(string table) =>
        table == "config_alert_log" || ArchiveViewDedupKeys.ContainsKey(table);

    /// <summary>
    /// Goes up each time the views are rebuilt, a merge's rebuild among them, and each time rows moved. An answer that depends on which files
    /// the archive holds, or on their footers, is valid only for the generation it was read in.
    /// </summary>
    internal long ArchiveViewGeneration => Interlocked.Read(ref _archiveViewGeneration);

    /* The parquet source each table's view was last built over, "" with no files. No entry: the view leaves files out. */
    private readonly ConcurrentDictionary<string, string> _viewSources = new();

    /* The tables whose view was last built without files the archive holds. A table whose view was never built is not here. */
    private readonly ConcurrentDictionary<string, bool> _viewsLeavingFilesOut = new();

    /// <summary>False when the <c>v_</c> view of <paramref name="table"/> does not read all of <paramref name="globs"/>: it leaves files out
    /// (#12596, or the table-only fallback), or the table's first file came after it. A read of the files can then see rows the pages do not show.</summary>
    internal bool ArchiveViewReads(string table, List<string> globs)
        => _viewSources.TryGetValue(table, out var source) && source == (globs.Count == 0 ? "" : ParquetSourceSql(globs));

    /// <summary>True when a read of <paramref name="table"/> keeps the <c>v_</c> view and never lists files itself: the view removes copies, or it was
    /// built without the files that cannot be read (#12596), which a list of the folder would open again (#14192).</summary>
    private bool ArchiveReadKeepsTheView(string table) => ArchiveViewDedups(table) || _viewsLeavingFilesOut.ContainsKey(table);

    private async Task CreateArchiveViewsBodyAsync()
    {
        /* Runs before anything else, on the caller's thread: a test reads the lock state here, or throws to
           stand in for a rebuild that fails (#4720). Production leaves it null. */
        OnArchiveViewRebuildForTests?.Invoke();

        using var connection = CreateConnection();
        await connection.OpenAsync();

        /* This fresh connection must see every table InitializeAsync just created. If it sees none,
           the reset left an empty database — surface it loudly rather than only failing per-table below. */
        using (var tableCountCmd = connection.CreateCommand())
        {
            tableCountCmd.CommandText = "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'main'";
            var tableCount = Convert.ToInt64(await tableCountCmd.ExecuteScalarAsync());
            if (tableCount == 0)
                _logger?.LogError("Archive-view refresh opened a database with no tables — the reset did not persist the schema; collectors will fail until restart");
            else
                _logger?.LogInformation("Archive-view refresh sees {Count} tables", tableCount);
        }

        /* #9241: the vh_ views first, because a v_ view over a diverted table reads the hot rows through its vh_ view. A vh_ view that
           cannot be built (the digest column is missing after a failed add, which the next start retries) leaves that table's v_ view to
           the table-only fallback below, which reads the inline text. */
        foreach (var dimTable in LiteTextDimensions.All.Select(d => d.Table).Distinct())
        {
            try
            {
                using var vhCmd = connection.CreateCommand();
                vhCmd.CommandText = LiteTextDimensions.CreateViewSql(dimTable);
                await vhCmd.ExecuteNonQueryAsync();
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Failed to create the text view {View}; v_{Table} reads the table's inline text only", LiteTextDimensions.ViewName(dimTable), dimTable);
            }
        }

        foreach (var table in ArchivableTables)
        {
            await BuildTableViewAsync(connection, table);
        }

        _logger?.LogDebug("Archive views created/refreshed for {Count} tables", ArchivableTables.Length);
    }

    /// <summary>
    /// Rebuilds the <c>v_</c> view of one table when it does not read the files the table has now (#13367): its first archive file, or the
    /// first of a name shape. For a caller that holds the write lock and has just added a file or removed the rows a file covers.
    /// </summary>
    internal async Task RefreshArchiveViewIfStaleCoreAsync(string table)
    {
        if (ArchiveViewReads(table, ArchiveParquetGlobs(table))) return;

        using var connection = CreateConnection();
        await connection.OpenAsync();
        await BuildTableViewAsync(connection, table);
        BumpArchiveViewGeneration(table);
    }

    private async Task BuildTableViewAsync(DuckDBConnection connection, string table)
    {
        var hasParquetFiles = false;
        /* The hot rows of the table: its vh_ view when a text column is diverted (#9241), else the table itself. */
        var hot = LiteTextDimensions.HotSource(table);

        /* #12967: an archive file held for a moment (a virus scanner, a backup) fails a build and can be read right after it, so the
           build gets a second try before the archived rows are given up. */
        Exception? failure = null;
        for (var attempt = 1; attempt <= 2; attempt++)
        {
            try
            {
                var parquetGlobs = ArchiveParquetGlobs(table);
                hasParquetFiles = parquetGlobs.Count > 0;
                var source = hasParquetFiles ? ParquetSourceSql(parquetGlobs) : "";

                await BuildViewAsync(connection, table, hasParquetFiles
                    ? ArchiveViewSql(table, hot, source)
                    : TableOnlyViewSql(table, hot));
                _viewSources[table] = source;
                _viewsLeavingFilesOut.TryRemove(table, out _);
                failure = null;
                break;
            }
            catch (Exception ex)
            {
                _viewSources.TryRemove(table, out _);
                _viewsLeavingFilesOut[table] = true;
                failure = ex;
            }

            if (hasParquetFiles && await TryCreateViewOverReadableFilesAsync(connection, table, hot))
            {
                failure = null;
                break;
            }
        }

        if (failure is null) return;

        /* Schema mismatch between hot table and old parquet — fall back to table-only view */
        _logger?.LogWarning(failure, "Failed to create archive view for {Table}, using table-only view", table);
        try
        {
            try
            {
                /* #12596: the same hot relation as the normal view, so the current rows keep the text a vh_ view resolves. */
                await CreateTableOnlyViewAsync(connection, table, hot);
            }
            catch (Exception hotEx) when (hot != table)
            {
                /* The vh_ view could not be built (logged above): the table's inline text is all there is. */
                _logger?.LogDebug(hotEx, "Could not build v_{Table} over {Source}", table, hot);
                await CreateTableOnlyViewAsync(connection, table, table);
            }

            if (hasParquetFiles)
            {
                _logger?.LogWarning(
                    "Archive view v_{Table} was built table-only while parquet files exist for it: archived rows are invisible to queries and to the collectors' watermark fallback until the view is rebuilt",
                    table);
            }
        }
        catch (Exception fallbackEx)
        {
            _logger?.LogError(fallbackEx, "Failed to create fallback view for {Table}", table);
        }
    }

    private async Task BuildViewAsync(DuckDBConnection connection, string table, string sql)
    {
        BeforeArchiveViewForTests?.Invoke(connection, table);

        using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync();
    }

    /* The view of a table's hot rows and its archived rows. */
    private static string ArchiveViewSql(string table, string hot, string parquetSource)
    {
        if (table == "config_alert_log")
        {
            return $@"CREATE OR REPLACE VIEW v_{table} AS
SELECT *, 'live' AS source FROM {hot}
UNION ALL BY NAME
SELECT *, 'archive' AS source FROM read_parquet({parquetSource}, union_by_name=true) p
WHERE NOT EXISTS (
    SELECT 1 FROM dismissed_archive_alerts d
    WHERE d.alert_time = p.alert_time
    AND   d.server_id  = p.server_id
    AND   d.metric_name = p.metric_name
)";
        }

        if (ArchiveViewDedupKeys.TryGetValue(table, out var dedupKey))
        {
            /* Dedup the hot∪parquet union on the server-side natural key: an event re-collected after the 512MB
               emergency reset is still in parquet and must appear once. QUALIFY keeps the newest-collected copy,
               or the earliest for a table in ArchiveViewDedupKeepsEarliest. */
            return $@"CREATE OR REPLACE VIEW v_{table} AS
SELECT *
FROM
(
    SELECT * FROM {hot}
    UNION ALL BY NAME
    SELECT * FROM read_parquet({parquetSource}, union_by_name=true)
)
QUALIFY ROW_NUMBER() OVER (PARTITION BY {dedupKey} ORDER BY collection_time {(ArchiveViewDedupKeepsEarliest.Contains(table) ? "ASC" : "DESC")}) = 1";
        }

        return $"CREATE OR REPLACE VIEW v_{table} AS SELECT * FROM {hot} UNION ALL BY NAME SELECT * FROM read_parquet({parquetSource}, union_by_name=true)";
    }

    /* The view of a table with no parquet in it. */
    private static string TableOnlyViewSql(string table, string source) =>
        table == "config_alert_log"
            ? $"CREATE OR REPLACE VIEW v_{table} AS SELECT *, 'live' AS source FROM {source}"
            : $"CREATE OR REPLACE VIEW v_{table} AS SELECT * FROM {source}";

    private static async Task CreateTableOnlyViewAsync(DuckDBConnection connection, string table, string source)
    {
        using var command = connection.CreateCommand();
        command.CommandText = TableOnlyViewSql(table, source);
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// #12596: one unreadable file fails a read of its whole glob. The view is then built over a list of the files that can be
    /// read, so the bad one costs only its own rows. False when every file can be read (the failure has another cause) or
    /// none can. A list does not see a file that arrives before the next rebuild, and every step that removes a file rebuilds
    /// the views under the same write lock.
    /// </summary>
    private async Task<bool> TryCreateViewOverReadableFilesAsync(DuckDBConnection connection, string table, string hot)
    {
        List<ArchiveFileStamp> files;
        try
        {
            files = ArchiveParquetFiles(table);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger?.LogDebug(ex, "Could not list the archive files of {Table}", table);
            return false;
        }

        var readable = new List<string>();
        var unreadable = new List<string>();
        foreach (var file in files)
        {
            try
            {
                using var probe = connection.CreateCommand();
                probe.CommandText = $"SELECT * FROM read_parquet({ParquetSourceSql([file.Path])}) LIMIT 0";
                await probe.ExecuteNonQueryAsync();
                readable.Add(file.Path);
            }
            catch (Exception ex)
            {
                _logger?.LogDebug(ex, "Could not read archive file {File}", file.Name);
                unreadable.Add(file.Name);
            }
        }

        if (readable.Count == 0 || unreadable.Count == 0) return false;

        try
        {
            await BuildViewAsync(connection, table, ArchiveViewSql(table, hot, ParquetSourceSql(readable)));
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Could not build v_{Table} over its readable archive files", table);
            return false;
        }

        _logger?.LogError(
            "Archive files of {Table} cannot be read, so their rows are missing from every page and tool until they are repaired or moved away: {Files}",
            table, string.Join(", ", unreadable));
        return true;
    }

    /// <summary>
    /// Escapes single quotes in a file path for safe interpolation into DuckDB SQL.
    /// DuckDB does not support parameterized paths in read_parquet() or COPY TO.
    /// </summary>
    internal static string EscapeSqlPath(string path) => path.Replace("'", "''");

    /// <summary>
    /// The globs an archive view reads a table's parquet through, limited to those that match a file now, because a
    /// glob matching nothing fails <c>read_parquet</c> at bind: <c>{prefix}_{table}.parquet</c> and compaction's
    /// <c>{month}_{table}_ptNNN.parquet</c>. Globs, not file lists, so files added or removed between refreshes show.
    /// </summary>
    internal List<string> ArchiveParquetGlobs(string table)
    {
        var globs = new List<string>();
        if (!Directory.Exists(_archivePath))
        {
            return globs;
        }

        /* MatchType.Simple: '?' is exactly one character, as it is in DuckDB's glob. The default Win32
           matching lets a run of '?' match fewer characters before the extension, which would include the
           part glob for a name DuckDB's glob then does not match. */
        var exact = new EnumerationOptions { MatchType = MatchType.Simple, MatchCasing = MatchCasing.CaseInsensitive, AttributesToSkip = 0 };
        foreach (var pattern in new[] { $"*_{table}.parquet", $"*_{table}_pt???.parquet" })
        {
            if (Directory.EnumerateFiles(_archivePath, pattern, exact).Any())
            {
                globs.Add(Path.Combine(_archivePath, pattern).Replace("\\", "/"));
            }
        }

        return globs;
    }

    /* The read_parquet source argument for one or more globs: a quoted string for one, a list for several. */
    internal static string ParquetSourceSql(List<string> globs) =>
        globs.Count == 1
            ? $"'{EscapeSqlPath(globs[0])}'"
            : "[" + string.Join(", ", globs.Select(g => $"'{EscapeSqlPath(g)}'")) + "]";
}
