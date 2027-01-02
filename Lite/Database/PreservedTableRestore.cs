using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// The restore marker and the conflict-ignoring restore of the configuration and state tables that survive a database reset.
/// The in-process reset and the startup recovery both use it, so a restore repeated after a crash matches the first.
/// </summary>
internal static class PreservedTableRestore
{
    /// <summary>
    /// Lives at the top of the archive folder. Line 1 is the preserve directory's name (relative to the archive folder).
    /// An optional <c>identity:</c> line carries the database file's identity at the time of the copy, and each
    /// <c>promoted:</c> line names an archive file the reset promoted. Every other line is a table whose rows are in
    /// <c>{directory}/{table}.parquet</c>. A marker with no identity line is the legacy format.
    /// </summary>
    internal const string RestoreMarkerFileName = "archive_restore_pending.txt";

    /// <summary>
    /// Prefix of the directory under the archive folder that holds the preserved parquet files. Archive scans read
    /// the folder's top level only, so a subdirectory is never taken for archive data.
    /// </summary>
    internal const string PreserveDirectoryPrefix = "pm_preserve_";

    /// <summary>
    /// The marker's in-progress name. It must not end in <c>.tmp</c>: the archive recovery deletes top-level
    /// <c>*.tmp</c> files.
    /// </summary>
    internal const string RestoreMarkerWritingFileName = RestoreMarkerFileName + ".writing";

    /// <summary>
    /// The tables with no primary key, where a conflict-ignoring insert cannot skip duplicates, and the NOT NULL columns that
    /// tell a row already there.
    /// </summary>
    private static readonly Dictionary<string, string[]> KeylessTables = new(StringComparer.Ordinal)
    {
        ["dismissed_archive_alerts"] = ["alert_time", "server_id", "metric_name"],
        ["mcp_slow_calls"] = ["call_time", "tool", "outcome", "total_ms", "response_bytes"]
    };

    /// <summary>The table that holds both a user's overrides and the defaults the alert sweep seeds.</summary>
    internal const string ExpectedStateTable = "config_database_state_expected";

    /// <summary>
    /// The reset's export marker, at the top of the archive folder: it names the archive files a reset wrote
    /// before it empties the database. Its presence means the reset has not started.
    /// </summary>
    internal const string ResetExportMarkerFileName = "archive_reset_pending.txt";

    /// <summary>Prefix of the marker line that carries the database file's identity.</summary>
    internal const string IdentityLinePrefix = "identity:";

    /// <summary>Prefix of a marker line that names one promoted archive file.</summary>
    internal const string PromotedLinePrefix = "promoted:";

    /// <summary>
    /// Writes the marker atomically: the full content goes to a side file first, then a rename replaces the
    /// marker, so a reader sees no marker or a complete one, never a partial one.
    /// </summary>
    internal static void WriteMarker(string archivePath, string dirName, IEnumerable<string> tables,
        string identity, IEnumerable<string> promotedNames)
    {
        var writingPath = Path.Combine(archivePath, RestoreMarkerWritingFileName);
        var markerPath = Path.Combine(archivePath, RestoreMarkerFileName);
        var lines = new[] { dirName, IdentityLinePrefix + identity }
            .Concat(promotedNames.Select(n => PromotedLinePrefix + n))
            .Concat(tables);
        /* Flushed to disk before the rename: the rename is atomic against a kill, and the flush keeps a power
           loss from leaving a renamed marker with no content. */
        using (var stream = new FileStream(writingPath, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            using (var writer = new StreamWriter(stream, new System.Text.UTF8Encoding(false), 1024, leaveOpen: true))
            {
                foreach (var line in lines) writer.WriteLine(line);
            }
            stream.Flush(flushToDisk: true);
        }
        File.Move(writingPath, markerPath, overwrite: true);
    }

    /// <summary>
    /// Reads the marker. False when there is none, or when it names no directory. <paramref name="identity"/> is
    /// null for the legacy format (no identity line).
    /// </summary>
    internal static bool TryReadMarker(string archivePath, out string dirName, out IReadOnlyList<string> tables,
        out string? identity, out IReadOnlyList<string> promotedNames)
    {
        dirName = string.Empty;
        tables = Array.Empty<string>();
        identity = null;
        promotedNames = Array.Empty<string>();
        var markerPath = Path.Combine(archivePath, RestoreMarkerFileName);
        if (!File.Exists(markerPath)) return false;

        var lines = File.ReadAllLines(markerPath)
            .Select(l => l.Trim())
            .Where(l => l.Length > 0)
            .ToList();
        if (lines.Count == 0) return false;

        dirName = lines[0];
        var tableLines = new List<string>();
        var promoted = new List<string>();
        foreach (var line in lines.Skip(1))
        {
            if (line.StartsWith(IdentityLinePrefix, StringComparison.Ordinal))
                identity = line.Substring(IdentityLinePrefix.Length).Trim();
            else if (line.StartsWith(PromotedLinePrefix, StringComparison.Ordinal))
                promoted.Add(line.Substring(PromotedLinePrefix.Length).Trim());
            else
                tableLines.Add(line);
        }
        if (string.IsNullOrEmpty(identity)) identity = null;
        tables = tableLines;
        promotedNames = promoted;
        return true;
    }

    /// <summary>
    /// True when a readable restore marker in <paramref name="archivePath"/> lists <paramref name="table"/>. A marker with
    /// unreadable content (empty or garbage) returns false, because startup restores nothing from it. A read error
    /// (IOException) fails closed while the marker exists.
    /// </summary>
    internal static bool IsRestorePendingFor(string archivePath, string table)
    {
        try
        {
            return TryReadMarker(archivePath, out _, out var tables, out _, out _)
                && tables.Contains(table, StringComparer.Ordinal);
        }
        catch (IOException)
        {
            return File.Exists(Path.Combine(archivePath, RestoreMarkerFileName));
        }
    }

    /// <summary>
    /// Refuses a user-initiated write to <paramref name="table"/> while its restore is pending: the next start puts the saved
    /// rows back, which undoes a delete and collides with an insert. Called after the store lock is taken, because the marker
    /// changes only under the write lock.
    /// </summary>
    internal static void ThrowIfRestorePending(string archivePath, string table)
    {
        if (PendingRestoreMessage(archivePath, table) is { } message) throw new PendingRestoreException(message);
    }

    /// <summary>What happened and what to do while the restore of <paramref name="table"/> is pending, or null when none is.</summary>
    internal static string? PendingRestoreMessage(string archivePath, string table)
    {
        if (!IsRestorePendingFor(archivePath, table)) return null;
        var markerPath = Path.Combine(archivePath, RestoreMarkerFileName);
        return "This setting can't be changed until Lite restarts: an earlier database reset couldn't put your saved settings back, and the next start finishes it. "
            + $"If that keeps failing, deleting {markerPath} discards those saved settings and unlocks them.";
    }

    /// <summary>Tables an older build kept over a reset and schema v101 drops (#14293). A restore marker may still list them.</summary>
    internal static readonly string[] RetiredTables =
    [
        "object_usage_day_catalog",
        "object_usage_day_statements",
        "object_usage_day_modules",
        "object_usage_day_texts",
        "object_usage_text_dim"
    ];

    /// <summary>
    /// Puts one preserved table's rows back, ignoring conflicts: a restore repeated after a crash must not duplicate rows, and
    /// "restore only if the table is empty" would drop every preserved row after an in-process failure followed by live writes.
    /// A row already there (the live, newer one) wins, except an expected database state the alert sweep seeded over a saved override.
    /// </summary>
    internal static async Task RestoreTableAsync(DuckDBConnection connection, string table, string parquetPath)
    {
        var escaped = DuckDbInitializer.EscapeSqlPath(parquetPath);
        using var cmd = connection.CreateCommand();
        if (KeylessTables.TryGetValue(table, out var keyColumns))
        {
            cmd.CommandText = $@"INSERT INTO {table} BY NAME
SELECT p.* FROM read_parquet('{escaped}') AS p
WHERE NOT EXISTS (
    SELECT 1 FROM {table} AS d
    WHERE {string.Join(" AND ", keyColumns.Select(c => $"d.{c} = p.{c}"))})";
        }
        else if (table == ExpectedStateTable)
        {
            /* The alert sweep seeds a default for every database with no row, so it fills this table while a restore is pending. */
            cmd.CommandText = $@"INSERT INTO {ExpectedStateTable} BY NAME
SELECT * FROM read_parquet('{escaped}')
ON CONFLICT (server_id, database_name) DO UPDATE SET
    expected_state = EXCLUDED.expected_state,
    is_user_override = EXCLUDED.is_user_override,
    updated_at = EXCLUDED.updated_at,
    last_alerted_state = EXCLUDED.last_alerted_state,
    last_alerted_at = EXCLUDED.last_alerted_at
WHERE EXCLUDED.is_user_override AND NOT {ExpectedStateTable}.is_user_override";
        }
        else
        {
            cmd.CommandText = $"INSERT OR IGNORE INTO {table} BY NAME SELECT * FROM read_parquet('{escaped}')";
        }
        await cmd.ExecuteNonQueryAsync();
    }
}

/// <summary>A user-initiated write was refused because a restore of that table's saved rows is pending.</summary>
internal sealed class PendingRestoreException(string message) : InvalidOperationException(message);
