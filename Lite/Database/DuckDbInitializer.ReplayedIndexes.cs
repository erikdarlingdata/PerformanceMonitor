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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitorLite.Database;

public partial class DuckDbInitializer
{
    /* Whether the database file existed before the current open created it. Set by InitializeCoreAsync before it
       opens the file, and read by the declared index statements (CreateDeclaredIndexAsync). */
    private bool _openedExistingFile;

    /* Test seam: runs on the open's connection right before the CHECKPOINT below. */
    internal Action<DuckDBConnection>? BeforeOpenCheckpointForTests { get; set; }

    /// <summary>
    /// Makes every explicit index hold every row, at each open, before anything can delete or update an indexed row.
    /// <para>duckdb#26106: rows that WAL replay restores after an unclean close are lost from ART indexes at the next checkpoint,
    /// and a later DELETE over them is a FATAL error that invalidates the database. Two steps:</para>
    /// <para>1. CHECKPOINT right after the open, which writes the replayed index entries. If it fails, drop no index.</para>
    /// <para>2. DROP and re-CREATE every explicit index from its definition, which also repairs earlier damage.</para>
    /// <para>Each DROP and CREATE commits on its own. Never put them in one transaction: it fails at COMMIT to the WAL and
    /// DuckDB.NET dies with a native access violation no catch can stop. Nothing else writes in between: the open holds the write
    /// lock, and a reopen also the collection gate (<see cref="ReopenAfterFatalErrorAsync"/>).</para>
    /// <para>A failed CREATE leaves that index dropped. The schema's CREATE INDEX IF NOT EXISTS retries a declared one
    /// (<see cref="CreateDeclaredIndexAsync"/>), and the cost is only speed: Lite has no unique index. An ordinary failure is
    /// logged and the open continues. A FATAL error throws, and a reopen counts it as a failed attempt.</para>
    /// <para>Runs on clean opens too, since damage cannot be seen without reading it. Remove both steps when Lite ships a DuckDB
    /// release that fixes duckdb#26106.</para>
    /// </summary>
    private async Task CheckpointAndRebuildIndexesAsync(DuckDBConnection connection)
    {
        var stopwatch = Stopwatch.StartNew();

        try
        {
            BeforeOpenCheckpointForTests?.Invoke(connection);
            await ExecuteNonQueryAsync(connection, "CHECKPOINT");
        }
        catch (Exception ex) when (IsDatabaseInvalidated(ex))
        {
            throw new InvalidOperationException(
                $"The CHECKPOINT Lite runs right after opening {_databasePath} failed with a fatal error, so the database cannot be used: {ex.Message}",
                ex);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Could not checkpoint {Path} after opening it, so its indexes were not rebuilt", _databasePath);
            return;
        }

        var indexes = new List<(string Schema, string Name, string Sql)>();
        var rebuilt = 0;

        /* The index dropped and not yet created again, for the ERROR line if its CREATE fails. */
        (string Schema, string Name, string Sql)? dropped = null;

        try
        {
            using (var command = connection.CreateCommand())
            {
                /* Explicit indexes only: a primary key or unique constraint has no definition here and cannot be
                   dropped on its own. */
                command.CommandText = @"
SELECT schema_name, index_name, sql
FROM duckdb_indexes()
WHERE database_name = current_database()
AND   NOT is_primary
AND   sql IS NOT NULL
ORDER BY schema_name, index_name";
                using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    indexes.Add((reader.GetString(0), reader.GetString(1), reader.GetString(2)));
                }
            }

            foreach (var index in indexes)
            {
                /* Two statements and two commits, never one transaction (see the summary). */
                await ExecuteNonQueryAsync(connection, $"DROP INDEX {QuoteIdentifier(index.Schema)}.{QuoteIdentifier(index.Name)}");
                dropped = index;
                await ExecuteNonQueryAsync(connection, index.Sql);
                dropped = null;
                rebuilt++;
            }

            _logger?.LogInformation(
                "Rebuilt {Count} indexes on {Path} in {ElapsedMs} ms after the open checkpoint (duckdb#26106)",
                rebuilt, _databasePath, stopwatch.ElapsedMilliseconds);
        }
        catch (Exception ex) when (IsDatabaseInvalidated(ex))
        {
            throw new InvalidOperationException(
                $"Rebuilding the indexes on {_databasePath} after the open checkpoint failed with a fatal error, so the database cannot be used: {ex.Message}",
                ex);
        }
        catch (Exception ex) when (dropped is { } missing)
        {
            _logger?.LogError(ex,
                "Rebuilt {Rebuilt} of {Count} indexes on {Path}, then dropped {Index} and could not create it again. "
                + "If Lite declares it, its schema statements try again later in this open; otherwise it stays dropped, "
                + "which costs only speed. To restore it by hand, run: {Sql}",
                rebuilt, indexes.Count, _databasePath, missing.Name, missing.Sql);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex,
                "Rebuilt {Rebuilt} of {Count} indexes on {Path} before an error; the others are as they were",
                rebuilt, indexes.Count, _databasePath);
        }
    }

    /// <summary>
    /// Runs one schema CREATE INDEX IF NOT EXISTS. On a fresh file a failure throws (a bug). On an existing file it logs one ERROR
    /// and the start continues (#4727), or a lasting cause would stop every start. A FATAL error still throws.
    /// <para><paramref name="existingFile"/> is <see cref="_openedExistingFile"/>, not a schema version read, since a failed read
    /// reads as 0.</para>
    /// </summary>
    private async Task CreateDeclaredIndexAsync(DuckDBConnection connection, string statement, bool existingFile)
    {
        if (!existingFile)
        {
            await ExecuteNonQueryAsync(connection, statement);
            return;
        }

        try
        {
            /* Not ExecuteNonQueryAsync: that helper logs its own Error before it rethrows, and a failure here logs
               exactly one. */
            using var command = connection.CreateCommand();
            command.CommandText = statement;
            await command.ExecuteNonQueryAsync();
        }
        catch (Exception ex) when (IsDatabaseInvalidated(ex))
        {
            throw new InvalidOperationException(
                $"Creating a declared index on {_databasePath} failed with a fatal error, so the database cannot be used: {statement.Trim()}",
                ex);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex,
                "Could not create a declared index on {Path}. The start continues without it, which costs only speed, "
                + "and the next start tries again: {Statement}",
                _databasePath, statement.Trim());
        }
    }

    private static string QuoteIdentifier(string name) => "\"" + name.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
}
