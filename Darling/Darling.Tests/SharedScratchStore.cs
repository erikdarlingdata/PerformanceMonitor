/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/* #1776 own-store: one scratch database per test class, dropped with the class fixture. */

/// <summary>
/// One migrated scratch store for a whole class (#13088). <see cref="ResetAsync"/> hands each test the store as it was migrated: it
/// empties every table a test wrote. A test that changed the schema or a row the migration wrote costs the next test a new store.
/// </summary>
public sealed class SharedScratchStore : IAsyncDisposable
{
    /// <summary>The definitions and grants of everything in the store's own schemas, so any change to the schema shows.</summary>
    private const string SchemaSql = @"
SELECT md5(string_agg(o.item, '|' ORDER BY o.item))
FROM (
    SELECT 'c' || c.oid || c.relname || c.relkind::text || coalesce(c.relacl::text, '') || coalesce(c.reloptions::text, '')
        || CASE WHEN c.relkind IN ('v', 'm') THEN pg_get_viewdef(c.oid) ELSE '' END AS item
    FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname IN ('collect', 'config', 'public') AND c.relkind IN ('r', 'p', 'v', 'm')
    UNION ALL
    SELECT 'a' || a.attrelid || a.attname || a.atttypid || a.attnotnull
    FROM pg_attribute AS a JOIN pg_class AS c ON c.oid = a.attrelid JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname IN ('collect', 'config', 'public') AND c.relkind IN ('r', 'p') AND a.attnum > 0
    UNION ALL
    SELECT 'd' || d.adrelid || ' ' || d.adnum || pg_get_expr(d.adbin, d.adrelid)
    FROM pg_attrdef AS d JOIN pg_class AS c ON c.oid = d.adrelid JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname IN ('collect', 'config', 'public')
    UNION ALL
    SELECT 'i' || i.indexrelid || i.indisvalid || pg_get_indexdef(i.indexrelid)
    FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indrelid JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname IN ('collect', 'config', 'public')
    UNION ALL
    SELECT 'k' || k.oid || k.convalidated || pg_get_constraintdef(k.oid)
    FROM pg_constraint AS k JOIN pg_namespace AS n ON n.oid = k.connamespace
    WHERE n.nspname IN ('collect', 'config', 'public')
    UNION ALL
    SELECT 't' || t.oid || t.tgenabled::text || pg_get_triggerdef(t.oid)
    FROM pg_trigger AS t JOIN pg_class AS c ON c.oid = t.tgrelid JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname IN ('collect', 'config', 'public') AND NOT t.tgisinternal
    UNION ALL
    SELECT 'p' || p.oid || p.prosrc || coalesce(p.proacl::text, '') || coalesce(p.proconfig::text, '')
    FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace
    WHERE n.nspname IN ('collect', 'config')
) AS o";

    private const string TablesSql = @"
SELECT format('%I.%I', n.nspname, c.relname)
FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname IN ('collect', 'config', 'public') AND c.relkind IN ('r', 'p') AND NOT c.relispartition
AND   NOT EXISTS (SELECT 1 FROM pg_depend AS d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')
ORDER BY 1";

    private ScratchPostgres? _scratch;
    private string _schema = "";
    private string _seededRows = "";
    private string _filledSql = "";
    private string _seededSql = "";

    /// <summary>
    /// The connection string of the store, as migrated. <paramref name="prepare"/> runs once per database, right after the migration,
    /// and what it writes stays for every test.
    /// </summary>
    public async Task<string> ResetAsync(
        string baseConnectionString, CancellationToken ct, Func<NpgsqlConnection, CancellationToken, Task>? prepare = null)
    {
        if (_scratch is not null)
        {
            if (await EmptyAsync(_scratch.ConnectionString, ct))
            {
                return _scratch.ConnectionString;
            }

            await _scratch.DisposeAsync();
            _scratch = null;
        }

        _scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct);
        try
        {
            await using var connection = new NpgsqlConnection(_scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            if (prepare is not null)
            {
                await prepare(connection, ct);
            }

            var tables = await ListAsync(connection, TablesSql, ct);
            var seeded = await ListAsync(connection, FilledSql(tables), ct);
            _filledSql = FilledSql(tables.Except(seeded, StringComparer.Ordinal));
            _seededSql = string.Join(" UNION ALL ", seeded.Select(t => $"SELECT '{t}' || coalesce(md5(string_agg(r::text, '|' ORDER BY r::text)), '') FROM {t} AS r"));
            _schema = string.Concat(await ListAsync(connection, SchemaSql, ct));
            _seededRows = string.Join("|", await ListAsync(connection, _seededSql, ct));
            return _scratch.ConnectionString;
        }
        catch
        {
            await _scratch.DisposeAsync();
            _scratch = null;
            throw;
        }
    }

    /// <summary>Empties the tables the last test filled. False when the store is no longer the one that was migrated.</summary>
    private async Task<bool> EmptyAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        if (string.Concat(await ListAsync(connection, SchemaSql, ct)) != _schema)
        {
            return false;
        }

        var filled = await ListAsync(connection, _filledSql, ct);
        if (filled.Count > 0)
        {
            await using var truncate = new NpgsqlCommand($"TRUNCATE {string.Join(", ", filled)} RESTART IDENTITY CASCADE", connection) { CommandTimeout = 120 };
            await truncate.ExecuteNonQueryAsync(ct);
        }

        return string.Join("|", await ListAsync(connection, _seededSql, ct)) == _seededRows;
    }

    private static string FilledSql(IEnumerable<string> tables) =>
        string.Join(" UNION ALL ", tables.Select(t => $"SELECT '{t}' WHERE EXISTS (SELECT 1 FROM {t})"));

    private static async Task<List<string>> ListAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    public async ValueTask DisposeAsync()
    {
        if (_scratch is not null)
        {
            await _scratch.DisposeAsync();
        }
    }
}
