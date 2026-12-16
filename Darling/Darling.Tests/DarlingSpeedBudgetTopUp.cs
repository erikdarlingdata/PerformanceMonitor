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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #11715 phase 2: keeps a seeded store current while the first-call pass runs, the way the running service does. The seed's window ends when seeding
/// starts and the pass runs after it (at scale 1.0 the seed took 58 minutes and the pass 33 more), so every read of the current state found that its
/// collection was not current. Before a call, when more than <see cref="Interval"/> has passed since the last top-up, this copies forward to now: the
/// newest collection of every per-server collect table (its rows with the collection time moved to now, one collection per server, so a cumulative counter
/// shows no jump) and a SUCCESS <c>collection_log</c> row for every collector and server the seed logs. The tables come from the catalog the way the seed
/// finds them, so a table a later migration adds is covered with no edit. The source collection of each table and server is read once and kept: a later
/// top-up copies the same rows, which is what the newest collection is.
/// </summary>
internal sealed class DarlingSpeedBudgetTopUp
{
    /// <summary>The service collects every 1 to 15 minutes; a pass that tops up when more than this has passed keeps every table inside a few collections of now.</summary>
    internal static readonly TimeSpan Interval = TimeSpan.FromMinutes(5);

    /// <summary>How far before the seed's end the newest collection of a table is looked for: the seed's last day, with a day to spare.</summary>
    private static readonly TimeSpan SourceLookback = TimeSpan.FromDays(2);

    private sealed record Column(string Name, string Type, bool Skipped);

    private sealed record Source(string Table, string TimeColumn, IReadOnlyList<Column> Columns, IReadOnlyList<(int ServerId, DateTime Time)> Collections);

    private readonly Func<DateTime> _clock;
    private List<Source>? _sources;
    private DateTime? _lastUtc;

    public DarlingSpeedBudgetTopUp()
        : this(() => DateTime.UtcNow)
    {
    }

    internal DarlingSpeedBudgetTopUp(Func<DateTime> clock) => _clock = clock;

    /// <summary>The tables the last top-up wrote to, with the rows it wrote: what a caller reads to see what a top-up did.</summary>
    public Dictionary<string, long> RowsWritten { get; } = new(StringComparer.Ordinal);

    /// <summary>How many top-ups have run.</summary>
    public int Runs { get; private set; }

    /// <summary>Tops the store up when none has run yet or more than <see cref="Interval"/> has passed since the last one. Returns whether it ran.</summary>
    public async Task<bool> TopUpIfDueAsync(string connectionString, DateTime seedEndUtc, CancellationToken ct)
    {
        var now = _clock();
        if (_lastUtc is { } last && now - last <= Interval)
        {
            return false;
        }

        await TopUpAsync(connectionString, seedEndUtc, now, ct);
        _lastUtc = now;
        return true;
    }

    private async Task TopUpAsync(string connectionString, DateTime seedEndUtc, DateTime nowUtc, CancellationToken ct)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString) { CommandTimeout = 0, Pooling = false };
        await using var connection = new NpgsqlConnection(builder.ConnectionString);
        await connection.OpenAsync(ct);
        await using (var zone = new NpgsqlCommand("SET TIME ZONE 'UTC'", connection))
        {
            await zone.ExecuteNonQueryAsync(ct);
        }

        _sources ??= await ReadSourcesAsync(connection, seedEndUtc, ct);
        var now = DateTime.SpecifyKind(nowUtc, DateTimeKind.Unspecified);

        foreach (var source in _sources)
        {
            var written = source.Table == "collection_log"
                ? await CopyCollectionLogAsync(connection, source, seedEndUtc - SourceLookback, now, ct)
                : await CopyNewestCollectionAsync(connection, source, now, ct);
            RowsWritten[source.Table] = (RowsWritten.TryGetValue(source.Table, out var before) ? before : 0) + written;
        }

        /* #11775: the collector writes each collection's summary rows with its batch; the duration trends read them in place of the raw rows. The range ends a millisecond on because a timestamp parameter keeps
           microseconds only, so one tick would make [now, now) and match nothing. */
        await DarlingSpeedBudgetState.WriteCollectionSummariesAsync(connection, now, now.AddMilliseconds(1), ct);
        await WriteStoreConnectionSampleAsync(connection, now, ct);
        await WriteFleetSweepAsync(connectionString, connection, now, ct);
        Runs++;
    }

    /// <summary>
    /// The per-server collect tables, found as the seed finds them (a hypertable in collect, plus the partitioned Query Store interval table, with a
    /// server and a collection time), each with the newest collection time of every server that has rows in the seed's last two days.
    /// </summary>
    private static async Task<List<Source>> ReadSourcesAsync(NpgsqlConnection connection, DateTime seedEndUtc, CancellationToken ct)
    {
        var byTable = new SortedDictionary<string, List<Column>>(StringComparer.Ordinal);
        await using (var read = new NpgsqlCommand(
            @"SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod),
                     (a.attidentity <> '' OR a.attgenerated <> '' OR COALESCE(pg_get_expr(d.adbin, d.adrelid) LIKE 'nextval(%', false))
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'collect'
              JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
              LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
              WHERE c.relkind IN ('r', 'p')
                AND (c.relname = 'query_store_interval_wide'
                     OR EXISTS (SELECT 1 FROM timescaledb_information.hypertables h WHERE h.hypertable_schema = 'collect' AND h.hypertable_name = c.relname))
              ORDER BY c.relname, a.attnum", connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var table = reader.GetString(0);
                if (!byTable.TryGetValue(table, out var list))
                {
                    byTable[table] = list = [];
                }

                list.Add(new Column(reader.GetString(1), reader.GetString(2), reader.GetBoolean(3)));
            }
        }

        var sources = new List<Source>();
        var since = DateTime.SpecifyKind(seedEndUtc - SourceLookback, DateTimeKind.Unspecified);
        foreach (var (table, columns) in byTable)
        {
            var timeColumn = columns.FirstOrDefault(c => c.Name == "collection_time") ?? columns.FirstOrDefault(c => c.Name == "capture_time");
            if (timeColumn is null || columns.All(c => c.Name != "server_id"))
            {
                continue;
            }

            var collections = new List<(int, DateTime)>();
            await using (var newest = new NpgsqlCommand(
                $"SELECT server_id, max(\"{timeColumn.Name}\") FROM collect.\"{table}\" WHERE \"{timeColumn.Name}\" >= $1 GROUP BY server_id", connection))
            {
                newest.Parameters.AddWithValue(since);
                await using var reader = await newest.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    collections.Add((reader.GetInt32(0), reader.GetDateTime(1)));
                }
            }

            if (collections.Count > 0)
            {
                sources.Add(new Source(table, timeColumn.Name, columns, collections));
            }
        }

        return sources;
    }

    private static string ColumnList(Source source) =>
        string.Join(", ", source.Columns.Where(c => !c.Skipped).Select(c => "\"" + c.Name + "\""));

    /// <summary>One INSERT ... SELECT per table: the rows of each server's newest collection, with the collection time moved to <paramref name="now"/>.</summary>
    private static async Task<long> CopyNewestCollectionAsync(NpgsqlConnection connection, Source source, DateTime now, CancellationToken ct)
    {
        var select = string.Join(", ", source.Columns.Where(c => !c.Skipped).Select(c => c.Name == source.TimeColumn ? "$1" : "s.\"" + c.Name + "\""));
        var where = new StringBuilder();
        var command = new NpgsqlCommand { Connection = connection, CommandTimeout = 0 };
        command.Parameters.AddWithValue(now);
        var index = 2;
        foreach (var (serverId, time) in source.Collections)
        {
            if (where.Length > 0)
            {
                where.Append(" OR ");
            }

            where.Append(CultureInfo.InvariantCulture, $"(s.server_id = ${index} AND s.\"{source.TimeColumn}\" = ${index + 1})");
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(time);
            index += 2;
        }

        /* A table with a unique key that holds a column other than the collection time (the Query Store interval table's first execution time) keeps the
           row it has: a collection copied forward adds no second row for the same key. */
        command.CommandText = $"INSERT INTO collect.\"{source.Table}\" ({ColumnList(source)}) SELECT {select} FROM collect.\"{source.Table}\" s WHERE {where} ON CONFLICT DO NOTHING";
        await using (command)
        {
            return await command.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>
    /// A SUCCESS row for every server and collector the seed logged in its last two days, the newest one of each copied with the collection time moved to
    /// <paramref name="now"/>: the service logs a success for each collector on each of its runs.
    /// </summary>
    private static async Task<long> CopyCollectionLogAsync(NpgsqlConnection connection, Source source, DateTime since, DateTime now, CancellationToken ct)
    {
        var select = string.Join(", ", source.Columns.Where(c => !c.Skipped).Select(c => c.Name switch
        {
            _ when c.Name == source.TimeColumn => "$1",
            "status" => "'SUCCESS'",
            "error_message" => "NULL",
            _ => "s.\"" + c.Name + "\"",
        }));

        /* Two runs a minute apart: the attention read (get_client_timeouts) needs two runs in its window before it answers, and the service logs a run
           every minute for a collector on that cadence. */
        var total = 0L;
        foreach (var at in new[] { now.AddMinutes(-1), now })
        {
            total += await CopyCollectionLogAtAsync(connection, source, select, since, at, ct);
        }

        return total;
    }

    private static async Task<long> CopyCollectionLogAtAsync(NpgsqlConnection connection, Source source, string select, DateTime since, DateTime now, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $@"INSERT INTO collect.collection_log ({ColumnList(source)})
               SELECT {select}
               FROM (SELECT DISTINCT ON (server_id, collector_name) *
                     FROM collect.collection_log
                     WHERE collection_time >= $2
                     ORDER BY server_id, collector_name, collection_time DESC) s",
            connection) { CommandTimeout = 0 };
        command.Parameters.AddWithValue(now);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(since, DateTimeKind.Unspecified));
        return await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// A store connection sample at <paramref name="now"/>, as the service writes one a minute from pg_stat_activity (get_store_connections reads the last hour of
    /// them, and none of the per-server tables holds them). The numbers are our own round ones.
    /// </summary>
    private static async Task WriteStoreConnectionSampleAsync(NpgsqlConnection connection, DateTime now, CancellationToken ct)
    {
        await using var slots = new NpgsqlCommand(
            @"INSERT INTO collect.store_connection_slots
                  (sample_time, max_connections, superuser_reserved_connections, reserved_connections, backends_total, slots_available)
              VALUES ($1, 200, 3, 0, 12, 185) ON CONFLICT DO NOTHING",
            connection);
        slots.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, now);
        await slots.ExecuteNonQueryAsync(ct);

        await using var command = new NpgsqlCommand(
            @"INSERT INTO collect.store_connection_samples (sample_time, role_name, application_name, state, wait_event_type, backends)
              VALUES ($1, 'darling', 'PerformanceMonitor.Darling', 'idle', NULL, 9), ($1, 'darling', 'PerformanceMonitor.Darling', 'active', NULL, 3) ON CONFLICT DO NOTHING",
            connection);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, now);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// A fleet sweep at <paramref name="now"/> with a Healthy verdict for each server the collection log holds (get_sweep_reports reads the sweep runs, which the
    /// service writes once per cadence tick and the seed does not). The document is written through the store's own <see cref="FleetSweepStore.RecordSweepAsync"/>.
    /// </summary>
    private static async Task WriteFleetSweepAsync(string connectionString, NpgsqlConnection connection, DateTime now, CancellationToken ct)
    {
        long? previous = null;
        await using (var last = new NpgsqlCommand("SELECT max(sweep_id) FROM collect.fleet_sweep_runs", connection))
        {
            previous = await last.ExecuteScalarAsync(ct) as long?;
        }

        var servers = new List<FleetSweepServerVerdict>();
        await using (var read = new NpgsqlCommand("SELECT DISTINCT server_id, server_name FROM collect.collection_log WHERE server_name IS NOT NULL ORDER BY server_id", connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                servers.Add(new FleetSweepServerVerdict(reader.GetInt32(0), reader.GetString(1), "Healthy", previous is null ? null : "Healthy", null, null));
            }
        }

        var at = DateTime.SpecifyKind(now, DateTimeKind.Utc);
        var run = new FleetSweepRun((previous ?? 0) + 1, at, at.AddHours(-1), at, previous, false, servers.Count, servers.Count, true, "{}", "{}");
        await using var source = NpgsqlDataSource.Create(connectionString);
        await FleetSweepStore.RecordSweepAsync(source, run, servers, [], [], ct);
    }
}
