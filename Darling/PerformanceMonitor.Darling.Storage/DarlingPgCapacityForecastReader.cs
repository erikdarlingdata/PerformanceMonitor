/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The stored series behind the PostgreSQL capacity forecast (#12770). The store groups by UTC day, so each read returns days and
/// not raw rows. Each resource is read on its own and keeps its own failure.
/// </summary>
public static class DarlingPgCapacityForecastReader
{
    /* How far back each read goes. The host, database counter and instance metric series are kept 30 days. */
    public const int DiskDays = 30;
    public const int ConnectionDays = 30;
    public const int DatabaseSizeDays = 60;
    public const int WraparoundRiseDays = 7;
    public const int FreezeWindowHours = 72;
    public const int SequenceWindowHours = 168;

    /// <summary>One section's rows, or why they could not be read.</summary>
    public sealed record Section<T>(IReadOnlyList<T> Rows, string? Error);

    public sealed record HostDay(DateTime AtUtc, string? DataDirMount, double? DataDirTotalBytes, double? DataDirFreeBytes, string? DisksJson);

    public sealed record CloudDay(string SourceId, string Metric, double Value, DateTime AtUtc);

    public sealed record SizeDay(string DatabaseName, long SizeBytes, DateTime AtUtc);

    public sealed record ConnectionDay(DateTime DayUtc, long Peak);

    public sealed record AgeDay(string DatabaseName, DateTime DayUtc, long? XidAge, long? MultiXidAge);

    /// <param name="AtUtc">The snapshot the settings come from. Null when none was collected.</param>
    public sealed record ConnectionSettings(string? MaxConnections, string? SuperuserReserved, string? Reserved, DateTime? AtUtc);

    public sealed record Data(
        string? EngineKind,
        Section<HostDay> Host,
        Section<CloudDay> Cloud,
        Section<SizeDay> Sizes,
        Section<ConnectionDay> Connections,
        Section<ConnectionSettings> Settings,
        Section<DarlingPgWraparoundReader.PgWraparoundRow> Wraparound,
        Section<AgeDay> Ages,
        Section<DarlingPgSequenceCapacityReader.PgSequenceRow> Sequences,
        string? EngineError = null);

    /* $1 server_id, $2 window start, $3 as-of (naive UTC). The last row of each day. */
    public const string HostSql = """
        SELECT DISTINCT ON (collection_time::date)
               collection_time, data_dir_mount, data_dir_total_bytes, data_dir_free_bytes, disks
        FROM pg_host_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   (data_dir_free_bytes IS NOT NULL OR disks IS NOT NULL)
        ORDER BY collection_time::date, collection_time DESC
        """;

    public const string CloudSql = """
        SELECT DISTINCT ON (source_id, metric_name, metric_time::date)
               source_id, metric_name, metric_value, metric_time
        FROM pg_instance_metrics
        WHERE server_id = $1
        AND   metric_time > $2
        AND   metric_time <= $3
        AND   collection_time >= $2
        AND   metric_name IN ('FreeStorageSpace', 'AllocatedStorage', 'MaxAllocatedStorage', 'storage_free', 'storage_used', 'StorageUsed', 'cluster_storage_used')
        ORDER BY source_id, metric_name, metric_time::date, metric_time DESC
        """;

    /* A NULL size is "could not measure", so it is skipped and never zero. */
    public const string SizeSql = """
        SELECT DISTINCT ON (database_name, collection_time::date)
               database_name, size_bytes, collection_time
        FROM pg_database_size_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   size_bytes IS NOT NULL
        ORDER BY database_name, collection_time::date, collection_time DESC
        """;

    /* $3 is the start of the as-of day, so the unfinished day gives no peak. The sum is over one capture's databases. */
    public const string ConnectionSql = """
        SELECT date_trunc('day', collection_time) AS day, max(backends)::bigint
        FROM (
            SELECT collection_time, sum(numbackends) AS backends
            FROM pg_database_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time < $3
            GROUP BY collection_time
        ) AS captures
        WHERE backends IS NOT NULL
        GROUP BY 1
        ORDER BY 1
        """;

    /* The newest configuration snapshot at or before as-of ($2). */
    public const string SettingsSql = """
        SELECT
            max(c.setting) FILTER (WHERE c.name = 'max_connections'),
            max(c.setting) FILTER (WHERE c.name = 'superuser_reserved_connections'),
            max(c.setting) FILTER (WHERE c.name = 'reserved_connections'),
            max(c.collection_time)
        FROM pg_server_config AS c
        WHERE c.server_id = $1
        AND   c.collection_time =
        (
            SELECT max(x.collection_time)
            FROM pg_server_config AS x
            WHERE x.server_id = $1
            AND   x.collection_time <= $2
        )
        AND   c.database_name IS NULL
        AND   c.role_name IS NULL
        AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
        AND   c.name IN ('max_connections', 'superuser_reserved_connections', 'reserved_connections')
        """;

    public const string AgeSql = """
        SELECT DISTINCT ON (database_name, collection_time::date)
               database_name, collection_time::date::timestamp, frozen_xid_age, min_multixid_age
        FROM pg_wraparound_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
        ORDER BY database_name, collection_time::date, collection_time DESC
        """;

    public const string EngineSql = "SELECT engine_kind FROM servers WHERE server_id = $1";

    /// <summary>Only what the disk forecast reads (engine, host and cloud rows), for the analysis pass. The other sections are empty.</summary>
    public static async Task<Data> ReadDiskAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        string? engine = null;
        await using (var command = Command(postgres, EngineSql, serverId))
        {
            engine = await command.ExecuteScalarAsync(cancellationToken) as string;
        }

        var host = await ReadSectionAsync(postgres, HostSql, serverId, asOfUtc.AddDays(-DiskDays), asOfUtc,
            r => new HostDay(Utc(r.GetDateTime(0)), Text(r, 1), Number(r, 2), Number(r, 3), Text(r, 4)), cancellationToken);
        var cloud = await ReadSectionAsync(postgres, CloudSql, serverId, asOfUtc.AddDays(-DiskDays), asOfUtc,
            r => new CloudDay(Text(r, 0) ?? string.Empty, r.GetString(1), r.GetDouble(2), Utc(r.GetDateTime(3))), cancellationToken);

        return new Data(engine, host, cloud, new([], null), new([], null), new([], null), new([], null), new([], null), new([], null));
    }

    public static async Task<Data> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var ct = cancellationToken;
        var today = asOfUtc.Date;

        var engine = await GuardAsync<string?>(async () =>
        {
            await using var command = Command(postgres, EngineSql, serverId);
            return [await command.ExecuteScalarAsync(ct) as string];
        }, ct);

        var host = await ReadSectionAsync(postgres, HostSql, serverId, asOfUtc.AddDays(-DiskDays), asOfUtc,
            r => new HostDay(Utc(r.GetDateTime(0)), Text(r, 1), Number(r, 2), Number(r, 3), Text(r, 4)), ct);
        var cloud = await ReadSectionAsync(postgres, CloudSql, serverId, asOfUtc.AddDays(-DiskDays), asOfUtc,
            r => new CloudDay(Text(r, 0) ?? string.Empty, r.GetString(1), r.GetDouble(2), Utc(r.GetDateTime(3))), ct);
        var sizes = await ReadSectionAsync(postgres, SizeSql, serverId, asOfUtc.AddDays(-DatabaseSizeDays), asOfUtc,
            r => new SizeDay(r.GetString(0), r.GetInt64(1), Utc(r.GetDateTime(2))), ct);
        var connections = await ReadSectionAsync(postgres, ConnectionSql, serverId, today.AddDays(-ConnectionDays), today,
            r => new ConnectionDay(Utc(r.GetDateTime(0)), r.GetInt64(1)), ct);
        var settings = await ReadSectionAsync(postgres, SettingsSql, serverId, asOfUtc, null,
            r => new ConnectionSettings(Text(r, 0), Text(r, 1), Text(r, 2), r.IsDBNull(3) ? null : Utc(r.GetDateTime(3))), ct);
        var ages = await ReadSectionAsync(postgres, AgeSql, serverId, today.AddDays(-WraparoundRiseDays - 1), asOfUtc,
            r => new AgeDay(r.GetString(0), Utc(r.GetDateTime(1)), Long(r, 2), Long(r, 3)), ct);
        var wraparound = await GuardAsync(() => DarlingPgWraparoundReader.GetPgWraparoundAsync(
            postgres, serverId, asOfUtc.AddHours(-FreezeWindowHours), asOfUtc, cancellationToken: ct), ct);
        var sequences = await GuardAsync(() => DarlingPgSequenceCapacityReader.ReadAsync(
            postgres, serverId, asOfUtc.AddHours(-SequenceWindowHours), asOfUtc, null, ct), ct);

        return new Data(engine.Rows is [var kind] ? kind : null, host, cloud, sizes, connections, settings, wraparound, ages, sequences, engine.Error);
    }

    private static NpgsqlCommand Command(NpgsqlDataSource postgres, string sql, int serverId)
    {
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        return command;
    }

    private static Task<Section<T>> ReadSectionAsync<T>(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime first, DateTime? second,
        Func<NpgsqlDataReader, T> map, CancellationToken cancellationToken) =>
        GuardAsync(async () =>
        {
            var rows = new List<T>();
            await using var command = Command(postgres, sql, serverId);
            command.Parameters.Add(Timestamp(first));
            if (second is { } end)
            {
                command.Parameters.Add(Timestamp(end));
            }

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(map(reader));
            }

            return rows;
        }, cancellationToken);

    private static async Task<Section<T>> GuardAsync<T>(Func<Task<List<T>>> read, CancellationToken cancellationToken)
    {
        try
        {
            return new Section<T>(await read(), null);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            return new Section<T>([], ex.Message);
        }
    }

    /* Unspecified: a Utc kind infers timestamptz and slides the window east of UTC. */
    private static NpgsqlParameter Timestamp(DateTime value) =>
        new() { Value = DateTime.SpecifyKind(value, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlDbType.Timestamp };

    private static DateTime Utc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);

    private static string? Text(NpgsqlDataReader r, int i) => r.IsDBNull(i) ? null : r.GetString(i);

    private static long? Long(NpgsqlDataReader r, int i) => r.IsDBNull(i) ? null : r.GetInt64(i);

    private static double? Number(NpgsqlDataReader r, int i) =>
        r.IsDBNull(i) ? null : Convert.ToDouble(r.GetValue(i), System.Globalization.CultureInfo.InvariantCulture);
}
