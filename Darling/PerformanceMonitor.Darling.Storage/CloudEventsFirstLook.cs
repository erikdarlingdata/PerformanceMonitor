/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #13314: how far back the first good run of a cloud events collector asked its provider. The panel's start and the watched-range
/// rule both take it from here, so they cannot disagree.
/// </summary>
public static class CloudEventsFirstLook
{
    /// <summary>What the first read of a new Azure or Google server asks for, and the least that any first read asked for.</summary>
    public static readonly TimeSpan ShortLook = TimeSpan.FromDays(1);

    /// <summary>A run is logged a little after it asked, so an event just past the short look proves nothing.</summary>
    private static readonly TimeSpan ProofMargin = TimeSpan.FromHours(1);

    /// <summary>The first good run in the log, and how far before itself it is known to have asked.</summary>
    public readonly record struct FirstRead(DateTime AtUtc, TimeSpan LookBack)
    {
        public DateTime ReachedUtc => AtUtc - LookBack;
    }

    public static bool Serves(string collectorName) => IsPostgres(collectorName) || IsSqlServer(collectorName);

    private static bool IsPostgres(string collectorName) => string.Equals(collectorName, PgInstanceEventsCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    private static bool IsSqlServer(string collectorName) => string.Equals(collectorName, InstanceCloudEventsCollector.Instance.Name, StringComparison.OrdinalIgnoreCase);

    /// <summary>The cloud provider of a stored server. A PostgreSQL server that is neither on Azure nor on Google is AWS here, since no other one has cloud events.</summary>
    public static async Task<(bool IsAws, bool IsAzure)> ProviderAsync(
        NpgsqlDataSource postgres, int serverId, bool isSqlServer, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        await using var command = postgres.CreateCommand(CollectorOutcomeStatements.ServerEngineGateSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (false, false);
        }

        if (isSqlServer)
        {
            var addresses = CollectorAddresses.Read(reader, 7);
            return (!addresses.IsAzureSql && addresses.IsAwsRds == true, addresses.IsAzureSql);
        }

        var kind = reader.IsDBNull(1) ? null : reader.GetString(1);
        var isAzure = MonitoredEngineKind.IsAzurePostgres(kind);
        return (!isAzure && !MonitoredEngineKind.IsGooglePostgres(kind), isAzure);
    }

    /// <summary>
    /// #13345: where the events of a window start, by the rule of the web page and the MCP read (CloudDataStart). Null when no run has read
    /// for this window. Naive UTC, as the Viewer's windows are.
    /// </summary>
    public static async Task<DateTime?> DataStartAsync(
        NpgsqlDataSource postgres, int serverId, bool isSqlServer, DateTime startUtc, DateTime endUtc, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var name = isSqlServer ? InstanceCloudEventsCollector.Instance.Name : PgInstanceEventsCollector.Instance.Name;
        var table = isSqlServer ? InstanceCloudEventsCollector.Instance.TargetTable : PgInstanceEventsCollector.Instance.TargetTable;
        var (isAws, _) = await ProviderAsync(postgres, serverId, isSqlServer, commandTimeoutSeconds, cancellationToken);
        var back = (await ReadAsync(postgres, serverId, name, isAws, commandTimeoutSeconds, cancellationToken))?.LookBack ?? ShortLook;
        var starts = await DataWindowFloor.FirstLookStartsAsync(
            postgres, [new("events", table, back)], serverId, startUtc, endUtc, commandTimeoutSeconds, cancellationToken);
        return starts.TryGetValue("events", out var start) ? DateTime.SpecifyKind(start, DateTimeKind.Unspecified) : null;
    }

    /// <summary>
    /// The first good run of <paramref name="collectorName"/> in the log, or null when there is none. <paramref name="isAws"/> is null
    /// when the caller does not know the provider.
    /// <para>The log does not say how far a run asked, and an earlier version asked AWS for one day for a PostgreSQL server, so the
    /// longer look needs proof: the first events stored hold one from before that day. It proves the look of the run that stored them, which
    /// can be days after the first good run. A later batch proves nothing, because each read starts a day before the newest stored event.
    /// With nothing stored every run asks for the longer span, so the newest one counts.</para>
    /// </summary>
    public static async Task<FirstRead?> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, bool? isAws, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var isSqlServer = IsSqlServer(collectorName);
        /* The names come from the collector definitions, never from a caller. */
        var name = isSqlServer ? InstanceCloudEventsCollector.Instance.Name : PgInstanceEventsCollector.Instance.Name;
        var table = "collect." + (isSqlServer ? InstanceCloudEventsCollector.Instance.TargetTable : PgInstanceEventsCollector.Instance.TargetTable);
        var good = $"SELECT collection_time FROM collect.collection_log WHERE server_id = $1 AND collector_name = '{name}' AND {CollectorWatchRules.GoodRunPredicateSql} ORDER BY collection_time";

        DateTime first, last;
        DateTime? oldest, batch;
        await using (var command = postgres.CreateCommand($"""
            SELECT ({good} LIMIT 1), ({good} DESC LIMIT 1), MIN(e.event_time), MIN(e.collection_time)
            FROM {table} AS e
            WHERE e.server_id = $1
            AND   e.collection_time = (SELECT b.collection_time FROM {table} AS b WHERE b.server_id = $1 ORDER BY b.collection_time LIMIT 1)
            """))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            if (reader.IsDBNull(0))
            {
                return null;
            }

            first = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
            last = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
            oldest = reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc);
            batch = reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc);
        }

        isAws ??= (await ProviderAsync(postgres, serverId, isSqlServer, commandTimeoutSeconds, cancellationToken)).IsAws;
        if (CollectorWatchRules.MaxCatchup(name, azureSqlDatabase: false) is not { } longLook)
        {
            return new(first, ShortLook);
        }

        if (isAws is false)
        {
            /* #13524: events stored before the oldest run left in the log show that an earlier run read a day before them. The runs since then caught up
               on each other, as far as one run looks back. */
            var known = first - (batch ?? first) + ShortLook;
            return new(first, known < ShortLook ? ShortLook : known > longLook ? longLook : known);
        }

        if (isSqlServer)
        {
            return new(first, longLook);
        }

        if (oldest >= first - ShortLook - ProofMargin)
        {
            return new(first, ShortLook);
        }

        /* The run known to have asked for the longer span. What it reached is counted from the first good run. */
        var reached = longLook - ((batch ?? last) - first);
        return new(first, reached < ShortLook ? ShortLook : reached > longLook ? longLook : reached);
    }
}
