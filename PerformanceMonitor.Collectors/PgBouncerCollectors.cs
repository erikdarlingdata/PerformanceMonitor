/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// What the three PgBouncer collectors share (#12844). They read PgBouncer's admin console, so <c>BuildQuery</c> and
/// <c>ReadAsync</c> never run.
/// </summary>
public abstract class PgBouncerCollectorBase<TRow> : PostgresCollectorDefinitionBase<TRow>
{
    public override string TargetTable => Name;

    public override string? WatermarkColumn => null;

    public override bool IsDarlingOnly => true;

    public override bool AppliesTo(CollectorTargetInfo target) => !string.IsNullOrWhiteSpace(target.PgBouncerAddresses);

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new NotSupportedException($"{Name} has no SQL route. It is read from PgBouncer's admin console.");

    public override ValueTask<List<TRow>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new NotSupportedException($"{Name} has no SQL route. See {nameof(BuildQuery)}.");
}

/// <summary>
/// One <c>is_total</c> row per address every run, a failed address included, and one row per pool of an address that answered.
/// </summary>
public sealed class PgBouncerPoolsCollector : PgBouncerCollectorBase<PgBouncerPoolsCollector.Row>
{
    public static PgBouncerPoolsCollector Instance { get; } = new();

    private PgBouncerPoolsCollector()
    {
    }

    public readonly record struct Row(
        string Address,
        bool IsTotal,
        string? ConsoleStatus = null,
        string? ConsoleMessage = null,
        string? Version = null,
        long? DefaultPoolSize = null,
        long? MaxClientConn = null,
        double? QueryWaitTimeoutSeconds = null,
        string? DatabaseName = null,
        string? Username = null,
        string? PoolMode = null,
        long? ClientsActive = null,
        long? ClientsWaiting = null,
        long? MaxWaitUs = null,
        long? ServersActive = null,
        long? ServersIdle = null,
        long? ServersUsed = null,
        long? ServersTested = null,
        long? ServersLogin = null,
        string? BackendHost = null,
        int? BackendPort = null,
        long? PoolSize = null,
        bool? Paused = null,
        bool? SoReuseport = null);

    public override string Name => "pg_pgbouncer_pools";

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("pgbouncer_address", CollectorColumnType.Varchar),
        new CollectorColumn("is_total", CollectorColumnType.Boolean),
        new CollectorColumn("console_status", CollectorColumnType.Varchar),
        new CollectorColumn("console_message", CollectorColumnType.Varchar),
        new CollectorColumn("version", CollectorColumnType.Varchar),
        new CollectorColumn("default_pool_size", CollectorColumnType.BigInt),
        new CollectorColumn("max_client_conn", CollectorColumnType.BigInt),
        new CollectorColumn("query_wait_timeout_seconds", CollectorColumnType.Double),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("username", CollectorColumnType.Varchar),
        new CollectorColumn("pool_mode", CollectorColumnType.Varchar),
        new CollectorColumn("clients_active", CollectorColumnType.BigInt),
        new CollectorColumn("clients_waiting", CollectorColumnType.BigInt),
        new CollectorColumn("max_wait_us", CollectorColumnType.BigInt),
        new CollectorColumn("servers_active", CollectorColumnType.BigInt),
        new CollectorColumn("servers_idle", CollectorColumnType.BigInt),
        new CollectorColumn("servers_used", CollectorColumnType.BigInt),
        new CollectorColumn("servers_tested", CollectorColumnType.BigInt),
        new CollectorColumn("servers_login", CollectorColumnType.BigInt),
        new CollectorColumn("backend_host", CollectorColumnType.Varchar),
        new CollectorColumn("backend_port", CollectorColumnType.Integer),
        new CollectorColumn("pool_size", CollectorColumnType.BigInt),
        new CollectorColumn("paused", CollectorColumnType.Boolean),
        new CollectorColumn("so_reuseport", CollectorColumnType.Boolean),
    };

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.Address)
            .Value(row.IsTotal)
            .Value(row.ConsoleStatus)
            .Value(row.ConsoleMessage)
            .Value(row.Version)
            .Value(row.DefaultPoolSize)
            .Value(row.MaxClientConn)
            .Value(row.QueryWaitTimeoutSeconds)
            .Value(row.DatabaseName)
            .Value(row.Username)
            .Value(row.PoolMode)
            .Value(row.ClientsActive)
            .Value(row.ClientsWaiting)
            .Value(row.MaxWaitUs)
            .Value(row.ServersActive)
            .Value(row.ServersIdle)
            .Value(row.ServersUsed)
            .Value(row.ServersTested)
            .Value(row.ServersLogin)
            .Value(row.BackendHost)
            .Value(row.BackendPort)
            .Value(row.PoolSize)
            .Value(row.Paused)
            .Value(row.SoReuseport);
    }
}

/// <summary>The raw totals of <c>SHOW STATS</c> since PgBouncer started, per database. A reader takes the difference.</summary>
public sealed class PgBouncerStatsCollector : PgBouncerCollectorBase<PgBouncerStatsCollector.Row>
{
    public static PgBouncerStatsCollector Instance { get; } = new();

    private PgBouncerStatsCollector()
    {
    }

    public readonly record struct Row(
        string Address,
        string? DatabaseName,
        long? Transactions,
        long? Queries,
        long? ServerAssignments,
        long? ReceivedBytes,
        long? SentBytes,
        long? TransactionTimeUs,
        long? QueryTimeUs,
        long? WaitTimeUs,
        long? ClientLogins);

    public override string Name => "pg_pgbouncer_stats";

    /* Few rows per run with a time index, and a hypertable would move the refresh grid. */
    public override bool StaysPlainTable => true;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("pgbouncer_address", CollectorColumnType.Varchar),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("transactions", CollectorColumnType.BigInt),
        new CollectorColumn("queries", CollectorColumnType.BigInt),
        new CollectorColumn("server_assignments", CollectorColumnType.BigInt),
        new CollectorColumn("received_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("sent_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("transaction_time_us", CollectorColumnType.BigInt),
        new CollectorColumn("query_time_us", CollectorColumnType.BigInt),
        new CollectorColumn("wait_time_us", CollectorColumnType.BigInt),
        new CollectorColumn("client_logins", CollectorColumnType.BigInt),
    };

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.Address)
            .Value(row.DatabaseName)
            .Value(row.Transactions)
            .Value(row.Queries)
            .Value(row.ServerAssignments)
            .Value(row.ReceivedBytes)
            .Value(row.SentBytes)
            .Value(row.TransactionTimeUs)
            .Value(row.QueryTimeUs)
            .Value(row.WaitTimeUs)
            .Value(row.ClientLogins);
    }
}

/// <summary>
/// Who is connected to PgBouncer: a row per state, database, user, application and client address for the largest groups of
/// each address, plus one <c>is_other</c> row for the rest. An address that answered with no client has one row of 0 clients.
/// <c>rows_cut</c> is true when the console listed more clients than were read, so the counts are too low.
/// </summary>
public sealed class PgBouncerClientsCollector : PgBouncerCollectorBase<PgBouncerClientsCollector.Row>
{
    public static PgBouncerClientsCollector Instance { get; } = new();

    private PgBouncerClientsCollector()
    {
    }

    public readonly record struct Row(
        string Address,
        bool IsOther,
        string? State,
        string? DatabaseName,
        string? Username,
        string? ApplicationName,
        string? ClientAddr,
        long Clients,
        long? MaxWaitUs,
        long GroupsTotal,
        bool RowsCut = false);

    public override string Name => "pg_pgbouncer_clients";

    /* Few rows per run with a time index, and a hypertable would move the refresh grid. */
    public override bool StaysPlainTable => true;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("pgbouncer_address", CollectorColumnType.Varchar),
        new CollectorColumn("is_other", CollectorColumnType.Boolean),
        new CollectorColumn("state", CollectorColumnType.Varchar),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("username", CollectorColumnType.Varchar),
        new CollectorColumn("application_name", CollectorColumnType.Varchar),
        new CollectorColumn("client_addr", CollectorColumnType.Varchar),
        new CollectorColumn("clients", CollectorColumnType.BigInt),
        new CollectorColumn("max_wait_us", CollectorColumnType.BigInt),
        new CollectorColumn("groups_total", CollectorColumnType.BigInt),
        new CollectorColumn("rows_cut", CollectorColumnType.Boolean),
    };

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.Address)
            .Value(row.IsOther)
            .Value(row.State)
            .Value(row.DatabaseName)
            .Value(row.Username)
            .Value(row.ApplicationName)
            .Value(row.ClientAddr)
            .Value(row.Clients)
            .Value(row.MaxWaitUs)
            .Value(row.GroupsTotal)
            .Value(row.RowsCut);
    }
}
