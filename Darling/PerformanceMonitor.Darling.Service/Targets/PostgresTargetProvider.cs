/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading;
using System.Threading.Tasks;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.Common;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The PostgreSQL implementation of <see cref="ITargetProvider"/>, covering Amazon Aurora PostgreSQL. Classification is by SQLSTATE, which is
/// stable across versions and locales, unlike error messages.
/// </summary>
public sealed class PostgresTargetProvider : ITargetProvider
{
    public static readonly PostgresTargetProvider Instance = new();

    public CollectorTargetEngine Engine => CollectorTargetEngine.PostgreSql;

    public DbConnection CreateConnection(string connectionString) => CreatePinnedConnection(connectionString);

    /* An open that timed out carries this key on its exception, so Classify reads it as a failed connection. */
    private const string OpenTimedOutKey = "PerformanceMonitor.OpenTimedOut";

    /// <summary>
    /// Opens a target connection a collector reads from. A PostgreSQL open that times out is stamped as a failed connection, so it is not
    /// classed as a statement deadline.
    /// </summary>
    internal static async Task OpenTargetAsync(DbConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            await connection.OpenAsync(cancellationToken);
        }
        catch (NpgsqlException ex) when (ex.GetBaseException() is TimeoutException)
        {
            ex.Data[OpenTimedOutKey] = true;
            throw;
        }
    }

    /* #6143: one data source per connection string, as Npgsql's own pool keeps one per connection string. */
    private static readonly ConcurrentDictionary<string, Lazy<NpgsqlDataSource>> s_dataSources = new(StringComparer.Ordinal);

    /// <summary>The read the physical-connection check runs (#6143).</summary>
    internal const string SearchPathSql = "SELECT pg_catalog.current_setting('search_path')";

    /// <summary>
    /// A connection to a PostgreSQL target (#6143). With the search_path pin
    /// (<see cref="MonitoredServerConnection.PinnedSearchPathOption"/>), every new
    /// physical connection checks search_path before any caller's statement and is refused if a pooler dropped the pin (the connect-time
    /// check covers only the first session). A string without the pin is not a monitoring connection and opens
    /// unchecked.
    /// </summary>
    internal static NpgsqlConnection CreatePinnedConnection(string connectionString) =>
        s_dataSources.GetOrAdd(connectionString, static cs => new Lazy<NpgsqlDataSource>(() => BuildDataSource(cs))).Value.CreateConnection();

    /// <summary>Clears the idle connections of every data source <see cref="CreatePinnedConnection"/> made, as
    /// <see cref="NpgsqlConnection.ClearAllPools"/> does for Npgsql's own pools; for tests that drop a database.</summary>
    internal static void ClearPools()
    {
        foreach (var source in s_dataSources.Values)
        {
            if (source.IsValueCreated)
            {
                source.Value.Clear();
            }
        }
    }

    /// <summary>The read that says whether a session is encrypted (#12189): this backend's own row of <c>pg_stat_ssl</c>.</summary>
    internal const string TlsInUseSql =
        "SELECT ssl FROM pg_catalog.pg_stat_ssl WHERE pid OPERATOR(pg_catalog.=) pg_catalog.pg_backend_pid()";

    /// <summary>
    /// #12189: after a new physical connection, forgets the certificate recorded for <paramref name="settings"/>'s host and port when the session
    /// is not encrypted. A failed read changes nothing and never fails the open: a server that speaks the protocol without <c>pg_stat_ssl</c>
    /// must still be monitored.
    /// </summary>
    internal static void NoteTls(NpgsqlConnection connection, NpgsqlConnectionStringBuilder settings)
    {
        try
        {
            using var command = new NpgsqlCommand(PgOwnStatement.Mark(TlsInUseSql), connection);
            ApplyTlsObservation(command.ExecuteScalar(), settings);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            System.Diagnostics.Debug.WriteLine($"pg_stat_ssl was not read for {settings.Host}:{settings.Port} (#12189): {ex.Message}");
        }
    }

    /// <summary>The async twin of <see cref="NoteTls"/>.</summary>
    internal static async System.Threading.Tasks.Task NoteTlsAsync(
        NpgsqlConnection connection, NpgsqlConnectionStringBuilder settings, System.Threading.CancellationToken cancellationToken)
    {
        try
        {
            await using var command = new NpgsqlCommand(PgOwnStatement.Mark(TlsInUseSql), connection);
            ApplyTlsObservation(await command.ExecuteScalarAsync(cancellationToken), settings);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            System.Diagnostics.Debug.WriteLine($"pg_stat_ssl was not read for {settings.Host}:{settings.Port} (#12189): {ex.Message}");
        }
    }

    /// <summary>How old the recorded certificate's seen time must be before a collection tick asks its session whether it is still encrypted (#12189).</summary>
    internal static readonly TimeSpan TlsConfirmInterval = TimeSpan.FromHours(1);

    /// <summary>
    /// A pooled connection handshakes once, so the validation callback alone would let the certificate's expiry warning go stale (#12189).
    /// When the
    /// recorded certificate is older than <see cref="TlsConfirmInterval"/>, this reads <see cref="TlsInUseSql"/> and an encrypted answer
    /// refreshes it.
    /// An unencrypted session changes nothing (<see cref="NoteTls"/> forgot it at open). A failed read never fails the open.
    /// </summary>
    internal static async System.Threading.Tasks.Task ConfirmTlsStillInUseAsync(DbConnection connection, System.Threading.CancellationToken cancellationToken)
    {
        if (connection is not NpgsqlConnection npgsql
            || PostgresServerCertificateObserver.Get(npgsql.Host, npgsql.Port) is not { } held
            || DateTime.UtcNow - held.SeenUtc < TlsConfirmInterval)
        {
            return;
        }

        try
        {
            await using var command = new NpgsqlCommand(PgOwnStatement.Mark(TlsInUseSql), npgsql);
            ApplyTlsConfirmation(await command.ExecuteScalarAsync(cancellationToken), npgsql.Host, npgsql.Port);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            System.Diagnostics.Debug.WriteLine($"pg_stat_ssl was not read for {npgsql.Host}:{npgsql.Port} (#12189): {ex.Message}");
        }
    }

    /// <summary>What <see cref="ConfirmTlsStillInUseAsync"/> does with the answer of <see cref="TlsInUseSql"/>: an encrypted session moves the seen time.</summary>
    internal static void ApplyTlsConfirmation(object? ssl, string? host, int port)
    {
        if (ssl is true)
        {
            PostgresServerCertificateObserver.ConfirmStillPresented(host, port, DateTime.UtcNow);
        }
    }

    private static void ApplyTlsObservation(object? ssl, NpgsqlConnectionStringBuilder settings)
    {
        if (ssl is false)
        {
            PostgresServerCertificateObserver.NotePlaintext(settings.Host, settings.Port);
        }
    }

    private static NpgsqlDataSource BuildDataSource(string connectionString)
    {
        var builder = PostgresTlsChainPolicy.CreateDataSourceBuilder(connectionString);
        /* #6143: Npgsql reads pg_type once per data source, on its first physical connection and before the
           initializer below. Turning that off makes the first statement on a target connection the caller's own, so a
           server's own search_path setting can't change how a connection reads. Npgsql then knows only built-in
           types: a column of any other type ("char", regclass, an enum, an extension type, a record) throws on read,
           so cast it to text in the SQL. */
        builder.ConfigureTypeLoading(typeLoading => typeLoading.EnableTypeLoading(false));
        var settings = builder.ConnectionStringBuilder;
        var pinned = MonitoredServerConnection.CarriesPin(settings.Options);
        /* #12189: a server that stopped offering TLS under SSL Mode Prefer or Allow still shows the certificate it used to unless each new
           physical connection says whether it ended up encrypted. Require and the verifying modes cannot open without TLS. */
        var notesTls = settings.SslMode is SslMode.Prefer or SslMode.Allow;
        if (pinned || notesTls)
        {
            var label = $"{settings.Host}/{settings.Database}";
            builder.UsePhysicalConnectionInitializer(
                connection =>
                {
                    if (pinned)
                    {
                        using var command = new NpgsqlCommand(PgOwnStatement.Mark(SearchPathSql), connection);
                        DarlingServerConnector.EnsureSearchPathPinned(command.ExecuteScalar() as string, label);
                    }

                    if (notesTls)
                    {
                        NoteTls(connection, settings);
                    }
                },
                async connection =>
                {
                    if (pinned)
                    {
                        await using var command = new NpgsqlCommand(PgOwnStatement.Mark(SearchPathSql), connection);
                        /* The initializer runs inside the open and has no token of its own: it runs under the token of the open that is running it, so
                           the connect budget of PostgresConnectionOpen ends it (CancellationToken.None for an open made any other way). */
                        DarlingServerConnector.EnsureSearchPathPinned(
                            await command.ExecuteScalarAsync(PostgresConnectionOpen.CurrentOpenToken) as string, label);
                    }

                    if (notesTls)
                    {
                        await NoteTlsAsync(connection, settings, PostgresConnectionOpen.CurrentOpenToken);
                    }
                });
        }

        return builder.Build();
    }

    public DbCommand CreateCommand(CollectorQuery query, DbConnection connection, int commandTimeoutSeconds)
    {
        if (connection is not NpgsqlConnection npgsqlConnection)
        {
            throw new ArgumentException(
                $"PostgreSQL provider requires an NpgsqlConnection, got {connection?.GetType().Name ?? "null"}",
                nameof(connection));
        }

        var command = new NpgsqlCommand(PgOwnStatement.Mark(query.Text), npgsqlConnection) { CommandTimeout = commandTimeoutSeconds };

        foreach (var parameter in query.Parameters)
        {
            command.Parameters.Add(ToNpgsqlParameter(parameter));
        }

        return command;
    }

    /// <summary>
    /// Maps a collector parameter to its PostgreSQL type. The <c>NVarChar128</c>/<c>NVarChar260</c> lengths are dropped: they match SQL Server
    /// column widths and <c>text</c> has no length. <c>DateTime2</c> maps to <c>timestamp</c> without time zone (the store's naive-UTC
    /// convention). Npgsql refuses a <c>DateTimeKind.Utc</c> value for that type, so a collector's UTC time is bound without its kind (#12780).
    /// </summary>
    private static NpgsqlParameter ToNpgsqlParameter(CollectorParameter parameter) => parameter.Type switch
    {
        CollectorParameterType.DateTime2 => new NpgsqlParameter(parameter.Name, NpgsqlDbType.Timestamp)
        {
            Value = parameter.Value is DateTime time ? DateTime.SpecifyKind(time, DateTimeKind.Unspecified) : parameter.Value ?? DBNull.Value,
        },
        CollectorParameterType.NVarChar128 => new NpgsqlParameter(parameter.Name, NpgsqlDbType.Text) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.NVarChar260 => new NpgsqlParameter(parameter.Name, NpgsqlDbType.Text) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.Int32 => new NpgsqlParameter(parameter.Name, NpgsqlDbType.Integer) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.BigInt => new NpgsqlParameter(parameter.Name, NpgsqlDbType.Bigint) { Value = parameter.Value ?? DBNull.Value },
        _ => throw new ArgumentOutOfRangeException(nameof(parameter), parameter.Type, "Unmapped collector parameter type"),
    };

    /// <summary>
    /// SQLSTATE classification. Aurora quirks: 0A000 is returned for <c>pg_stat_wal</c>, and a 55-class error for
    /// <c>aurora_stat_optimized_reads_cache()</c> when disabled. 57014 covers a target <c>statement_timeout</c>, <c>pg_cancel_backend()</c>
    /// and Npgsql's own <c>CommandTimeout</c> cancel. The code cannot tell them apart, so
    /// <c>CollectorFaultCancelOrigin</c> names the side.
    /// </summary>
    public CollectorTargetFault Classify(Exception exception, bool yieldsOnLockTimeout)
    {
        if (exception.Data.Contains(OpenTimedOutKey))
        {
            return CollectorTargetFault.ConnectionFatal;
        }

        /* Unwrapped OR wrapped. Npgsql surfaces a command timeout as an NpgsqlException whose INNER
           exception is the TimeoutException — the bare shape is what a test constructs, not what the driver
           throws. Checking only the outer type sent every real command timeout down the NpgsqlException arm
           below and classified it ConnectionFatal, so a slow query forced a reconnect: precisely the
           reconnect storm the SQLSTATE arm is careful to avoid. */
        if (exception is TimeoutException
            || exception.InnerException is TimeoutException
            || (exception is NpgsqlException && exception.GetBaseException() is TimeoutException))
        {
            return CollectorTargetFault.CommandTimeout;
        }

        if (exception is not PostgresException pg)
        {
            /* A connection-level Npgsql failure that never reached the server carries no SQLSTATE. */
            return exception is NpgsqlException ? CollectorTargetFault.ConnectionFatal : CollectorTargetFault.Unclassified;
        }

        var state = pg.SqlState ?? string.Empty;

        if (state.StartsWith("08", StringComparison.Ordinal)
            || state is "57P01" or "57P02" or "57P03"
            /* A refused login (invalid authorization, wrong password) ends the session's standing: dropping the runtime
               stops every read that rests on the old login, including the RDS and Performance Insights reads. */
            || state is "28000" or "28P01")
        {
            return CollectorTargetFault.ConnectionFatal;
        }

        return state switch
        {
            "42501" => CollectorTargetFault.Permissions,
            "42P01" or "42883" => CollectorTargetFault.ObjectMissing,
            "0A000" => CollectorTargetFault.FeatureDisabled,
            "55000" or "55006" => CollectorTargetFault.FeatureDisabled,
            "55P03" => yieldsOnLockTimeout ? CollectorTargetFault.LockTimeoutYield : CollectorTargetFault.Unclassified,
            "57014" => CollectorTargetFault.CommandTimeout,
            _ => CollectorTargetFault.Unclassified,
        };
    }

    public string WithDatabase(string connectionString, string databaseName)
        => new NpgsqlConnectionStringBuilder(connectionString) { Database = databaseName }.ConnectionString;

    /// <summary>
    /// Enumerates from the current connection, since <c>pg_database</c> is a shared catalog, skipping templates and databases closed to
    /// connections.
    /// <para>RDS leaves <c>rdsadmin</c> looking like a user database but <c>pg_hba.conf</c> rejects it (28000), so it is excluded by name,
    /// like the SQL Server screen (#1565). It is a literal so an empty <c>excludedDatabases</c> produces no
    /// parameters.</para>
    /// </summary>
    public (string ConnectionString, CollectorQuery Query) BuildDatabaseListPlan(
        string connectionString, IReadOnlyList<string>? excludedDatabases, IReadOnlyList<string>? databaseScope)
    {
        /* #3477: the scope's allow-list rides the same statement as the exclusion, so both are the
           engine's own name comparison (datname byte for byte here — the NormalizeExcludedDatabases
           reasoning) and the composed predicate is scoped-in AND NOT excluded. The maintenance-
           database screen stays OUTSIDE both instruments: naming rdsadmin in a scope must not
           un-screen it. */
        var (scopeClause, parameters) = DatabaseScopeFilter.Build(databaseScope, "datname");
        var (exclusionClause, exclusionParameters) = DatabaseExclusionFilter.Build(excludedDatabases, "datname");
        parameters.AddRange(exclusionParameters);

        return (connectionString, new CollectorQuery(
            $@"
SELECT datname
FROM pg_database
WHERE datallowconn
AND   NOT datistemplate
AND   datname <> '{ManagedMaintenanceDatabase}'
{scopeClause}
{exclusionClause}
ORDER BY datname",
            parameters));
    }

    /// <summary>
    /// The managed-platform maintenance database screened out of per-database fan-out. Named so a test asserts the exclusion by identity.
    /// One name, not a list: the field evidence (#2995) is always this database, and <c>cloudsqladmin</c> and <c>azure_maintenance</c> have
    /// never been measured on a monitored target.
    /// </summary>
    internal const string ManagedMaintenanceDatabase = PerformanceMonitor.Darling.Storage.DarlingPgSessionStatesReader.ManagedMaintenanceDatabase;
}
