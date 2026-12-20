/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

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
/// The PostgreSQL implementation of <see cref="ITargetProvider"/>, covering Amazon Aurora PostgreSQL.
/// Npgsql is already a dependency of this project — it is the store driver — so monitoring a Postgres
/// target needs no new package, only this.
/// <para>Classification is by SQLSTATE, not by message text. PostgreSQL's SQLSTATEs are stable across
/// versions and locales; its error messages are neither.</para>
/// </summary>
public sealed class PostgresTargetProvider : ITargetProvider
{
    public static readonly PostgresTargetProvider Instance = new();

    public CollectorTargetEngine Engine => CollectorTargetEngine.PostgreSql;

    public DbConnection CreateConnection(string connectionString) => CreatePinnedConnection(connectionString);

    /* #6143: one data source per connection string, as Npgsql's own pool keeps one per connection string. */
    private static readonly ConcurrentDictionary<string, Lazy<NpgsqlDataSource>> s_dataSources = new(StringComparer.Ordinal);

    /// <summary>The read the physical-connection check runs (#6143).</summary>
    internal const string SearchPathSql = "SELECT pg_catalog.current_setting('search_path')";

    /// <summary>
    /// #6143: a connection to a PostgreSQL target. When the connection string carries the search_path pin
    /// (<see cref="MonitoredServerConnection.PinnedSearchPathOption"/>), every new physical connection reads its
    /// search_path once, before any caller's statement, and is refused with
    /// <see cref="DarlingServerConnector.EnsureSearchPathPinned"/>'s precondition when a pooler dropped the pin. The
    /// connect-time check covers only the first session; this covers each one opened after it. A connection string
    /// without the pin is not a monitoring connection the service built and is opened as before.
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
    /// is not encrypted, so a server that turned TLS off stops showing the certificate it used to. A failed read changes nothing and never fails the
    /// open: the read is an observation, and a server that speaks the protocol without <c>pg_stat_ssl</c> must still be monitored.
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
    /// #12189: a collection tick that opened <paramref name="connection"/> from the pool says here whether its session is still encrypted. A pooled
    /// physical connection handshakes once, so the validation callback alone leaves a continuously monitored server's certificate last seen at that one
    /// handshake, and its expiry warning would stop after the stale window. When a certificate is recorded for the connection's host and port and its seen
    /// time is older than <see cref="TlsConfirmInterval"/>, this reads <see cref="TlsInUseSql"/> on the connection and an encrypted answer moves the
    /// seen time (<see cref="PostgresServerCertificateObserver.ConfirmStillPresented"/>). Any other tick sends nothing, so the read costs one
    /// statement per server per interval. An unencrypted session changes nothing: <see cref="NoteTls"/> has already forgotten the certificate when the
    /// physical connection opened without TLS. A failed read changes nothing and never fails the open.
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
    /// Maps a collector parameter to its PostgreSQL type.
    /// <para>Two deliberate choices. First, the <c>NVarChar128</c>/<c>NVarChar260</c> lengths are
    /// dropped: those exist to match SQL Server column widths, and PostgreSQL's <c>text</c> has no
    /// length to declare — carrying a bogus length would imply a constraint the engine does not
    /// have. Second, <c>DateTime2</c> maps to <c>timestamp</c> WITHOUT time zone, matching the store's
    /// own naive-UTC convention; mapping it to <c>timestamptz</c> would make Npgsql reject a
    /// <c>DateTimeKind.Unspecified</c> value, and every timestamp in this product is Unspecified.</para>
    /// </summary>
    private static NpgsqlParameter ToNpgsqlParameter(CollectorParameter parameter) => parameter.Type switch
    {
        CollectorParameterType.DateTime2 => new NpgsqlParameter(parameter.Name, NpgsqlDbType.Timestamp) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.NVarChar128 => new NpgsqlParameter(parameter.Name, NpgsqlDbType.Text) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.NVarChar260 => new NpgsqlParameter(parameter.Name, NpgsqlDbType.Text) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.Int32 => new NpgsqlParameter(parameter.Name, NpgsqlDbType.Integer) { Value = parameter.Value ?? DBNull.Value },
        CollectorParameterType.BigInt => new NpgsqlParameter(parameter.Name, NpgsqlDbType.Bigint) { Value = parameter.Value ?? DBNull.Value },
        _ => throw new ArgumentOutOfRangeException(nameof(parameter), parameter.Type, "Unmapped collector parameter type"),
    };

    /// <summary>
    /// SQLSTATE-based classification. Every code here was observed on our own Aurora fleet while
    /// probing which monitoring sources are readable, not taken from documentation:
    /// <list type="bullet">
    /// <item>42501 — <c>pg_monitor</c> lacks the grant (e.g. <c>aurora_stat_logical_wal_cache()</c>,
    /// which needs <c>rds_replication</c>).</item>
    /// <item>42P01 / 42883 — the relation or function is not there, which is how a version-gated
    /// feature or an uncreated extension presents (<c>pg_stat_statements</c> in a database where the
    /// view was never created; <c>apg_plan_mgmt.dba_plans</c> without the extension).</item>
    /// <item>0A000 — <c>feature_not_supported</c>. Aurora returns this for <c>pg_stat_wal</c>.</item>
    /// <item>55000 / 55P03 — the object is not in the right state, or a lock could not be taken.
    /// Aurora raises a 55-class error for <c>aurora_stat_optimized_reads_cache()</c> when the feature
    /// is disabled, which a naive collector logs as a failure every single cycle.</item>
    /// <item>57014 — <c>query_canceled</c>. A <c>statement_timeout</c> on the target produces it, and so
    /// do <c>pg_cancel_backend()</c> and the client CancelRequest Npgsql sends on its own
    /// <c>CommandTimeout</c>: all three ran out of time, which is why one answer covers them, and none of
    /// them is identifiable from the code, which is why naming the side that cancelled belongs to
    /// <c>CollectorFaultCancelOrigin</c> and not here.</item>
    /// <item>08* — connection exceptions; 57P01/57P02/57P03 — shutdown and unavailability.</item>
    /// </list>
    /// </summary>
    public CollectorTargetFault Classify(Exception exception, bool yieldsOnLockTimeout)
    {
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
    /// Enumerates from wherever the service is already connected — <c>pg_database</c> is a shared
    /// catalog, so unlike SQL Server there is no equivalent of hopping to <c>master</c> first.
    /// <para>All three filters are load-bearing, and each screens a different kind of database that
    /// cannot be collected from. <c>datistemplate</c> excludes <c>template0</c> and <c>template1</c>;
    /// <c>template0</c> in particular is frozen and rejects connections outright, so including it would
    /// guarantee one failed connection per collection cycle forever. <c>datallowconn</c> excludes any
    /// database an administrator has deliberately closed — most often one mid-restore or being retired,
    /// exactly the databases where an extra connection attempt is least welcome.</para>
    /// <para><c>rdsadmin</c> is the managed-platform maintenance database, and it needs its own screen
    /// because the other two cannot see it: RDS leaves <c>datallowconn = true</c> and
    /// <c>datistemplate = false</c> on it, so it enumerates like a user database, and then
    /// <c>pg_hba.conf</c> rejects the connection (SQLSTATE 28000) for every principal a customer can
    /// hold. Excluded by name rather than behind a managed-mode gate, matching the SQL Server screen
    /// (#1565), which lists the vendor management databases unconditionally on the same reasoning: the
    /// names are vendor-controlled, so they cannot collide with real customer data, and no target flag
    /// has to be threaded down here to be trusted. Self-hosted PostgreSQL has no such database, so the
    /// filter removes nothing there.</para>
    /// <para>A name literal, not a parameter, precisely because it is not operator input — the
    /// <c>excludedDatabases</c> parameters carry configured names, and keeping this out of that set
    /// leaves an empty exclusion list producing no parameters at all.</para>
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
    /// The managed-platform maintenance database screened out of per-database fan-out.
    /// <para>Named rather than inlined so the exclusion is assertable by identity: a test that retypes
    /// the string proves the transcription, not the screen. Deliberately one name and not a list — the
    /// field evidence (#2995) is that the failure is always exactly this database, and the other
    /// providers' equivalents (<c>cloudsqladmin</c>, <c>azure_maintenance</c>) have never been measured
    /// on a monitored target, so adding them would be excluding databases nobody has seen.</para>
    /// </summary>
    internal const string ManagedMaintenanceDatabase = PerformanceMonitor.Darling.Storage.DarlingPgSessionStatesReader.ManagedMaintenanceDatabase;
}
