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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The connect gate's check of the store version. A store older than the Viewer is refused, so the Viewer's reads and writes name
/// every column this build knows and carry no branch for an older store (#14530).
/// </summary>
public sealed partial class ViewerDataService
{
    private const string InvalidSchemaNameSqlState = "3F000";

    /// <summary>How long an unknown store version stands before the Viewer asks the store again.</summary>
    internal static readonly TimeSpan StoreVersionRecheckInterval = TimeSpan.FromMinutes(5);

    private bool _storeVersionKnown;
    private DateTime _storeVersionAskedUtc;
    private string? _loggedStoreVersionProblem;
    private volatile string? _storeRefusal;

    /// <summary>The message that refused the store, or null. It stands for the life of this data service: a new connection is a new
    /// service, and that one asks for the version again.</summary>
    internal string? StoreRefusal => _storeRefusal;

    /// <summary>The store schema version this Viewer needs: the newest migration it knows.</summary>
    public static int RequiredStoreSchemaVersion => StorageVersion.SchemaVersion;

    /// <summary>One read of the store version. <c>Version</c> is null when the store lacks the version function, which makes it older
    /// than <see cref="PgStoreVersionsFunction.Version"/>, and when the read failed, which says nothing about its age.</summary>
    internal readonly record struct StoreVersionRead(int? Version, bool FunctionMissing);

    /// <summary>The message that refuses the store, or null when it is new enough or its version is unknown.</summary>
    internal static string? StoreVersionRefusal(StoreVersionRead read)
    {
        const string HowToUpdate = "Update or restart the Darling service so it migrates the store, then reopen the viewer.";
        if (read.FunctionMissing)
        {
            return $"The Darling store is older than this viewer, which needs schema v{RequiredStoreSchemaVersion}. " + HowToUpdate;
        }

        return read.Version is int version && version < RequiredStoreSchemaVersion
            ? $"The Darling store is at schema v{version}, but this viewer needs v{RequiredStoreSchemaVersion}. " + HowToUpdate
            : null;
    }

    /// <summary>The data source of the store. Every read and write opens its connection here, also through an object that holds the
    /// source itself, so a refused store is closed to all of them.</summary>
    private NpgsqlDataSource CreateRefusableDataSource(string connectionString)
    {
        var builder = PostgresTlsChainPolicy.CreateDataSourceBuilder(connectionString);
        builder.UsePhysicalConnectionInitializer(
            _ => ThrowIfRefused(),
            _ =>
            {
                ThrowIfRefused();
                return Task.CompletedTask;
            });
        return builder.Build();
    }

    private void ThrowIfRefused()
    {
        if (_storeRefusal is { } refusal)
        {
            throw new ViewerStoreRefusedException(refusal);
        }
    }

    private void RefuseStore(string refusal)
    {
        _storeRefusal = refusal;

        /* The initializer runs only on a new connection, so the pooled ones have to go. One that is in use closes when it is returned. */
        _dataSource.Clear();
    }

    /// <summary>Asks the store for its version and returns the message that refuses it, or null to let the Viewer use it.
    /// A refused store is not asked again.</summary>
    internal async Task<string?> CheckStoreVersionAsync(DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        if (_storeRefusal is null)
        {
            _storeVersionAskedUtc = nowUtc;
            var read = await ReadStoreVersionAsync(cancellationToken);
            _storeVersionKnown = read.Version is not null || read.FunctionMissing;
            if (StoreVersionRefusal(read) is { } refusal)
            {
                RefuseStore(refusal);
            }
        }

        return _storeRefusal;
    }

    /// <summary><see cref="CheckStoreVersionAsync"/> again when the last answer was unknown and is
    /// <see cref="StoreVersionRecheckInterval"/> old. Null, with no read, otherwise.</summary>
    internal async Task<string?> RecheckUnknownStoreVersionAsync(DateTime nowUtc, CancellationToken cancellationToken = default) =>
        _storeVersionKnown || nowUtc - _storeVersionAskedUtc < StoreVersionRecheckInterval
            ? null
            : await CheckStoreVersionAsync(nowUtc, cancellationToken);

    /// <summary>Reads the applied migration ids through <c>collect.darling_store_versions()</c>.</summary>
    internal async Task<StoreVersionRead> ReadStoreVersionAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            await using var command = _dataSource.CreateCommand("SELECT * FROM collect.darling_store_versions()");
            command.CommandTimeout = ViewerCommandDeadlines.ConnectGateSeconds;
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            var applied = new List<int>();
            while (await reader.ReadAsync(cancellationToken))
            {
                applied.Add(reader.GetInt32(0));
            }

            if (applied.Count > 0)
            {
                return new StoreVersionRead(PgMigrations.EffectiveStoreVersion(applied), FunctionMissing: false);
            }

            LogStoreVersionProblem("The store lists no applied migration, so its version is unknown.");
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedFunction or InvalidSchemaNameSqlState)
        {
            return new StoreVersionRead(null, FunctionMissing: true);
        }
        catch (PostgresException ex) when (ex.SqlState == InsufficientPrivilegeSqlState)
        {
            LogStoreVersionProblem($"The store refused the version read ({ex.MessageText}), so its version is unknown. "
                + $"Run this as the store's owner: {await StoreVersionGrantAsync(cancellationToken)}");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            LogStoreVersionProblem($"The store version read failed, so the version is unknown: {ex.Message}");
        }

        return new StoreVersionRead(null, FunctionMissing: false);
    }

    /// <summary>The statements that let this login read the version. The store quotes the login's name.</summary>
    internal async Task<string> StoreVersionGrantAsync(CancellationToken cancellationToken)
    {
        try
        {
            await using var command = _dataSource.CreateCommand(@"
SELECT pg_catalog.format(
    CASE WHEN pg_catalog.has_schema_privilege('collect', 'USAGE') THEN '' ELSE 'GRANT USAGE ON SCHEMA collect TO %1$I; ' END
    || 'GRANT EXECUTE ON FUNCTION collect.darling_store_versions() TO %1$I;', current_user)");
            command.CommandTimeout = ViewerCommandDeadlines.ConnectGateSeconds;
            return (string)(await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken)))!;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return "GRANT EXECUTE ON FUNCTION collect.darling_store_versions() TO the login this viewer connects with;";
        }
    }

    private void LogStoreVersionProblem(string problem)
    {
        if (problem != _loggedStoreVersionProblem)
        {
            _loggedStoreVersionProblem = problem;
            ViewerLogger.Warn("App", problem);
        }
    }
}
