/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The single credential-resolution point for connection-string consumers: wraps the static fail-closed atomic-tuple
/// resolution on <see cref="ServerConnection"/>. Depends only on <see cref="CredentialService"/> and
/// <see cref="IProfileLookup"/>, never <see cref="ProfileManager"/>. A null lookup means no profiles, so every server
/// uses its own inline auth.
/// </summary>
public sealed class CredentialResolver
{
    private readonly CredentialService _credentialService;
    private readonly IProfileLookup? _profileLookup;
    private readonly ServerHostBindings? _hostBindings;
    private readonly LeftHostConnections? _leftHosts;

    /// <param name="hostBindings">This user's confirmed hosts. When set, every connection string is refused for a server
    /// whose host (or Query Store replica) is not the one this user confirmed. <see cref="ServerManager.CredentialResolver"/>
    /// always passes its own; null only where a test builds a resolver by hand.</param>
    public CredentialResolver(CredentialService credentialService, IProfileLookup? profileLookup, ServerHostBindings? hostBindings = null)
    {
        _credentialService = credentialService;
        _profileLookup = profileLookup;
        _hostBindings = hostBindings;
    }

    /// <param name="leftHosts">The connections <see cref="GetConnectionString"/> answers for a host a server was edited away from.</param>
    internal CredentialResolver(CredentialService credentialService, IProfileLookup? profileLookup, ServerHostBindings hostBindings, LeftHostConnections leftHosts)
        : this(credentialService, profileLookup, hostBindings) => _leftHosts = leftHosts;

    /// <summary>
    /// Throws <see cref="ServerHostNotConfirmedException"/> when this user has not confirmed the host the server names now,
    /// before any saved password, secret or sign-in is read for it.
    /// </summary>
    public void RequireConfirmedHost(ServerConnection server)
    {
        if (_hostBindings?.Check(server) is { } change)
            throw new ServerHostNotConfirmedException(change.Describe(server));
    }

    /// <summary>
    /// The underlying credential service (for the rare consumer that still needs raw access).
    /// </summary>
    public CredentialService CredentialService => _credentialService;

    /// <summary>
    /// Resolves a connection string for the server (profile-or-self, fail-closed). Throws
    /// "credential profile '{id}' not found" if the server references a missing profile. A definition taken from
    /// <see cref="LeftHostConnections"/> answers the string that passed the check before the edit, and reads no saved password.
    /// </summary>
    public string GetConnectionString(ServerConnection server)
    {
        if (_leftHosts?.ConnectionStringOf(server) is { } leftHostConnection)
            return leftHostConnection;

        RequireConfirmedHost(server);
        return ServerConnection.ResolveConnectionString(server, _credentialService, _profileLookup);
    }

    /// <summary>
    /// The Query Store replica's connection string (#6254), or null when the server has no replica set.
    /// </summary>
    public string? GetQueryStoreReplicaConnectionString(ServerConnection server)
    {
        RequireConfirmedHost(server);
        return ServerConnection.ResolveQueryStoreReplicaConnectionString(server, _credentialService, _profileLookup);
    }

    /// <summary>
    /// Resolves a connection string targeting the server's UtilityDatabase when set.
    /// </summary>
    public string GetUtilityConnectionString(ServerConnection server)
    {
        RequireConfirmedHost(server);
        return ServerConnection.ResolveUtilityConnectionString(server, _credentialService, _profileLookup);
    }

    /// <summary>
    /// Resolves a connection string for a NAMED database (#2407). Azure SQL Database has no cross-database execution,
    /// so a proc that reads a database must run inside it.
    /// </summary>
    public string GetConnectionStringForDatabase(ServerConnection server, string databaseName)
    {
        RequireConfirmedHost(server);
        return ServerConnection.ResolveConnectionStringForDatabase(server, databaseName, _credentialService, _profileLookup);
    }

    /// <summary>
    /// The connection string a live plan of a row of <paramref name="databaseName"/> is read on (#13640). An Azure SQL Database shows only the
    /// connected database's plans and refuses a call into another one, so there it targets the row's database. Any other or unknown
    /// edition, and a row without a database, keeps the registration's.
    /// </summary>
    public string GetLivePlanConnectionString(ServerConnection server, int engineEdition, string? databaseName)
        => engineEdition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition && !string.IsNullOrWhiteSpace(databaseName)
            ? GetConnectionStringForDatabase(server, databaseName)
            : GetConnectionString(server);

    /// <summary>
    /// Profile-aware stored-credential check (N-1).
    /// </summary>
    public bool HasStoredCredentials(ServerConnection server)
        => ServerConnection.HasStoredCredentials(server, _credentialService, _profileLookup);
}
