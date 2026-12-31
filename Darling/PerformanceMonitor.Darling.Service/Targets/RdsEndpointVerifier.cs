/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.RDS;
using Amazon.RDS.Model;
using Microsoft.Data.SqlClient;
using Npgsql;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The connected host is not the endpoint AWS reports for the instance or cluster its name spells, or AWS does not
/// know that id. Raised before any RDS or Performance Insights read, and the runner records a PERMISSIONS outcome.
/// </summary>
public class RdsEndpointMismatchException : Exception
{
    public RdsEndpointMismatchException(string message) : base(message)
    {
    }
}

/// <summary>
/// The target refused a fresh, unpooled login, so no RDS or Performance Insights read runs. Travels like
/// <see cref="RdsEndpointMismatchException"/> and names the login, never the AWS side.
/// </summary>
public sealed class RdsTargetLoginException : RdsEndpointMismatchException
{
    public RdsTargetLoginException(string message) : base(message)
    {
    }
}

/// <summary>One instance of an Aurora cluster, or the instance itself, as the ownership check's describe call reports it (#12056).</summary>
/// <param name="MemberId">The instance identifier.</param>
/// <param name="Role">writer or reader for a cluster member, instance for a stand-alone instance, replica for a read replica.</param>
/// <param name="ParameterGroupStatus">AWS's text: for a cluster member <c>DBClusterParameterGroupStatus</c>, for an instance the distinct
/// <c>ParameterApplyStatus</c> of its parameter groups. <c>pending-reboot</c> means a parameter change waits for a reboot.</param>
/// <param name="AllocatedStorageGb">#12274: the allocated storage in GiB of an instance added by its own endpoint. Null for Aurora, which has none
/// of its own, and for the members of a cluster endpoint.</param>
/// <param name="MaxAllocatedStorageGb">#12274: the storage autoscaling ceiling in GiB when autoscaling is on, else null.</param>
/// <param name="InstanceClass">The instance class. Null when AWS did not say or the describe call failed.</param>
/// <param name="StorageType">The storage type, a cluster's repeated on each member. Null means unknown.</param>
/// <param name="MinAcu">The Serverless v2 minimum capacity in ACUs, a cluster's repeated on each member.</param>
/// <param name="MaxAcu">The Serverless v2 maximum capacity in ACUs, a cluster's repeated on each member.</param>
/// <param name="Status">#13242: a stand-alone instance's status, for example available. Null for a cluster member.</param>
/// <param name="Iops">#13242: a stand-alone instance's provisioned IOPS. Null for gp2, whose reply has none.</param>
/// <param name="ThroughputMib">#13242: a stand-alone instance's provisioned throughput in MiB per second.</param>
/// <param name="MultiAz">#13242: whether a stand-alone instance has a standby in another zone.</param>
public sealed record RdsMemberShape(
    string MemberId, string Role, string? ParameterGroupStatus, int? AllocatedStorageGb = null, int? MaxAllocatedStorageGb = null,
    string? InstanceClass = null, string? StorageType = null, double? MinAcu = null, double? MaxAcu = null,
    string? Status = null, int? Iops = null, int? ThroughputMib = null, bool? MultiAz = null);

/// <summary>The members the ownership check's describe call reported, and the time AWS was asked (#12056).</summary>
public sealed record RdsEndpointShape(DateTime ObservedUtc, IReadOnlyList<RdsMemberShape> Members);

/// <summary>
/// Before an RDS or Performance Insights read, confirms with AWS that the connected host is the endpoint of the instance or
/// cluster the host names (<see cref="RdsEndpoint.TryParse"/> takes the id from the first label), via <c>DescribeDBInstances</c>
/// or, for a cluster, reader or custom endpoint, <c>DescribeDBClusters</c>. An unknown id is a mismatch. Hosts compare ASCII,
/// case-insensitive, trailing dot trimmed.
/// <para>Verdicts are cached per (server id, host, id, credential scope), at most <see cref="MaxEntries"/> per cache: a match an
/// hour, a mismatch five minutes, so a fixed AWS side heals quickly and a recreated instance is not trusted for long. A failed
/// Describe call (denied, throttled) is not cached and propagates like a denied log call.</para>
/// <para>A match counts only while the target accepted an unpooled login within the match lifetime, so a revoked role ends the
/// reads even with a pooled session open. A refused login is remembered five minutes, so the target sees at most one fresh login
/// per server in that window.</para>
/// <para>The describe answer (members, roles, parameter group status) and the time AWS was asked are read back with
/// <see cref="ShapeOf"/> (#12056). A mismatch keeps no shape.</para>
/// <para>The credential scope is "" for process credentials, or the role identity of a server reading under its own role (#5452).</para>
/// </summary>
public sealed class RdsEndpointVerifier
{
    private static readonly TimeSpan MatchLifetime = TimeSpan.FromHours(1);
    private static readonly TimeSpan MismatchLifetime = TimeSpan.FromMinutes(5);

    /// <summary>The login probe waits this long for the target to accept a fresh connection.</summary>
    internal const int LoginProbeSeconds = 5;

    /// <summary>The most entries either cache keeps; past it the oldest entry goes.</summary>
    internal const int MaxEntries = 4096;

    /* The test assembly's older fixtures predate the check and answer neither Describe call. This switch lets their
       default verifier skip it; the new tests construct a verifier with enforce: true. A pin test keeps this name out
       of every other file in the service. */
    internal static bool TestOnlySkipCheck { get; set; }

    private readonly Func<DateTime> _clock;
    private readonly bool _enforce;
    private readonly Func<string?, CancellationToken, Task<string?>> _loginProbe;
    private readonly ConcurrentDictionary<(int ServerId, string Host, string Id, string Scope), (bool Matches, DateTime AtUtc)> _verdicts = new();
    private readonly ConcurrentDictionary<(int ServerId, string Host, string Id, string Scope), RdsEndpointShape> _shapes = new();
    private readonly ConcurrentDictionary<(int ServerId, string Host), DateTime> _logins = new();
    private readonly ConcurrentDictionary<(int ServerId, string Host), (string Failure, DateTime AtUtc)> _loginRefusals = new();

    /// <summary>The verifier every product caller uses: it enforces, with the real login probe.</summary>
    public RdsEndpointVerifier() : this(null, null, null)
    {
    }

    /// <summary>The log source's form: a clock for its own windows, and the same checks as the parameterless one.</summary>
    internal RdsEndpointVerifier(Func<DateTime>? clock) : this(clock, null, null)
    {
    }

    /* Private so no product caller can switch the check off or swap the login probe: the tests reach it through
       ForTests, and a pin test keeps that name out of every other file in the service. */
    private RdsEndpointVerifier(
        Func<DateTime>? clock, bool? enforce, Func<string?, CancellationToken, Task<string?>>? loginProbe)
    {
        _clock = clock ?? (() => DateTime.UtcNow);
        _enforce = enforce ?? !TestOnlySkipCheck;
        _loginProbe = loginProbe ?? ProbeLoginAsync;
    }

    /// <summary>
    /// The tests' way in. <paramref name="loginProbe"/> answers null when the target accepted a fresh login, otherwise
    /// what failed.
    /// </summary>
    internal static RdsEndpointVerifier ForTests(
        Func<DateTime>? clock = null, bool enforce = true, Func<string?, CancellationToken, Task<string?>>? loginProbe = null)
        => new(clock, enforce, loginProbe);

    /// <summary>
    /// Host names compare equal ignoring case and trailing dots. A host with a non-ASCII or control character
    /// normalizes to the empty string, which matches nothing. Only ordinary spaces at either end are trimmed.
    /// </summary>
    public static string Normalize(string? host)
    {
        var raw = host ?? string.Empty;

        if (raw.Any(character => character > 0x7F || char.IsControl(character)))
        {
            return string.Empty;
        }

        return raw.Trim(' ').TrimEnd('.').ToLowerInvariant();
    }

    /// <summary>Whether <paramref name="host"/> is one of the addresses AWS reported.</summary>
    public static bool Matches(string host, IEnumerable<string?> reported)
    {
        var wanted = Normalize(host);

        return wanted.Length > 0
            && reported.Any(address => Normalize(address) is { Length: > 0 } normalized
                && string.Equals(normalized, wanted, StringComparison.OrdinalIgnoreCase));
    }

    internal static string MismatchMessage(string host, RdsEndpoint.Parsed parsed)
        => $"The host '{host}' does not match the endpoint AWS reports for RDS "
            + $"{(parsed.Kind == RdsEndpointKind.Instance ? "instance" : "cluster")} '{parsed.Identifier}', "
            + "so Darling does not ask AWS about this server.";

    internal static string LoginMessage(string host, string detail)
        => $"The login to '{host}' could not be confirmed with a fresh connection ({detail}), "
            + "so Darling does not ask AWS about this server.";

    internal int CachedVerdictCount => _verdicts.Count;

    internal int CachedLoginCount => _logins.Count;

    internal int CachedLoginRefusalCount => _loginRefusals.Count;

    /// <summary>Forgets every verdict and login held for <paramref name="serverId"/> (its definition changed).</summary>
    public void ClearServer(int serverId)
    {
        foreach (var key in _verdicts.Keys.Where(key => key.ServerId == serverId).ToList())
        {
            _verdicts.TryRemove(key, out _);
        }

        foreach (var key in _shapes.Keys.Where(key => key.ServerId == serverId).ToList())
        {
            _shapes.TryRemove(key, out _);
        }

        foreach (var key in _logins.Keys.Where(key => key.ServerId == serverId).ToList())
        {
            _logins.TryRemove(key, out _);
        }

        foreach (var key in _loginRefusals.Keys.Where(key => key.ServerId == serverId).ToList())
        {
            _loginRefusals.TryRemove(key, out _);
        }
    }

    /// <param name="loginConnectionString">The target's connection string, for the fresh login a match requires.
    /// Null or empty is a failed login.</param>
    /// <param name="credentialScope">"" for the process credentials; the role identity under #5452.</param>
    /// <exception cref="RdsEndpointMismatchException">AWS reports no endpoint equal to <paramref name="host"/>.</exception>
    /// <exception cref="RdsTargetLoginException">The target did not accept a fresh login.</exception>
    public async Task EnsureAsync(
        IAmazonRDS client, RdsEndpoint.Parsed parsed, string host, int serverId, CancellationToken cancellationToken,
        string? loginConnectionString = null, string credentialScope = "")
    {
        if (!_enforce)
        {
            return;
        }

        var key = (serverId, Normalize(host), parsed.Identifier.ToLowerInvariant(), credentialScope);
        var now = _clock();

        if (_verdicts.TryGetValue(key, out var held))
        {
            if (now - held.AtUtc < (held.Matches ? MatchLifetime : MismatchLifetime))
            {
                if (!held.Matches)
                {
                    throw new RdsEndpointMismatchException(MismatchMessage(host, parsed));
                }

                await EnsureLoginAsync(serverId, host, loginConnectionString, now, cancellationToken);
                return;
            }

            _verdicts.TryRemove(key, out _);
            _shapes.TryRemove(key, out _);
        }

        var (reported, shape) = await DescribeAsync(client, parsed, now, cancellationToken);
        var matches = Matches(host, reported);

        /* One more describe per verdict (hourly): a cluster's answer does not carry its members' instance classes. */
        if (matches && shape is not null && parsed.Kind != RdsEndpointKind.Instance)
        {
            shape = await WithInstanceClassesAsync(client, parsed.Identifier, shape, cancellationToken);
        }

        Store(_verdicts, key, (matches, now), entry => entry.Item2);

        if (matches && shape is not null)
        {
            Store(_shapes, key, shape, entry => entry.ObservedUtc);
        }
        else
        {
            _shapes.TryRemove(key, out _);
        }

        if (!matches)
        {
            throw new RdsEndpointMismatchException(MismatchMessage(host, parsed));
        }

        await EnsureLoginAsync(serverId, host, loginConnectionString, now, cancellationToken);
    }

    /// <summary>
    /// The members the last ownership check reported for this target, with the time AWS was asked, or null when no check has matched (or the
    /// check is switched off). Call it after <see cref="EnsureAsync"/>, which fills it when its verdict is new or has expired.
    /// </summary>
    public RdsEndpointShape? ShapeOf(RdsEndpoint.Parsed parsed, string host, int serverId, string credentialScope = "")
        => _shapes.TryGetValue((serverId, Normalize(host), parsed.Identifier.ToLowerInvariant(), credentialScope), out var shape) ? shape : null;

    /// <summary>
    /// Asks AWS for the shape again when the held one is older than <paramref name="maxAge"/> (#13242): an instance's status and a parameter
    /// change that waits for a reboot change within the hour a verdict lives. Call it after <see cref="EnsureAsync"/>.
    /// </summary>
    public async Task RefreshShapeAsync(
        IAmazonRDS client, RdsEndpoint.Parsed parsed, string host, int serverId, TimeSpan maxAge, CancellationToken cancellationToken, string credentialScope = "")
    {
        var now = _clock();

        if (ShapeOf(parsed, host, serverId, credentialScope) is not { } held || now - held.ObservedUtc <= maxAge)
        {
            return;
        }

        var (reported, shape) = await DescribeAsync(client, parsed, now, cancellationToken);

        if (shape is not null && Matches(host, reported))
        {
            Store(_shapes, (serverId, Normalize(host), parsed.Identifier.ToLowerInvariant(), credentialScope), shape, entry => entry.ObservedUtc);
        }
        else
        {
            /* The instance is gone or has another endpoint, so its last state is not stored again. */
            _shapes.TryRemove((serverId, Normalize(host), parsed.Identifier.ToLowerInvariant(), credentialScope), out _);
        }
    }

    /// <summary>A match is honoured only when an unpooled login to the target succeeded within the match lifetime.</summary>
    private async Task EnsureLoginAsync(
        int serverId, string host, string? connectionString, DateTime now, CancellationToken cancellationToken)
    {
        var key = (serverId, Normalize(host));

        if (_logins.TryGetValue(key, out var at))
        {
            if (now - at < MatchLifetime)
            {
                return;
            }

            _logins.TryRemove(key, out _);
        }

        if (_loginRefusals.TryGetValue(key, out var refused))
        {
            if (now - refused.AtUtc < MismatchLifetime)
            {
                throw new RdsTargetLoginException(LoginMessage(host, refused.Failure));
            }

            _loginRefusals.TryRemove(key, out _);
        }

        var failure = await _loginProbe(connectionString, cancellationToken);

        if (failure is not null)
        {
            Store(_loginRefusals, key, (failure, now), entry => entry.Item2);

            throw new RdsTargetLoginException(LoginMessage(host, failure));
        }

        Store(_logins, key, now, loggedInAt => loggedInAt);
    }

    /// <summary>Adds the entry; at <see cref="MaxEntries"/> the oldest one goes first.</summary>
    private static void Store<TKey, TValue>(
        ConcurrentDictionary<TKey, TValue> cache, TKey key, TValue value, Func<TValue, DateTime> atUtc)
        where TKey : notnull
    {
        if (cache.Count >= MaxEntries && !cache.ContainsKey(key))
        {
            /* A concurrent clear can empty the cache between the count and this walk: nothing to remove then. */
            var oldest = cache.OrderBy(pair => atUtc(pair.Value)).Select(pair => (KeyValuePair<TKey, TValue>?)pair).FirstOrDefault();

            if (oldest is { } entry)
            {
                cache.TryRemove(entry.Key, out _);
            }
        }

        cache[key] = value;
    }

    /// <summary>
    /// An unpooled login and SELECT 1 inside <see cref="LoginProbeSeconds"/> seconds. Null when it worked, otherwise the
    /// SQLSTATE or the exception type: never the exception's text, which can carry the address.
    /// </summary>
    internal static async Task<string?> ProbeLoginAsync(string? connectionString, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            return "no connection string";
        }

        try
        {
            if (new DbConnectionStringBuilder { ConnectionString = connectionString }.ContainsKey("Data Source"))
            {
                await ProbeSqlServerLoginAsync(connectionString, cancellationToken).ConfigureAwait(false);
                return null;
            }

            var builder = new NpgsqlConnectionStringBuilder(connectionString)
            {
                Pooling = false,
                Timeout = LoginProbeSeconds,
                CommandTimeout = LoginProbeSeconds,
            };

            /* #6143: no type loading, so SELECT 1 is the only statement this login runs. */
            await using var source = DarlingServerConnector.OpenWithoutTypeLoading(builder.ConnectionString);
            await using var connection = source.CreateConnection();
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var command = new NpgsqlCommand(PerformanceMonitor.Collectors.PgOwnStatement.Mark("SELECT 1;"), connection) { CommandTimeout = LoginProbeSeconds };
            await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);

            return null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (PostgresException pg)
        {
            return $"SQLSTATE {pg.SqlState}";
        }
        catch (SqlException sql)
        {
            return $"SQL Server error {sql.Number}";
        }
        catch (Exception ex)
        {
            return ex.GetType().Name;
        }
    }

    /// <summary>The same probe for a SQL Server (#13242): the login itself is the question, so no statement follows it.</summary>
    private static async Task ProbeSqlServerLoginAsync(string connectionString, CancellationToken cancellationToken)
    {
        var builder = new SqlConnectionStringBuilder(connectionString)
        {
            Pooling = false,
            ConnectTimeout = LoginProbeSeconds,
            ConnectRetryCount = 0,
        };

        await using var connection = new SqlConnection(builder.ConnectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<(List<string?> Addresses, RdsEndpointShape? Shape)> DescribeAsync(
        IAmazonRDS client, RdsEndpoint.Parsed parsed, DateTime now, CancellationToken cancellationToken)
    {
        /* An id AWS does not know reports no address, so it reads as a mismatch. */
        if (parsed.Kind == RdsEndpointKind.Instance)
        {
            DescribeDBInstancesResponse instances;

            try
            {
                instances = await client.DescribeDBInstancesAsync(
                    new DescribeDBInstancesRequest { DBInstanceIdentifier = parsed.Identifier }, cancellationToken);
            }
            catch (DBInstanceNotFoundException)
            {
                return ([], null);
            }

            var instance = instances.DBInstances?.FirstOrDefault();

            if (instance is null)
            {
                return ([], null);
            }

            var statuses = (instance.DBParameterGroups ?? [])
                .Select(group => group.ParameterApplyStatus)
                .Where(status => !string.IsNullOrEmpty(status))
                .Distinct(StringComparer.Ordinal)
                .ToList();

            var role = string.IsNullOrEmpty(instance.ReadReplicaSourceDBInstanceIdentifier) ? "instance" : "replica";

            if (!string.IsNullOrEmpty(instance.DBClusterIdentifier))
            {
                role = await ClusterRoleAsync(client, instance.DBClusterIdentifier, parsed.Identifier, cancellationToken) ?? role;
            }

            /* AWS answers 1 GiB for every Aurora instance: its storage belongs to the cluster (#14314). */
            var ownStorage = !IsAurora(instance.Engine);

            return (
                [instance.Endpoint?.Address],
                new RdsEndpointShape(
                    now,
                    [new RdsMemberShape(
                        instance.DBInstanceIdentifier ?? parsed.Identifier, role, statuses.Count == 0 ? null : string.Join(",", statuses),
                        ownStorage && instance.AllocatedStorage > 0 ? instance.AllocatedStorage : null,
                        ownStorage && instance.MaxAllocatedStorage > 0 ? instance.MaxAllocatedStorage : null,
                        NullIfEmpty(instance.DBInstanceClass), NullIfEmpty(instance.StorageType),
                        Status: NullIfEmpty(instance.DBInstanceStatus),
                        Iops: instance.Iops > 0 ? instance.Iops : null,
                        ThroughputMib: instance.StorageThroughput > 0 ? instance.StorageThroughput : null,
                        MultiAz: instance.MultiAZ)]));
        }

        DescribeDBClustersResponse clusters;

        try
        {
            clusters = await client.DescribeDBClustersAsync(
                new DescribeDBClustersRequest { DBClusterIdentifier = parsed.Identifier }, cancellationToken);
        }
        catch (DBClusterNotFoundException)
        {
            return ([], null);
        }

        var cluster = clusters.DBClusters?.FirstOrDefault();

        if (cluster is null)
        {
            return ([], null);
        }

        var addresses = new List<string?> { cluster.Endpoint, cluster.ReaderEndpoint };
        addresses.AddRange(cluster.CustomEndpoints ?? []);

        /* AWS leaves StorageType out for Aurora Standard. */
        var storageType = NullIfEmpty(cluster.StorageType)
            ?? (IsAurora(cluster.Engine) ? "aurora" : null);
        var scaling = cluster.ServerlessV2ScalingConfiguration;

        var members = (cluster.DBClusterMembers ?? [])
            .Where(member => !string.IsNullOrEmpty(member.DBInstanceIdentifier))
            .Select(member => new RdsMemberShape(
                member.DBInstanceIdentifier,
                MemberRole(member),
                NullIfEmpty(member.DBClusterParameterGroupStatus),
                StorageType: storageType, MinAcu: scaling?.MinCapacity, MaxAcu: scaling?.MaxCapacity))
            .ToList();

        return (addresses, new RdsEndpointShape(now, members));
    }

    private static bool IsAurora(string? engine) => engine?.StartsWith("aurora", StringComparison.OrdinalIgnoreCase) == true;

    private static string MemberRole(DBClusterMember member) => member.IsClusterWriter == true ? "writer" : "reader";

    /// <summary>The instance's role in its cluster's member list. Null when the call fails or the list does not name it: the instance stays verified.</summary>
    private static async Task<string?> ClusterRoleAsync(
        IAmazonRDS client, string clusterIdentifier, string instanceIdentifier, CancellationToken cancellationToken)
    {
        try
        {
            var response = await client.DescribeDBClustersAsync(
                new DescribeDBClustersRequest { DBClusterIdentifier = clusterIdentifier }, cancellationToken);

            return (response.DBClusters?.FirstOrDefault()?.DBClusterMembers ?? [])
                .Where(member => string.Equals(member.DBInstanceIdentifier, instanceIdentifier, StringComparison.OrdinalIgnoreCase))
                .Select(MemberRole)
                .FirstOrDefault();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    private static string? NullIfEmpty(string? value) => string.IsNullOrEmpty(value) ? null : value;

    /// <summary>Adds each member's instance class. A refused or failed call leaves the classes NULL and fails nothing.</summary>
    private static async Task<RdsEndpointShape> WithInstanceClassesAsync(
        IAmazonRDS client, string clusterIdentifier, RdsEndpointShape shape, CancellationToken cancellationToken)
    {
        try
        {
            var response = await client.DescribeDBInstancesAsync(
                new DescribeDBInstancesRequest { Filters = [new Filter { Name = "db-cluster-id", Values = [clusterIdentifier] }] },
                cancellationToken);

            var classes = (response.DBInstances ?? [])
                .Where(instance => !string.IsNullOrEmpty(instance.DBInstanceIdentifier))
                .GroupBy(instance => instance.DBInstanceIdentifier, StringComparer.OrdinalIgnoreCase)
                .ToDictionary(group => group.Key, group => NullIfEmpty(group.First().DBInstanceClass), StringComparer.OrdinalIgnoreCase);

            return shape with
            {
                Members = shape.Members.Select(member => member with { InstanceClass = classes.GetValueOrDefault(member.MemberId) }).ToList(),
            };
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return shape;
        }
    }
}
