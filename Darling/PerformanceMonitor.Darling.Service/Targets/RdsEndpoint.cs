/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// What an RDS or Aurora endpoint hostname tells us, for the log-download route (#2538).
/// The RDS API needs a <c>DBInstanceIdentifier</c> and a region, and both are encoded in the endpoint hostname,
/// so no second setting is needed. <c>DownloadDBLogFilePortion</c> takes an INSTANCE id: an Aurora CLUSTER endpoint
/// (<c>.cluster-</c>) must be resolved through the API first, or the call fails with <c>DBInstanceNotFound</c>.
/// Reader endpoints (<c>.cluster-ro-</c>) round-robin across replicas, so the instance behind one is not stable.
/// </summary>
public static class RdsEndpoint
{
    /// <param name="Identifier">The instance or cluster id, depending on <paramref name="Kind"/>. Lower case, as RDS stores it:
    /// CloudWatch compares dimension values with case.</param>
    /// <param name="Region">From the hostname, so it always matches the endpoint actually connected to.</param>
    public readonly record struct Parsed(string Identifier, string Region, RdsEndpointKind Kind);

    /* Instance:    name.hash.region.rds.amazonaws.com
       Cluster:     name.cluster-hash.region.rds.amazonaws.com
       Reader:      name.cluster-ro-hash.region.rds.amazonaws.com
       Custom:      name.cluster-custom-hash.region.rds.amazonaws.com

       The suffix is matched loosely on purpose: commercial AWS, China (.com.cn) and GovCloud all differ
       there, and pinning the exact tail would silently refuse to parse a perfectly valid GovCloud endpoint.
       What must be exact is the SECOND label, because that is what separates a cluster from an instance.
       The AWS China regions put "rds" before the region (name.hash.rds.region.amazonaws.com.cn); both orders are accepted there. */
    private static readonly Regex s_endpoint = new(
        @"^(?<name>[a-z0-9][a-z0-9-]*)\.(?<second>cluster-ro-[a-z0-9]+|cluster-custom-[a-z0-9]+|cluster-[a-z0-9]+|[a-z0-9]+)\.(?:(?<region>[a-z]{2}(?:-[a-z]+)+-\d)\.rds\.|rds\.(?<region>cn-[a-z]+-\d)\.amazonaws\.com\.cn)",
        RegexOptions.Compiled | RegexOptions.IgnoreCase);

    /* RDS Proxy:   name.proxy-hash.region.rds.amazonaws.com, and a proxy's own endpoints add a label in front
       (endpointname.endpoint.proxy-hash.region.rds.amazonaws.com). */
    private static readonly Regex s_proxy = new(
        @"(?:^|\.)proxy-[a-z0-9]+\.(?:[a-z]{2}(?:-[a-z]+)+-\d\.rds\.|rds\.cn-[a-z]+-\d\.amazonaws\.com\.cn)",
        RegexOptions.Compiled | RegexOptions.IgnoreCase);

    /// <summary>
    /// #6143: true when any host in <paramref name="host"/> (a comma-separated list is allowed) is an RDS Proxy
    /// endpoint. Monitoring connections send a startup parameter RDS Proxy does not accept, so such a target is
    /// refused with a message instead.
    /// </summary>
    public static bool IsProxyHost(string? host) =>
        !string.IsNullOrWhiteSpace(host)
        && host.Split(',').Any(h => s_proxy.IsMatch(h.Trim()));

    /// <summary>
    /// Null when the host is not an RDS endpoint at all — a self-hosted server, a proxy, or an IP. That is
    /// an ordinary answer rather than an error: the caller falls back to the <c>pg_read_file</c> route.
    /// </summary>
    public static Parsed? TryParse(string? host)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            return null;
        }

        var match = s_endpoint.Match(host.Trim());

        if (!match.Success)
        {
            return null;
        }

        var second = match.Groups["second"].Value;

        var kind = second.StartsWith("cluster-ro-", StringComparison.OrdinalIgnoreCase)
            ? RdsEndpointKind.ClusterReader
            : second.StartsWith("cluster-custom-", StringComparison.OrdinalIgnoreCase)
                ? RdsEndpointKind.ClusterCustom
                : second.StartsWith("cluster-", StringComparison.OrdinalIgnoreCase)
                    ? RdsEndpointKind.ClusterWriter
                    : RdsEndpointKind.Instance;

        return new Parsed(
            Identifier: match.Groups["name"].Value.ToLowerInvariant(),
            Region: match.Groups["region"].Value.ToLowerInvariant(),
            Kind: kind);
    }
}

/// <summary>
/// Which shape of endpoint was found. The distinction decides whether the identifier can be used with
/// <c>DownloadDBLogFilePortion</c> directly or has to be resolved to a writer instance first.
/// </summary>
public enum RdsEndpointKind
{
    /// <summary>A DB instance. Its identifier IS the log-download identifier.</summary>
    Instance,

    /// <summary>An Aurora cluster writer endpoint. Names a cluster; the writer must be resolved.</summary>
    ClusterWriter,

    /// <summary>An Aurora reader endpoint. Round-robins across replicas, so no stable instance behind it.</summary>
    ClusterReader,

    /// <summary>A custom endpoint over a chosen subset of instances. Same resolution problem as a reader.</summary>
    ClusterCustom,
}
