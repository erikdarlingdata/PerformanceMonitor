/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Amazon;
using Amazon.CloudWatch;
using Amazon.PI;
using Amazon.RDS;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Builds the AWS clients the RDS readers use, for a server with its own AWS role or none (#5452).
/// <para>A server with no role gets the SDK's default credential chain. A server with a role gets a client bound to the credentials
/// <see cref="AwsRoleCredentialCache.For"/> hands back, and <c>For</c> checks the allow list and the partition first, so a refused role
/// throws <see cref="AwsRoleAssumeException"/> before any client is built or AWS call made.</para>
/// <para>A role is never read with the process credentials. The public constructors still take a plain <c>Func&lt;string, IAmazonRDS&gt;</c>
/// (and the PI twin), which cannot say which role. Such a factory serves a server with no role and refuses one with a role
/// (<see cref="InvalidOperationException"/>), because the host's own credentials would read the wrong account. The default factories with
/// no cache refuse a role the same way.</para>
/// </summary>
internal static class AwsRoleClients
{
    internal const string NoRoleSupportMessage =
        "This server names an AWS role, but the client factory in use cannot read under a role. "
        + "Nothing was read; the host's own credentials are not used for a server that has a role.";

    /// <summary>The RDS client factory: <paramref name="processFactory"/> for a server with no role, a role-bound client from <paramref name="roles"/> for one with a role.</summary>
    internal static Func<string, AwsRoleKey?, IAmazonRDS> Rds(Func<string, IAmazonRDS>? processFactory, AwsRoleCredentialCache? roles)
    {
        if (processFactory is not null)
        {
            return (region, role) => role is null ? processFactory(region) : throw new InvalidOperationException(NoRoleSupportMessage);
        }

        return (region, role) => role is null
            ? new AmazonRDSClient(RegionEndpoint.GetBySystemName(region))
            : new AmazonRDSClient(RequireRoles(roles).For(role.Value, region), RegionEndpoint.GetBySystemName(region));
    }

    /// <summary>The Performance Insights client factory, with the same rules as <see cref="Rds"/>.</summary>
    internal static Func<string, AwsRoleKey?, IAmazonPI> Pi(Func<string, IAmazonPI>? processFactory, AwsRoleCredentialCache? roles)
    {
        if (processFactory is not null)
        {
            return (region, role) => role is null ? processFactory(region) : throw new InvalidOperationException(NoRoleSupportMessage);
        }

        return (region, role) => role is null
            ? new AmazonPIClient(RegionEndpoint.GetBySystemName(region))
            : new AmazonPIClient(RequireRoles(roles).For(role.Value, region), RegionEndpoint.GetBySystemName(region));
    }

    /// <summary>The CloudWatch client factory (#12056), with the same rules as <see cref="Rds"/>: the default credential chain for a server with no role, the server's role otherwise.</summary>
    internal static Func<string, AwsRoleKey?, IAmazonCloudWatch> CloudWatch(Func<string, IAmazonCloudWatch>? processFactory, AwsRoleCredentialCache? roles)
    {
        if (processFactory is not null)
        {
            return (region, role) => role is null ? processFactory(region) : throw new InvalidOperationException(NoRoleSupportMessage);
        }

        return (region, role) => role is null
            ? new AmazonCloudWatchClient(RegionEndpoint.GetBySystemName(region))
            : new AmazonCloudWatchClient(RequireRoles(roles).For(role.Value, region), RegionEndpoint.GetBySystemName(region));
    }

    private static AwsRoleCredentialCache RequireRoles(AwsRoleCredentialCache? roles)
        => roles ?? throw new InvalidOperationException(NoRoleSupportMessage);
}
