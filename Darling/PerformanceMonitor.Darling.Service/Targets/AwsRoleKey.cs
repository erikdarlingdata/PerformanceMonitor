/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Text;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The pair that identifies one assumed AWS role (#5452): the role ARN and the external ID sent with it, if any. Two servers with the same
/// pair share one assumed-role session. A record struct, so equality is by value and ordinal (both are case-sensitive).
/// <para>The external ID is a secret, so <see cref="PrintMembers"/> is written by hand: it prints the ARN and <c>ExternalId = set</c> or
/// <c>none</c>, never the value, which keeps log lines, exceptions and debugger watches safe.</para>
/// </summary>
public readonly record struct AwsRoleKey(string RoleArn, string? ExternalId)
{
    /// <summary>True when an external ID is set. A null or empty one means none, and none is sent with the request.</summary>
    public bool HasExternalId => !string.IsNullOrEmpty(ExternalId);

    /// <summary>
    /// The host check's credential scope for a server that reads under this role: the role ARN and whether an external ID is set, never the
    /// ID itself (#5452). A different role, or an ID added or removed, is a different scope, so a verdict is never reused across roles.
    /// </summary>
    public string CredentialScope => $"{RoleArn}|ext={(HasExternalId ? "set" : "none")}";

    /// <summary>The credential scope of a server with this role, or "" (the process credentials) when it has none.</summary>
    public static string ScopeOf(AwsRoleKey? role) => role is { } key ? key.CredentialScope : string.Empty;

    [System.Diagnostics.CodeAnalysis.SuppressMessage("CodeQuality", "IDE0051:Remove unused private members", Justification = "The compiler-made record ToString calls PrintMembers, so the external id stays out of it.")]
    private bool PrintMembers(StringBuilder builder)
    {
        builder.Append("RoleArn = ").Append(RoleArn).Append(", ExternalId = ").Append(HasExternalId ? "set" : "none");
        return true;
    }
}
