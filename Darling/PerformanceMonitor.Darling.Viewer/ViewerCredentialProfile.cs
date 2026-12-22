/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json.Serialization;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// A named, reusable credential that many <see cref="ViewerServerEntry"/> definitions reference through
/// <see cref="ViewerServerEntry.CredentialProfileId"/>, the port of Lite's <c>CredentialProfile</c>. One identity (a shared SQL
/// login, an Azure service principal or a managed identity) covers many servers, and the service consumes the reference.
///
/// <para>SECURITY: this type holds NO secret. The SQL password or SP client secret lives only in Windows Credential Manager
/// (DPAPI), keyed by <c>profile_{Id}</c> under the <c>PerformanceMonitorDarling_</c> prefix, via <see cref="ViewerProfileStore"/>.
/// viewer-profiles.json never stores a secret.</para>
/// </summary>
public sealed class ViewerCredentialProfile
{
    /// <summary>Stable unique identifier (Guid string) — the REAL key; display-name uniqueness is a per-process UX nicety.</summary>
    public string Id { get; set; } = Guid.NewGuid().ToString();

    /// <summary>Human-friendly display name shown in the profile picker.</summary>
    public string Name { get; set; } = string.Empty;

    /// <summary>
    /// Authentication type: <see cref="AuthenticationTypes.SqlServer"/>, <see cref="AuthenticationTypes.ServicePrincipal"/> or
    /// <see cref="AuthenticationTypes.ManagedIdentity"/>. Windows (no credential) and EntraMFA (interactive, per-user) are not
    /// profile-eligible.
    /// </summary>
    public string AuthType { get; set; } = AuthenticationTypes.SqlServer;

    /// <summary>SQL login username for <see cref="AuthenticationTypes.SqlServer"/> profiles. Non-secret.</summary>
    public string? Username { get; set; }

    /// <summary>Service-principal application/client id for <see cref="AuthenticationTypes.ServicePrincipal"/> profiles. Non-secret.</summary>
    public string? AzureClientId { get; set; }

    /// <summary>Optional Microsoft Entra tenant id. Stored for display/reference only.</summary>
    public string? AzureTenantId { get; set; }

    /// <summary>Optional user-assigned managed-identity client id for <see cref="AuthenticationTypes.ManagedIdentity"/> profiles. Blank = system-assigned. Non-secret.</summary>
    public string? ManagedIdentityClientId { get; set; }

    /// <summary>Display-only label for the profile's auth type.</summary>
    [JsonIgnore]
    public string AuthTypeDisplay => AuthType switch
    {
        AuthenticationTypes.SqlServer => "SQL Server",
        AuthenticationTypes.ServicePrincipal => "Azure: Service Principal",
        AuthenticationTypes.ManagedIdentity => "Azure: Managed Identity",
        _ => AuthType
    };

    /// <summary>
    /// Display text for the profile picker: name plus a short id suffix to disambiguate duplicate display
    /// names (the shared file can hold same-named profiles; the Id is the real key).
    /// </summary>
    [JsonIgnore]
    public string PickerDisplay =>
        string.IsNullOrEmpty(Id) || Id.Length < 8
            ? $"{Name} ({AuthTypeDisplay})"
            : $"{Name} ({AuthTypeDisplay}), {Id[..8]}";
}
