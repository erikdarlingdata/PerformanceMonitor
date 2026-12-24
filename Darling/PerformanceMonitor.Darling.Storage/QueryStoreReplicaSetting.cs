/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The per-server Query Store replica setting (#6254, <c>config_monitored_servers.query_store_replica</c>): a host, optionally
/// <c>host,port</c>, or an availability group listener name. Empty reads Query Store from the monitored server itself.
/// It is a field of <see cref="ServerConnectionIdentity"/>, so a change counts as a change of how the server is reached.
/// <see cref="PasswordBinding.ForServer"/> binds it into a sealed password only when not empty, so a changed replica host
/// cannot receive the stored password: it has to be entered again.
/// </summary>
public static class QueryStoreReplicaSetting
{
    /// <summary>The setting as it is used: trimmed, and null when it is null, empty or only white space. Every comparison,
    /// binding and connection string reads the setting through this one rule.</summary>
    public static string? Normalize(string? value)
    {
        var trimmed = value?.Trim();
        return string.IsNullOrEmpty(trimmed) ? null : trimmed;
    }

    /// <summary>True when the two settings name different replicas (ordinally, after <see cref="Normalize"/>; both empty
    /// is the same). A stored password, or a secret reference the file declares, may be used for the replica only when this
    /// is false against the setting it was saved or declared for.</summary>
    public static bool Differ(string? a, string? b) =>
        !string.Equals(Normalize(a), Normalize(b), StringComparison.Ordinal);

    /// <summary>Why <paramref name="value"/> may not be a replica, or null when it may be (also null for an empty setting).
    /// The setting becomes the <c>Data Source</c> of a connection opened with the service's own credentials, and SqlClient
    /// reads a protocol prefix (<c>np:</c>, <c>lpc:</c>, <c>admin:</c>) or a UNC-looking value as a named-pipe path, which
    /// opens an SMB connection to a machine the writer names. So any <c>letters:</c> prefix (white space before the colon
    /// ignored) and any value starting with a backslash or slash is refused. A replica is a plain host, <c>host,port</c>,
    /// <c>host\instance</c> or listener name, and an IPv6 literal goes in brackets or bare. <c>tcp:</c> is allowed (#6254):
    /// the part after it is judged by the same rules.</summary>
    public static string? Refusal(string? value)
    {
        if (Normalize(value) is not { } text)
        {
            return null;
        }

        if (text.StartsWith("tcp:", StringComparison.OrdinalIgnoreCase))
        {
            text = text[4..].Trim();
            if (text.Length == 0)
            {
                return "query_store_replica must name a host after tcp:.";
            }

            if (text.StartsWith("tcp:", StringComparison.OrdinalIgnoreCase))
            {
                return "query_store_replica must be a host name, host,port or listener name, with at most one tcp: prefix.";
            }
        }

        /* The host part is judged by the rule the host field uses (#6352), which reads the protocol word the way SqlClient does: trimmed,
           so "np :x" and "np<tab>:x" are a named pipe too. */
        if (ServerHostSetting.Refusal(text) is not null)
        {
            return text[0] is '\\' or '/'
                ? "query_store_replica must be a host name, host,port or listener name, not a path."
                : "query_store_replica must be a host name, host,port or listener name, without a protocol prefix other than tcp:.";
        }

        return null;
    }
}
