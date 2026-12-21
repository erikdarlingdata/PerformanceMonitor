/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using Npgsql;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Resolves which certificate file Npgsql opens for a <c>Root Certificate</c> value (#1970), anchored at the directory of the
/// darling.json the viewer loaded.
///
/// <para>Npgsql hands a bare <c>Root Certificate=server.crt</c> to the file system as given, so a relative value resolves against
/// the process working directory. With a working directory an attacker can write, a planted <c>server.crt</c> becomes the pinned
/// root of a <c>VerifyFull</c> connection. Anchoring at the config directory pins the certificate the operator exported beside
/// their config.</para>
///
/// <para>The connection string (<see cref="Anchor"/>, called from <see cref="ViewerSettings"/>) and the startup diagnostics
/// (#1954, <see cref="ViewerConfigDiagnostics"/>) must agree on the path, so <see cref="Anchor"/> wraps <see cref="Resolve"/> and
/// the diagnostics call <see cref="Resolve"/> directly. <c>ViewerConfigDiagnosticsTests</c> pins the routing and the agreement.</para>
///
/// <para>Pure and total: it reads no process state and never throws, because both callers run on the startup path.</para>
/// </summary>
public static class ViewerCertificateAnchor
{
    /// <summary>
    /// The absolute path a <c>Root Certificate</c> value names, or null when there is no value or it cannot be a path. An
    /// absolute value resolves to itself, a bare name or relative subpath against <paramref name="configDirectory"/>.
    /// </summary>
    /// <param name="rootCertificate">The connection string's <c>Root Certificate</c> value, as written.</param>
    /// <param name="configDirectory">The directory of the loaded darling.json (<see cref="ViewerConfigLocation.Directory"/>).
    /// Null falls back to the process working directory, which is what Npgsql would do.</param>
    public static string? Resolve(string? rootCertificate, string? configDirectory)
    {
        if (string.IsNullOrWhiteSpace(rootCertificate))
        {
            return null;
        }

        try
        {
            /* GetFullPath throws on a syntactically unusable value (illegal characters, a bare drive-relative
               form we cannot expand). Null rather than a throw: the diagnostics say so in a line, and the
               rewrite leaves the value alone so Npgsql reports the real problem in its own words. */
            return string.IsNullOrWhiteSpace(configDirectory)
                ? Path.GetFullPath(rootCertificate)
                : Path.GetFullPath(rootCertificate, Path.GetFullPath(configDirectory));
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>
    /// The connection string as Npgsql should see it: a relative <c>Root Certificate</c> is rewritten to the absolute path
    /// <see cref="Resolve"/> produces.
    ///
    /// <para>Untouched when there is no <c>Root Certificate</c> (the keyword is never added), when the value is already fully
    /// qualified, when there is no <paramref name="configDirectory"/>, or when the string will not parse. The rewrite does not
    /// gate on <c>SSL Mode</c>: gating would leave a working-directory anchor behind for an operator who later tightens the
    /// mode, which is when the pin has to be right.</para>
    /// </summary>
    public static string Anchor(string connectionString, string? configDirectory)
    {
        if (string.IsNullOrWhiteSpace(connectionString) || string.IsNullOrWhiteSpace(configDirectory))
        {
            return connectionString;
        }

        NpgsqlConnectionStringBuilder builder;
        try
        {
            builder = new NpgsqlConnectionStringBuilder(connectionString);
        }
        catch (Exception)
        {
            /* An unparseable string is rejected when the data service is built (ViewerDataService.TryCreate), with
               DarlingStoreConnection.DescribeParseFailure's text: Npgsql's own message can quote part of the string. */
            return connectionString;
        }

        /* Read through the Npgsql builder rather than matching a keyword ourselves: it accepts both
           "Root Certificate" and "rootcertificate" in any casing, and re-emits only the keys the operator
           actually set (no defaults are injected), so the rewritten string differs from theirs in the
           certificate value alone. */
        var configured = builder.RootCertificate;
        if (string.IsNullOrWhiteSpace(configured) || Path.IsPathFullyQualified(configured))
        {
            return connectionString;
        }

        var resolved = Resolve(configured, configDirectory);
        if (resolved is null)
        {
            return connectionString;
        }

        try
        {
            builder.RootCertificate = resolved;
            return builder.ConnectionString;
        }
        catch (Exception)
        {
            /* Same contract as the parse guard above — on any failure the operator's string reaches Npgsql
               unchanged. The setter and the re-serialization are realistically non-throwing for a
               GetFullPath-produced value, but the total-function claim is what both startup-path callers
               lean on, so the code keeps it rather than the comment promising it. */
            return connectionString;
        }
    }
}
