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
/// Resolves which file Npgsql opens for a <c>Root Certificate</c> value (#1970), anchored at the loaded darling.json's
/// directory.
/// <para>Npgsql resolves a relative value against the working directory, so a <c>server.crt</c> planted in one an attacker
/// can write would become the pinned root of a <c>VerifyFull</c> connection.</para>
/// <para><see cref="ViewerSettings"/> calls <see cref="Anchor"/>, which wraps <see cref="Resolve"/>, and the startup
/// diagnostics (#1954, <see cref="ViewerConfigDiagnostics"/>) call <see cref="Resolve"/>, so both agree on the path
/// (<c>ViewerConfigDiagnosticsTests</c> pins it). Pure and never throws: both run at startup.</para>
/// </summary>
public static class ViewerCertificateAnchor
{
    /// <summary>
    /// The absolute path a <c>Root Certificate</c> value names, or null when there is no value or it cannot be a path. A
    /// relative value resolves against <paramref name="configDirectory"/>.
    /// </summary>
    /// <param name="rootCertificate">The connection string's <c>Root Certificate</c> value, as written.</param>
    /// <param name="configDirectory">The loaded darling.json's directory (<see cref="ViewerConfigLocation.Directory"/>). Null
    /// falls back to the working directory, as Npgsql would.</param>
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
    /// The connection string with a relative <c>Root Certificate</c> rewritten to <see cref="Resolve"/>'s absolute path. Left
    /// alone with no certificate or <paramref name="configDirectory"/>, a fully qualified value, or a string that will not parse.
    /// Not gated on <c>SSL Mode</c>, so an operator who later tightens the mode already has the right pin.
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
