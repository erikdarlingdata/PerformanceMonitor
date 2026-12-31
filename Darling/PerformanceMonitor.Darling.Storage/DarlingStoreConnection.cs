/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Gives every STORE session its UTC <c>timezone</c> (#4277) and the store's search path (#14295) client-side, because the
/// server's own defaults reach only some stores. Timestamps are naive UTC, so a naive-to-<c>timestamptz</c> comparison shifts under a non-UTC session.
/// <para>A MONITORED target's string is never pinned: its zone is read on purpose
/// (<c>PgTargetBaselineProvider.Clock.cs</c>). This overwrites a caller's <c>Timezone</c> and keeps a caller's
/// search path.</para>
/// </summary>
public static class DarlingStoreConnection
{
    /// <summary>
    /// Forces <c>Timezone=UTC</c> and adds <see cref="StoreSearchPath"/> when the string names no path, by APPENDING, never through a builder round trip, which turns an explicit empty value
    /// (<c>Password=''</c>) into "not set" and lets Npgsql fall back to <c>PG*</c> variables (#4285). Npgsql keeps the
    /// last repeat of a keyword.
    /// </summary>
    public static string PinStoreSession(string connectionString)
    {
        /* The parse in EnsureStoreSearchPath makes a malformed string fail here exactly as Npgsql's own constructor would. */
        return EnsureStoreSearchPath(connectionString) + ";Timezone=UTC";
    }

    /// <summary>
    /// The store's search path (schemas in resolution order) in connection-string form, the ONE constant every surface appends
    /// (#6630). <c>DarlingManagedPostgres.SearchPath</c> and <c>ViewerSettings.ManagedSearchPath</c> alias it. It holds no <c>;</c>,
    /// <c>=</c> or quote character. The SQL-side <see cref="PgSchemaGenerator.SearchPath"/> is the same schemas in the same order,
    /// spelled with spaces for <c>SET</c>, and a test pins the two equal modulo the spaces.
    /// </summary>
    public const string StoreSearchPath = "collect,config,public";

    /// <summary>
    /// Adds the collect/config search path if ABSENT, so an operator's own path wins. <c>ALTER DATABASE ... SET
    /// search_path</c> misses connections opened before it and non-owner logins (#6630). <see cref="PinStoreSession"/> calls it, so
    /// only code that shows or compares the string calls it directly.
    /// <para>APPENDS, for the reason in <see cref="PinStoreSession"/>.</para>
    /// </summary>
    public static string EnsureStoreSearchPath(string connectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        return string.IsNullOrWhiteSpace(builder.SearchPath)
            ? connectionString + ";Search Path=" + StoreSearchPath
            : connectionString;
    }

    /// <summary>The setting an MCP write transaction carries (#6281), and the value it carries. The store's guard on the tag writes
    /// (V210) refuses a session by this marker as well as by the <c>mcp</c> login, so an MCP that connects as the store's owner, or
    /// as another login, is held to the same rule. It is set per transaction, never as a connection startup option: PgBouncer and
    /// RDS Proxy refuse an <c>options</c> startup parameter (#6143), and a pooler set to ignore it would drop the marker silently.</summary>
    public const string McpSurfaceSetting = "darling.surface";

    /// <summary>The value of <see cref="McpSurfaceSetting"/> in an MCP write transaction.</summary>
    public const string McpSurfaceValue = "mcp";

    /// <summary>Sets <see cref="McpSurfaceSetting"/> for the rest of the current transaction only (<c>is_local</c> = true), so it
    /// survives a pooler and is gone at commit or rollback. $1 setting, $2 value.</summary>
    public const string McpSurfaceMarkerSql = "SELECT pg_catalog.set_config($1, $2, true)";

    /// <summary>
    /// Marks the open transaction as an MCP write (#6281). Run it FIRST in every MCP transaction that can write
    /// <c>config.server_tags</c> or <c>config.server_tag_map</c>, before the write. Only MCP callers use it: the service, the Viewer
    /// and the web must not carry the marker.
    /// </summary>
    public static async Task MarkMcpSurfaceAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, int commandTimeoutSeconds, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        await using var command = new NpgsqlCommand(McpSurfaceMarkerSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = McpSurfaceSetting });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = McpSurfaceValue });
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// The ONE place every STORE connection string picks up its surface's <c>ApplicationName</c> (#4479, #4442): the service's
    /// collection loop, the CLI verbs, the managed-runtime bootstrap/upgrade, and the viewer. Set-if-ABSENT, unlike
    /// <see cref="PinStoreSession"/>'s overwrite: an <c>ApplicationName</c> the operator set keeps, because this is only a label
    /// for <c>pg_stat_activity</c> and a store log's <c>%a</c>.
    /// </summary>
    public static string WithApplicationName(string connectionString, string applicationName)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        if (!string.IsNullOrEmpty(builder.ApplicationName))
        {
            return connectionString;
        }

        builder.ApplicationName = applicationName;
        return builder.ConnectionString;
    }

    /// <summary>
    /// The text to log when a STORE connection string is unusable, never <c>ex.Message</c> or an inner message: a password
    /// with an unquoted <c>;</c> or a leading <c>=</c> makes Npgsql quote part of the secret, as does a <c>Host</c> tail.
    /// <para>Output is the canonical spelling of a keyword Npgsql accepts (never the exception's spelling), a fixed
    /// setting-conflict sentence, or a fixed hint. A site logging this must not also pass the exception.</para>
    /// </summary>
    public static string DescribeParseFailure(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);

        if (ex is ArgumentException { ParamName: { Length: > 0 } paramName }
            && FindCanonicalKeyword(paramName) is { } keyword)
        {
            return "Npgsql rejected the value for the '" + keyword + "' keyword. Check that value. " + ParseErrorNotShown;
        }

        if (DescribeSettingsConflict(ex) is { } conflict)
        {
            return conflict;
        }

        return "Npgsql rejected the string. A value that contains ';' or '=' must be quoted, for example Password='pa;ss'. "
            + ParseErrorNotShown;
    }

    /// <summary>
    /// <see cref="DescribeParseFailure"/>'s text when the string cannot be used, else null. It runs
    /// <see cref="NpgsqlDataSource"/>'s construction, not only the parser, which also splits <c>Host</c>, range-checks the
    /// port and rejects setting conflicts. Nothing is opened.
    /// </summary>
    public static string? TryDescribeParseFailure(string connectionString)
    {
        try
        {
            /* A string with no Host is not a quoting mistake, so it gets its own sentence. It names no text of the string. */
            if (string.IsNullOrWhiteSpace(new NpgsqlConnectionStringBuilder(connectionString).Host))
            {
                return MissingHostHint;
            }

            using var dataSource = PostgresTlsChainPolicy.CreateDataSource(
                DarlingStoreConnection.PinStoreSession(
                    DarlingStoreConnection.WithApplicationName(connectionString, ProofApplicationName)));
            return null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return DescribeParseFailure(ex);
        }
    }

    /// <summary>
    /// Npgsql's canonical spelling of the keyword <paramref name="paramName"/> names, or null. Both checks must pass: Npgsql accepts
    /// the name as a keyword (its case and synonym rules include some non-ASCII characters that fold to ASCII), and it equals, ignoring
    /// case and spaces, the display name of one public property of <see cref="NpgsqlConnectionStringBuilder"/>. The result is that display
    /// name, so no character of <paramref name="paramName"/> reaches the output. A synonym that is not a display name gets null.
    /// </summary>
    private static string? FindCanonicalKeyword(string paramName)
    {
        if (!new NpgsqlConnectionStringBuilder().ContainsKey(paramName))
        {
            return null;
        }

        var squashed = paramName.Replace(" ", string.Empty, StringComparison.Ordinal);
        foreach (var canonical in CanonicalKeywords.Value)
        {
            if (string.Equals(canonical.Replace(" ", string.Empty, StringComparison.Ordinal), squashed, StringComparison.OrdinalIgnoreCase))
            {
                return canonical;
            }
        }

        return null;
    }

    private static readonly Lazy<string[]> CanonicalKeywords = new(() =>
        typeof(NpgsqlConnectionStringBuilder)
            .GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Select(property => property.GetCustomAttribute<DisplayNameAttribute>()?.DisplayName)
            .Where(name => !string.IsNullOrEmpty(name))
            .Select(name => name!)
            .ToArray());

    /// <summary>
    /// Our own sentence for a setting conflict that Npgsql's construction step rejects. Npgsql's messages are fixed text but one embeds
    /// numbers and they are Npgsql's to reword, so the exception's type and message are only compared against known text and never printed.
    /// A reworded message gets null (the general hint), and the tests that pin each conflict against the real Npgsql fail to say so.
    /// </summary>
    private static string? DescribeSettingsConflict(Exception ex)
    {
        var message = ex.Message;
        string? conflict = null;

        if (ex is ArgumentException)
        {
            if (message.StartsWith("SSL Mode has to be Require or higher to be used with direct SSL Negotiation", StringComparison.Ordinal))
            {
                conflict = "SSL Negotiation=Direct needs SSL Mode Require, Verify CA or Verify Full.";
            }
            else if (message.StartsWith("Connection can't have 'Max Pool Size'", StringComparison.Ordinal))
            {
                conflict = "Maximum Pool Size is smaller than Minimum Pool Size.";
            }
        }
        else if (ex is NotSupportedException
            && message.StartsWith("Target Session Attributes other then Any is only supported with multiple hosts", StringComparison.Ordinal))
        {
            conflict = "Target Session Attributes other than Any needs more than one host in Host.";
        }

        return conflict is null ? null : "Npgsql rejected the settings: " + conflict;
    }

    /// <summary>The application name on the data source <see cref="TryDescribeParseFailure"/> builds and disposes. It
    /// is never used, because nothing is opened.</summary>
    private const string ProofApplicationName = "darling-connection-string-proof";

    private const string MissingHostHint = "The connection string has no Host. Add Host=<server name or address> to postgres.connectionString.";

    private const string ParseErrorNotShown = "The parse error is left out on purpose, because it can quote part of a secret.";
}
