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
/// #4277: pins every STORE session's <c>timezone</c> to UTC, client-side. This complements the managed runtime's v9
/// <c>postgresql.conf</c> block (<c>DarlingManagedPostgres.BuildTimeZoneConfAppend</c>), which reaches only a MANAGED store.
/// Every timestamp column in both stores is <c>timestamp without time zone</c> holding naive UTC. A naive-to-<c>timestamptz</c>
/// comparison (a bare <c>now()</c>, or a bound <c>DateTime</c> with <c>Kind=Utc</c>) resolves at the SESSION's <c>TimeZone</c>, so a
/// non-UTC store session silently shifts those reads: the same one-hour predicate returned five hours of data under America/New_York.
///
/// <para>Every STORE call site routes its connection string through this one helper, right before the connection or data source is
/// created. A MONITORED target's connection string never does: its own session zone is read on purpose
/// (<c>PgTargetBaselineProvider.Clock.cs</c>), and pinning it would make that resolver's read wrong.</para>
///
/// <para>Overwrites a caller-supplied <c>Timezone</c>, unlike <see cref="EnsureStoreSearchPath"/> and the viewer's connect
/// <c>Timeout</c>, where an operator's value wins. The store's columns are naive UTC whatever the connection string says.</para>
/// </summary>
public static class DarlingStoreConnection
{
    /// <summary>
    /// The pin itself: Npgsql's <c>Timezone</c> keyword forced to <c>UTC</c> by APPENDING it to the caller's string, never by rewriting
    /// the string through a builder. A builder round trip writes an explicit empty value (<c>Password=''</c>, ...) as a bare <c>Key=</c>
    /// that its own reader treats as "not set", dropping the keyword and letting Npgsql fall back to a <c>PG*</c> environment variable
    /// or default file where the caller meant "never fall back" (#4285). Parsing once first keeps the exception on a malformed string
    /// here, and every OTHER keyword survives byte for byte. Npgsql keeps only the LAST value of a repeated keyword, so appending
    /// overwrites any <c>Timezone</c> the string already sets, in any position or case.
    /// </summary>
    public static string PinSessionTimeZoneUtc(string connectionString)
    {
        /* Parse once, so a malformed string fails here exactly as Npgsql's own constructor would — the
           discarded builder exists only for that validation, never for re-serializing the string. */
        _ = new NpgsqlConnectionStringBuilder(connectionString);

        return connectionString + ";Timezone=UTC";
    }

    /// <summary>
    /// The store's search path (schemas in resolution order) in connection-string form, the ONE constant every surface appends
    /// (#6630). <c>DarlingManagedPostgres.SearchPath</c> and <c>ViewerSettings.ManagedSearchPath</c> alias it. It holds no <c>;</c>,
    /// <c>=</c> or quote character. The SQL-side <see cref="PgSchemaGenerator.SearchPath"/> is the same schemas in the same order,
    /// spelled with spaces for <c>SET</c>, and a test pins the two equal modulo the spaces.
    /// </summary>
    public const string StoreSearchPath = "collect,config,public";

    /// <summary>
    /// Ensures the store connection string carries the collect/config search path so every pooled physical connection resolves the
    /// shared SQL's bare table names from its FIRST use. Set-if-ABSENT, like <see cref="WithApplicationName"/>: a string that names a
    /// <c>Search Path</c> is returned unchanged, so an operator's own path wins.
    ///
    /// <para>The database-level default <c>PgMigrations.MigrateAsync</c> sets with <c>ALTER DATABASE ... SET search_path</c> governs only
    /// connections opened AFTER it commits, and a login that does not own the database never gets it. On a FRESH BYO store the whole
    /// first run then fails with <c>42P01: relation "wait_stats" does not exist</c>, as do the Viewer's and the hosts' bare-name reads
    /// (#6630). Any login may <c>SET</c> its own search_path, so this is safe for least-privilege BYO logins.</para>
    ///
    /// <para>APPENDS, never rewrites through a builder, for the empty-value reason in <see cref="PinSessionTimeZoneUtc"/>. The builder here
    /// only validates the string and reads the existing path.</para>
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
    /// <see cref="PinSessionTimeZoneUtc"/>'s overwrite: an <c>ApplicationName</c> the operator set keeps, because this is only a label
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
    /// The text a site prints or logs when a STORE connection string cannot be used, in place of the exception's own message. Npgsql
    /// reports a keyword it cannot set as <c>Couldn't set &lt;keyword&gt;</c>. A password with an unquoted <c>;</c> makes the text from
    /// that <c>;</c> to the next <c>=</c> the "keyword", and a password that starts with <c>=</c> puts the whole password there, so the
    /// message (and its <c>ParamName</c>, and the inner exception) can quote part of a secret. A password whose tail becomes a
    /// <c>Host</c> value with a ':' in it fails when Npgsql splits host and port, and that message quotes the text after the ':'.
    ///
    /// <para>This method never includes <c>ex.Message</c> or any inner exception's message. Its three outputs:
    /// (1) when <see cref="ArgumentException.ParamName"/> is a keyword Npgsql accepts (<see cref="NpgsqlConnectionStringBuilder.ContainsKey"/>),
    /// the CANONICAL spelling from Npgsql's own list, never the spelling in the exception, which can come from the secret, (2) one fixed
    /// sentence for each of Npgsql's own setting conflicts (a Maximum Pool Size below the Minimum Pool Size and the like), identified by
    /// the exception's type and fixed message, (3) one fixed hint for everything else. A password fragment that is itself a Npgsql keyword
    /// (<c>;port=x</c>) prints that keyword's canonical name, never its value. A site that passes this text to a logger must not also
    /// pass the exception: a logger appends its message and inner exceptions.</para>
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
    /// <see cref="DescribeParseFailure"/>'s text when <paramref name="connectionString"/> cannot be used, or null when it can. For a
    /// site that builds a data source from the string right afterwards and wants to say why it cannot, without a catch.
    ///
    /// <para>The proof is Npgsql's own construction step, the one <see cref="NpgsqlDataSource"/>'s <c>Create</c> runs, not only the string
    /// parser: construction also splits a <c>Host</c> value on its last ':' and range-checks the port (a password whose tail is
    /// <c>Host=x:y</c> throws a <see cref="FormatException"/> that quotes <c>y</c>), and rejects setting conflicts. The string is built the
    /// way those sites build theirs (application name, then the time zone pin) and the data source is disposed at once. Nothing is opened.</para>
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
                DarlingStoreConnection.PinSessionTimeZoneUtc(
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
