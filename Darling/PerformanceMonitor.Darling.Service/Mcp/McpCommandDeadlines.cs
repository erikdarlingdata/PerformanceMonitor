/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The explicit command deadlines for the MCP and web read surface (#2874): every command under <c>Mcp/</c>, the shared
/// <see cref="CustomViewStore"/>, and the composed-query runner in <see cref="DarlingWebEndpoints"/>. Without one, a
/// command inherits Npgsql's undocumented 30 s default, and exceeding it surfaces as
/// <c>Exception while reading from stream</c>, which reads as a network fault (#2810, #2871, #2796).
///
/// <para>The enclosing bound is a server-side <c>statement_timeout</c> on the login role
/// (<c>ALTER ROLE mcp/viewer SET statement_timeout</c>), written by startup provisioning from
/// <c>config.config_service.compose_statement_timeout_seconds</c> and clamped by
/// <see cref="StoreConfigProvider.ClampComposeStatementTimeoutSeconds"/>. It is per role, so it bounds every statement
/// those identities run (see <see cref="DarlingTrendReader.QueryStoreDurationTrendFilteredSql"/> and
/// <see cref="QueryStoreTrendRouting"/>). A client-side deadline is still needed, for three reasons:</para>
///
/// <para>1. Bring-your-own PostgreSQL may have no such bound. <c>Darling/tools/provision-roles.sql</c> creates the roles
/// out of band, and the MCP host connects as them only when <c>postgres.mcpConnectionString</c> says so (#3914). Unset,
/// it connects as the owner, which has no <c>statement_timeout</c> (<see cref="DarlingMcpHostService"/>), so the client
/// deadline is the only bound. A BYO operator has no knob for it either, so the values are not aggressive.</para>
///
/// <para>2. On a managed store the role bound is operator-tunable up to 600 s. Raising
/// <c>compose_statement_timeout_seconds</c> for one heavy custom view raises it for every statement the <c>mcp</c> role
/// runs. The client deadline keeps ordinary reads bounded.</para>
///
/// <para>3. A role <c>SET</c> takes effect on the role's next session
/// (<see cref="DarlingConfig.ComposeStatementTimeoutSeconds"/>: "This is not a kill switch."). The MCP host builds its pool
/// once, and <see cref="DarlingManagedRoles.ReassertComposeStatementTimeoutAsync"/> logs that a connected client keeps
/// the old ceiling until it reconnects. A <c>CommandTimeout</c> binds the next command on an already-open pooled
/// connection.</para>
///
/// <para>No <c>[McpServerTool]</c> method takes a <c>CancellationToken</c>, and the one tool that names one passes
/// <c>CancellationToken.None</c> (<see cref="DarlingMcpCustomViewTools"/> into
/// <see cref="DarlingWebEndpoints.RunComposedPanelAsync"/>). An agent that gives up on a call leaves the query running and
/// the pooled connection held. The web half threads <c>HttpContext.RequestAborted</c>, so there the deadline is a
/// backstop, and on MCP it is the only bound.</para>
///
/// <para>The MCP host has its own data source, separate from the web host's and the worker's collection pool, so a
/// stalled MCP read cannot starve collection. The pool bound still matters because every pooled connection is a
/// <c>postgres.exe</c> process that must re-reserve the shared memory region at spawn, so a longer hold means more
/// spawns (#2901). The widest fan-out here is <c>get_object_usage</c>, four reads for each of at most two
/// registrations, against <c>MaxPoolSize = 24</c>.</para>
///
/// <para>Two regimes: shipped reads take a fixed constant. The composed-query runner cannot, because the operator's knob
/// is the declared bound for that query class and a fixed constant under it would override a deliberate choice.</para>
/// </summary>
internal static class McpCommandDeadlines
{
    /// <summary>
    /// The deadline for the shipped-shape commands: everything under <c>Mcp/</c> plus <see cref="CustomViewStore"/>.
    ///
    /// <para>"Read" names the surface, not the verb. The custom-view insert, update and delete in
    /// <see cref="CustomViewStore"/>, the <c>config_alert_settings</c> update behind the alert-tuning tool, and the
    /// server-registry insert and delete behind <c>add_servers</c> and <c>remove_server</c> share this bound: same
    /// least-privilege pool, no <c>CancellationToken</c>, same role <c>statement_timeout</c>, and each is a single-row
    /// primary-key statement on a <c>config</c> table, cheaper than the reads the bound was floored on. See
    /// <see cref="StorageCommandDeadlines.McpReadSeconds"/>.</para>
    ///
    /// <para>Above the managed store's shipped server-side ceiling, deliberately (#4442). The role's earlier 15 s
    /// <c>statement_timeout</c> fired on <c>get_query_store_duration_trend</c> over 7 days with <c>57014</c>. Sitting
    /// above the ceiling keeps the server-side timeout the one that fires, because <c>57014</c> names the cause while
    /// Npgsql's own deadline renders as <c>Exception while reading from stream</c> and is misdiagnosed as a network
    /// fault (#2826).</para>
    ///
    /// <para>Above <see cref="StorageCommandDeadlines.McpReadSeconds"/> on purpose: #4442 raises only the composed
    /// web and MCP read path above the ceiling. The <c>.Storage</c> <c>DarlingPg*Reader</c> family stays at its #3004
    /// band, under the ceiling. <c>McpReadCommandTimeoutTests</c> pins the direction.</para>
    /// </summary>
    internal const int ReadSeconds = StorageCommandDeadlines.ComposedReadSeconds;

    /// <summary>
    /// The composed-query deadline when the operator's configured value cannot be read: the shipped default (#4442),
    /// also held by <see cref="DarlingConfig.ComposeStatementTimeoutSeconds"/>, <c>ComposeSpec.StatementTimeout</c> and
    /// the <c>value &lt;= 0</c> arm of <see cref="StoreConfigProvider.ClampComposeStatementTimeoutSeconds"/>, so a store
    /// that cannot answer lands on the number an untuned store would.
    ///
    /// <para>The lookup is defensive and fails to the smaller value, never a larger one: the row may not be seeded, the
    /// store may predate the V78 column, and the least-privilege pool may lack the grant. None of these should fail a
    /// panel, and a larger value would grant more time when the store is least able to answer.</para>
    ///
    /// <para>The catch is any failure, not only the schema-shaped ones. The composed query is about to run on the same
    /// pool and will surface the same failure with its own error. Cancellation is re-thrown, because a caller that gave up
    /// must not be told the store is untunable.</para>
    /// </summary>
    internal const int ComposedQueryFallbackSeconds = 60;

    /// <summary>
    /// The deadline for the composed-query runner, <c>RunComposedQueryAsync</c>, reached from the web
    /// <c>/api/compose/run</c> endpoint and the MCP <c>run_custom_view_panel</c> tool through
    /// <see cref="DarlingWebEndpoints.RunComposedPanelAsync"/>.
    ///
    /// <para>It cannot take <see cref="ReadSeconds"/>: it runs operator-authored SQL, and
    /// <c>config.config_service.compose_statement_timeout_seconds</c> is the operator's declared bound for that query
    /// class. A fixed constant would cut off a panel an operator raised the knob for.</para>
    ///
    /// <para>It is read from the store here, not plumbed from the host. The store is authoritative and hot-swappable
    /// (#2918), so a value captured at host start is wrong after the first change, and the file value is only the seed.
    /// <see cref="DarlingWebEndpoints.MapAll"/> has the host's config but the MCP tool has only the data source, so
    /// plumbing would give the two surfaces different values.</para>
    ///
    /// <para>Do not cache it like <c>ComposeStoreAvailability.GetRollupsAsync</c>, which caches per data source because
    /// the set of rollups changes only on migration. A cached deadline would pin whatever the knob said at the first
    /// panel run. It is resolved once per run, so a panel with annotation overlays pays one read.</para>
    ///
    /// <para>Clamped through <see cref="StoreConfigProvider.ClampComposeStatementTimeoutSeconds"/> so a hand-edited row
    /// cannot widen the deadline any more than the role setting. A null or non-positive value maps onto
    /// <see cref="ComposedQueryFallbackSeconds"/>.</para>
    /// </summary>
    internal static async Task<int> ResolveComposedQuerySecondsAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(ComposeDeadlineSql);
            command.CommandTimeout = ReadSeconds;
            var value = await command.ExecuteScalarAsync(cancellationToken);

            return StoreConfigProvider.ClampComposeStatementTimeoutSeconds(value is int seconds ? seconds : 0);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return ComposedQueryFallbackSeconds;
        }
    }

    /// <summary>
    /// Schema-qualified, like <c>DarlingManagedRoles</c>' read of the same column: the least-privilege pools carry a
    /// <c>collect,config</c> search path, but this read also runs on paths where that cannot be assumed.
    /// </summary>
    private const string ComposeDeadlineSql =
        "SELECT compose_statement_timeout_seconds FROM config.config_service WHERE id = 1";
}
