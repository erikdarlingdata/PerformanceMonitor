/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>#12816: <c>get_pg_security_checks</c>, a stored read of the <c>pg_security_checks</c> collector, never a monitored server.</summary>
[McpServerToolType]
public sealed class DarlingMcpPgSecurityTools
{
    private const string CollectorTable = "pg_security_checks";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_security_checks"), Description(
        "Security checks of a PostgreSQL target: pg_hba.conf rules, password encryption, unencrypted sessions, superuser and file-access logins, public schema CREATE. <<GUIDE>> " +
        "Reads the newest captures of the pg_security_checks collector (every 6 hours, per database), never a monitored server. " +
        "state is warning, review, not_visible, ok or not_applicable, listed in that order. not_visible means the check could not be read and is never an all clear: reason says why, such as a missing grant. " +
        "Server checks appear once, database checks once per database. item_count counts everything found. items holds at most 50, worst first. " +
        "when_ok says what an ok leaves open. Warning and review only: what_it_means explains the finding, how_to_fix is text to read, never run by this product. " +
        "old true means the row is not current: more than a day old, or a newer run did not read its database. databases_not_read names the databases that the newest run did not read. " +
        "last_run_failed true means the latest run gave no complete result: the checks are from results_at, and not_read_note has the error. " +
        "Status words: unavailable (the collector has stored nothing: hints.reason is no_run or last_run_failed), precondition (the collector's latest run was refused), not_collected (the engine has no such data).")]
    public static async Task<string> GetPgSecurityChecks(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var rows = await DarlingPgSecurityChecksReader.GetLatestAsync(postgres, resolved.ServerId, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            if (rows.Count == 0)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, cancellationToken);
                if (unmet is not null) return unmet;

                var (status, runError, at) = await DarlingPgSecurityChecksReader.GetLastRunAsync(postgres, resolved.ServerId, cancellationToken);
                if (status is not null && status != "SUCCESS")
                {
                    return McpHelpers.Status("unavailable", PgSecurityCheckText.LastRunFailed + " " + PgSecurityCheckText.LastRunDetail(status, runError, at),
                        new { reason = "last_run_failed" });
                }

                return McpHelpers.Status(
                    "unavailable",
                    $"No security checks are stored for {resolved.DisplayName}. The pg_security_checks collector runs every 6 hours. get_collection_log shows its runs.",
                    status is null ? new { reason = "no_run" } : null);
            }

            var notRead = await DarlingPgSecurityChecksReader.GetNotReadDatabasesAsync(postgres, resolved.ServerId, cancellationToken);
            var (lastStatus, lastError, lastAt) = await DarlingPgSecurityChecksReader.GetLastRunAsync(postgres, resolved.ServerId, cancellationToken);
            var resultsAt = rows.Max(r => r.CapturedAt);
            var lastRunFailed = PgSecurityCheckText.LastRunFailedNote(lastStatus, lastError, lastAt, resultsAt);
            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                results_at = DateTime.SpecifyKind(resultsAt, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture),
                last_run_failed = lastRunFailed is not null,
                databases_not_read = notRead,
                /* The page draws this note above the table, so a failed last run is said here too. */
                not_read_note = lastRunFailed is null && notRead.Count == 0 ? null
                    : string.Join(' ', new[] { lastRunFailed?.Full, PgSecurityCheckText.NotReadFull(notRead) }.Where(t => !string.IsNullOrEmpty(t))),
                checks = rows.Select(r => new
                {
                    check_name = r.CheckName,
                    scope = r.Scope,
                    database = r.DatabaseName,
                    state = r.State,
                    old = r.IsOld,
                    item_count = r.ItemCount,
                    items = r.Items is null ? null : JsonNode.Parse(r.Items),
                    reason = r.Reason,
                    captured_at = DateTime.SpecifyKind(r.CapturedAt, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture),
                    what_it_means = r.State is "warning" or "review" ? PgSecurityCheckText.WhatItMeans(r.CheckName) : null,
                    when_ok = r.State == "ok" && PgSecurityCheckText.WhenOk(r.CheckName) is { Length: > 0 } open ? open : null,
                    how_to_fix = r.State is "warning" or "review" ? PgSecurityCheckText.HowToFix(r.CheckName) : null,
                }),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_security_checks", ex);
        }
    }

}
