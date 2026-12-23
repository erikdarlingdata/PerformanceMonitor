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
        "state is warning, review, not_visible, ok or not_applicable, listed in that order. not_visible means the check could not be read and is never an all clear: reason names the grant. " +
        "Server checks appear once, database checks once per database. item_count counts everything found. items holds at most 50, worst first. " +
        "what_it_means explains the check, and how_to_fix (warning and review only) is text to read, never run by this product. " +
        "A database that has had no capture in the newest day is left out. " +
        "Status words: unavailable (the collector has stored nothing), precondition (the collector's latest run was refused), not_collected (the engine has no such data).")]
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
                return unmet ?? McpHelpers.Status(
                    "unavailable",
                    $"No security checks are stored for {resolved.DisplayName}. The pg_security_checks collector runs every 6 hours. get_collection_log shows its runs.");
            }

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                checks = rows.Select(r => new
                {
                    check_name = r.CheckName,
                    scope = r.Scope,
                    database = r.DatabaseName,
                    state = r.State,
                    item_count = r.ItemCount,
                    items = r.Items is null ? null : JsonNode.Parse(r.Items),
                    reason = r.Reason,
                    captured_at = DateTime.SpecifyKind(r.CapturedAt, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture),
                    what_it_means = WhatItMeans(r.CheckName),
                    how_to_fix = r.State is "warning" or "review" ? HowToFix(r.CheckName) : null,
                }),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_security_checks", ex);
        }
    }

    internal static string WhatItMeans(string checkName) => checkName switch
    {
        "hba_no_password" => "pg_hba.conf rules that use trust let a matching client connect without a password.",
        "hba_clear_password" => "pg_hba.conf rules that use password send the password as clear text unless the connection is encrypted.",
        "hba_md5" => "pg_hba.conf rules that use md5 accept the older MD5 password method. A login whose stored password is SCRAM still authenticates with SCRAM under such a rule.",
        "hba_errors" => "pg_hba.conf lines that PostgreSQL cannot read are not in effect.",
        "password_encryption" => "password_encryption sets how new passwords are stored.",
        "unencrypted_sessions" => "Client sessions from another machine that use neither TLS nor GSSAPI encryption.",
        "superuser_logins" => "Logins other than the first superuser that hold superuser.",
        "server_access_logins" => "Logins that can read or write server files or run server programs without being superuser.",
        "public_schema_create" => "Every role can create objects in the public schema of this database.",
        _ => "",
    };

    internal static string? HowToFix(string checkName) => checkName switch
    {
        "hba_no_password" => "Change trust to scram-sha-256 (or peer for local) in pg_hba.conf, then reload.",
        "hba_clear_password" => "Change password to scram-sha-256 in pg_hba.conf, or use hostssl, then reload.",
        "hba_md5" => "Set password_encryption to scram-sha-256, set each login's password again, then change md5 to scram-sha-256 in pg_hba.conf and reload.",
        "hba_errors" => "Correct the named lines in pg_hba.conf, then reload.",
        "password_encryption" => "Set password_encryption to scram-sha-256 (in the parameter group on a managed service), reload, then set each password again. A stored password keeps its old form until then.",
        "unencrypted_sessions" => "Enable TLS on the server, require it with hostssl rules, and set sslmode=require or stronger in the client.",
        "superuser_logins" => "Remove superuser with ALTER ROLE name NOSUPERUSER where the login does not need it.",
        "server_access_logins" => "Revoke the role with REVOKE role_name FROM login_name where the login does not need it.",
        "public_schema_create" => "REVOKE CREATE ON SCHEMA public FROM PUBLIC; in that database.",
        _ => null,
    };
}
