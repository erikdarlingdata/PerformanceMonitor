/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>#12816: what each security check means and how to fix it, one text for the tool, the web page and the Viewer.</summary>
public static class PgSecurityCheckText
{
    private const int NamedDatabases = 3;

    /// <summary>What a list with no rows says when no run is logged.</summary>
    public const string NoRunYet = "The first check runs a few minutes after monitoring starts.";

    /// <summary>What a list with no rows says when the last logged run gave none.</summary>
    public const string LastRunFailed = "The last security check did not finish.";

    /// <summary>The databases the newest run did not read, the first few by name. Empty for none.</summary>
    public static string NotReadShort(IReadOnlyList<string> databases)
    {
        ArgumentNullException.ThrowIfNull(databases);
        if (databases.Count == 0) return "";
        var more = databases.Count - NamedDatabases;
        return "Not read by the newest check: " + string.Join(", ", databases.Take(NamedDatabases))
            + (more > 0 ? " and " + more.ToString(CultureInfo.InvariantCulture) + " more." : ".");
    }

    /// <summary><see cref="NotReadShort"/> with every name and what to do. Empty for none.</summary>
    public static string NotReadFull(IReadOnlyList<string> databases)
    {
        ArgumentNullException.ThrowIfNull(databases);
        return databases.Count == 0
            ? ""
            : "Not read by the newest check: " + string.Join(", ", databases)
                + ". Check that the monitoring login can connect. The collection log holds the error of each run.";
    }

    /// <summary>The time and the logged error of the last run.</summary>
    public static string LastRunDetail(string? status, string? error, DateTime? atUtc) =>
        string.Create(CultureInfo.InvariantCulture, $"The run at {atUtc:yyyy-MM-dd HH:mm}Z ended with {status}")
            + (string.IsNullOrWhiteSpace(error) ? "." : ": " + error);

    private const string FileRules = "The rules are read from the file, which is in force after a reload.";

    /// <summary>What an OK leaves open, or an empty string: the server can still run rules that the file no longer holds.</summary>
    public static string WhenOk(string checkName) =>
        checkName is "hba_no_password" or "hba_clear_password" or "hba_md5" ? FileRules : "";

    /// <summary>What a list with rows says when the last run failed: the failure and the time of the results shown. Null when it did not fail.</summary>
    public static (string Short, string Full)? LastRunFailedNote(string? status, string? error, DateTime? atUtc, DateTime resultsAtUtc)
    {
        if (status is null or "SUCCESS") return null;
        var shown = string.Create(CultureInfo.InvariantCulture, $"{LastRunFailed} These results are from {resultsAtUtc:yyyy-MM-dd HH:mm}Z.");
        return (shown, shown + " " + LastRunDetail(status, error, atUtc));
    }

    public static string WhatItMeans(string checkName) => checkName switch
    {
        "hba_no_password" => "pg_hba.conf rules that use trust let a matching client connect without a password. " + FileRules,
        "hba_clear_password" => "pg_hba.conf rules that use password send the password as clear text unless the connection is encrypted. " + FileRules,
        "hba_md5" => "pg_hba.conf rules that use md5 accept the older MD5 password method. A login whose stored password is SCRAM still authenticates with SCRAM under such a rule. " + FileRules,
        "hba_errors" => "PostgreSQL cannot read these pg_hba.conf lines. A reload rejects the whole file, so the server may still run the old rules.",
        "password_encryption" => "password_encryption sets how new passwords are stored.",
        "unencrypted_sessions" => "Client sessions from another machine that use neither TLS nor GSSAPI encryption.",
        "superuser_logins" => "Logins other than the first superuser that hold superuser.",
        "server_access_logins" => "Logins that can read or write server files or run server programs without being superuser.",
        "public_schema_create" => "Every role can create objects in the public schema of this database.",
        _ => "",
    };

    public static string? HowToFix(string checkName) => checkName switch
    {
        "hba_no_password" => "Change trust to scram-sha-256 (or peer for local) in pg_hba.conf, then reload.",
        "hba_clear_password" => "Change password to scram-sha-256 in pg_hba.conf, or use hostssl, then reload.",
        "hba_md5" => "Set password_encryption to scram-sha-256, set each login's password again, then change md5 to scram-sha-256 in pg_hba.conf and reload.",
        "hba_errors" => "Correct the named lines in pg_hba.conf, then reload.",
        "password_encryption" => "Set password_encryption to scram-sha-256 (in the parameter group on a managed service), reload, then set each password again. A stored password keeps its old form until then.",
        "unencrypted_sessions" => "Enable TLS on the server, require it with hostssl rules, and set sslmode=require or stronger in the client.",
        "superuser_logins" => "Take superuser away from each login that does not need it (the NOSUPERUSER role attribute).",
        "server_access_logins" => "Where the login does not need it: REVOKE role_name FROM login_name. Where the row says through a group, REVOKE role_name FROM group_name, which takes it from every member of that group.",
        "public_schema_create" => "REVOKE CREATE ON SCHEMA public FROM PUBLIC; in that database.",
        _ => null,
    };
}
