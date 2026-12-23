/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>#12816: what each security check means and how to fix it, one text for the tool, the web page and the Viewer.</summary>
public static class PgSecurityCheckText
{
    public static string WhatItMeans(string checkName) => checkName switch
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

    public static string? HowToFix(string checkName) => checkName switch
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
