/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The two sentences about the hypothetical-index login that the service's refusal and the Viewer's disabled "Check selected" button both give (#12277 part C). They live here because the
/// Viewer does not reference the service: a second copy of the sentence would drift from the one the single check answers with.
/// </summary>
public static class HypotheticalIndexLoginText
{
    /// <summary>The grants the login needs, as one sentence the refusals and the docs share.</summary>
    public const string GrantsText =
        "CONNECT on the database, USAGE on the schemas of the statements to test (and on the schema hypopg is installed in), "
        + "and SELECT on the tables those statements read. It needs no write grants and no pg_monitor, pg_read_all_stats, "
        + "pg_read_all_data or superuser role.";

    /// <summary>What a server with no login set up is told: the check never runs under the monitoring login, what the login needs and where to set it.</summary>
    public static string NoLogin(string displayName) =>
        $"The hypothetical-index check needs its own PostgreSQL login on '{displayName}', and none is set. The check never runs under the "
        + "monitoring login. Create a login with " + GrantsText + " Its password must be a SCRAM-SHA-256 password. Then set "
        + "hypotheticalIndexUsername and hypotheticalIndexEncryptedPassword for this server: the login name, and an env:NAME or "
        + "file:path reference to its password.";
}
