/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V385 (#12180): <c>collect.darling_store_versions()</c>, the applied rung ids. <c>darling_schema_version</c> is owner-only, and from
/// V376 rungs land in any order, so a maximum does not say which ran. <c>SECURITY DEFINER</c>, pinned search path, no PUBLIC execute,
/// granted to the managed roles that exist when it runs. The managed role batch and <c>provision-roles.sql</c> grant later roles.
/// The Viewer refuses a store without the function, which makes the store older than V385 (#14530).
/// </summary>
public static class PgStoreVersionsFunction
{
    /// <summary>The store schema version that has <see cref="FunctionName"/>.</summary>
    public const int Version = 385;

    public const string FunctionName = "darling_store_versions";

    /// <summary>The rung's script: the function, no PUBLIC execute, and the grant to the managed roles that exist.</summary>
    public const string MigrationSql = """
CREATE OR REPLACE FUNCTION collect.darling_store_versions()
RETURNS SETOF integer
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, collect
AS $fn$
SELECT v.version FROM collect.darling_schema_version AS v ORDER BY v.version
$fn$;

REVOKE ALL ON FUNCTION collect.darling_store_versions() FROM PUBLIC;

DO $grant$
DECLARE
    managed_role text;
BEGIN
    FOREACH managed_role IN ARRAY ARRAY['admin', 'viewer', 'web', 'mcp']
    LOOP
        IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = managed_role) THEN
            EXECUTE pg_catalog.format('GRANT EXECUTE ON FUNCTION collect.darling_store_versions() TO %I', managed_role);
        END IF;
    END LOOP;
END
$grant$;
""";
}
