/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V385 (#12180): <c>collect.darling_store_versions()</c>, the set of rung ids the store has applied. <c>darling_schema_version</c> is owner-only, so a
/// Viewer login could only guess the store's version from which objects exist (<c>ViewerDataService.StoreSchemaProbeSql</c>). From V376 on a rung id is a
/// unique id that lands in any order, so a maximum no longer says which rungs ran, and the Viewer needs the set. The function is <c>SECURITY DEFINER</c>,
/// owned by the role that runs the migrations, with a pinned search path, and returns the ids and nothing else. It is created without PUBLIC execute and
/// granted to the four managed roles that exist when the rung runs. The managed role batch and <c>Darling/tools/provision-roles.sql</c> grant it to roles
/// created later. A Viewer on a store from before this rung, or a login without the grant, falls back to the frozen sentinel probe, and V385 is the last
/// rung that probe knows. A rollback reads nothing differently: an older build never calls the function.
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
