/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V420 (#14048): the CHECK on <c>config.investigation_requests.family</c> also accepts <c>security</c>, the family of the agent
/// audit alerts.
/// </summary>
public static class InvestigationSecurityFamily
{
    /// <summary>The store schema version that has this CHECK.</summary>
    public const int Version = 420;

    /// <summary>The rung's script: V184's CHECK replaced under the same name.</summary>
    public const string MigrationSql = """
ALTER TABLE config.investigation_requests
    DROP CONSTRAINT IF EXISTS ck_investigation_requests_family;
ALTER TABLE config.investigation_requests
    ADD CONSTRAINT ck_investigation_requests_family CHECK (family IN
        ('blocking', 'query_performance', 'resources', 'availability', 'jobs', 'self_monitor', 'security', 'other'));
""";
}
