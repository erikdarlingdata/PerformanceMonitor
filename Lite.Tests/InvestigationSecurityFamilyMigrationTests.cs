/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// v96 (#14048), the twin of Darling's V420: a v95 store refuses a <c>security</c> investigation request and accepts it after the
/// upgrade, which keeps every stored request.
/// </summary>
public sealed class InvestigationSecurityFamilyMigrationTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "lite-security-family-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try
        {
            Directory.Delete(_root, recursive: true);
        }
        catch (IOException)
        {
        }
    }

    /// <summary>An upgrade that stops between the delete and the insert of the version row leaves <paramref name="versionRow"/> false.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ASecurityRequest_IsRefusedByAV95Store_AndStoredAfterTheUpgrade(bool versionRow)
    {
        Directory.CreateDirectory(_root);
        var path = Path.Combine(_root, "v95.duckdb");
        using (var first = new DuckDbInitializer(path))
        {
            await first.InitializeAsync();
        }

        string before;
        using (var connection = new DuckDBConnection($"Data Source={path}"))
        {
            connection.Open();
            Run(connection, "DROP TABLE investigation_requests");
            Run(connection, V95Table);
            Insert(connection, InvestigationFamily.Availability);
            Run(connection, "UPDATE investigation_requests SET state = 'claimed', claimed_by = 'agent-1', claim_count = 2, lease_minutes = 30, brief = '{}', max_severity = 'Warning', follow_up_at = TIMESTAMP '2026-01-02 03:04:05.678901'");
            Assert.ThrowsAny<DuckDBException>(() => Insert(connection, InvestigationFamily.Security));
            before = Row(connection);
            Run(connection, "DELETE FROM schema_version");
            if (versionRow)
            {
                Run(connection, "INSERT INTO schema_version (version) VALUES (95)");
            }
        }

        using (var upgraded = new DuckDbInitializer(path))
        {
            await upgraded.InitializeAsync();
        }

        using (var connection = new DuckDBConnection($"Data Source={path}"))
        {
            connection.Open();
            Assert.Equal(DuckDbInitializer.CurrentSchemaVersion.ToString(CultureInfo.InvariantCulture), Scalar(connection, "SELECT MAX(version) FROM schema_version"));
            Assert.Equal("1", Scalar(connection, "SELECT count(*) FROM investigation_requests"));
            Assert.Equal(before, Row(connection));

            /* Every family the product maps to is one the upgraded store takes. */
            foreach (var family in InvestigationFamily.All)
            {
                Insert(connection, family);
            }

            Assert.Equal("1", Scalar(connection, "SELECT count(*) FROM investigation_requests WHERE family = 'security'"));
            Assert.ThrowsAny<DuckDBException>(() => Insert(connection, "not_a_family"));
        }
    }

    /* The table as a v95 store holds it. */
    private const string V95Table = @"
CREATE TABLE investigation_requests (
    request_id UUID PRIMARY KEY,
    route_id INTEGER NOT NULL,
    server_id INTEGER NOT NULL,
    server_name VARCHAR NOT NULL,
    family VARCHAR NOT NULL,
    first_metric VARCHAR NOT NULL,
    first_dedup_key VARCHAR,
    story_path_hash VARCHAR,
    first_alert_at TIMESTAMP NOT NULL,
    last_alert_at TIMESTAMP NOT NULL,
    window_until TIMESTAMP NOT NULL,
    alert_count INTEGER NOT NULL DEFAULT 1,
    state VARCHAR NOT NULL DEFAULT 'open',
    autonomy_level SMALLINT NOT NULL DEFAULT 1,
    opened_at TIMESTAMP NOT NULL,
    expires_at TIMESTAMP NOT NULL,
    lease_minutes INTEGER NOT NULL DEFAULT 15,
    claimed_by VARCHAR,
    claim_id UUID,
    claimed_at TIMESTAMP,
    lease_until TIMESTAMP,
    claim_count INTEGER NOT NULL DEFAULT 0,
    brief_format SMALLINT,
    brief VARCHAR,
    reported_at TIMESTAMP,
    closed_at TIMESTAMP,
    closed_by VARCHAR,
    closed_reason VARCHAR,
    evidence_state VARCHAR,
    max_severity VARCHAR,
    follow_up_of UUID,
    follow_up_at TIMESTAMP,
    CHECK (family IN ('blocking', 'query_performance', 'resources', 'availability', 'jobs', 'self_monitor', 'other')),
    CHECK (state IN ('open', 'claimed', 'reported', 'closed', 'expired'))
)";

    private static void Insert(DuckDBConnection connection, string family) => Run(connection, $@"
INSERT INTO investigation_requests
    (request_id, route_id, server_id, server_name, family, first_metric, first_alert_at, last_alert_at, window_until, opened_at, expires_at)
VALUES (uuid(), 1, 1, 'srv-1', '{family}', 'm', TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-01')");

    /// <summary>The one stored request as text, every column by name.</summary>
    private static string Row(DuckDBConnection connection) =>
        Scalar(connection, "SELECT CAST(r AS VARCHAR) FROM investigation_requests AS r");

    private static void Run(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static string Scalar(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return Convert.ToString(command.ExecuteScalar(), CultureInfo.InvariantCulture)!;
    }
}
