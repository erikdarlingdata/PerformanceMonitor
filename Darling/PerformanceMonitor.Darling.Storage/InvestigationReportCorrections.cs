/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V332 (#10245): the dated corrections the agent that submitted an investigation report may add to it after its request closes.
/// <c>config.investigation_report_corrections</c> is append-only: one row per correction, beside the report it corrects, which never changes.
/// The foreign key to <c>config.investigation_reports</c> cascades, so a correction lives exactly as long as its report (the retention delete
/// of a request takes its report, and the report takes its corrections). No role may UPDATE or DELETE a row: <c>mcp</c> holds INSERT (the
/// <c>correct_investigation_report</c> tool writes as that login) and every role reads.
///
/// <para><b>An older build neither shows nor accepts corrections.</b> It never reads the table and has no tool that writes it. The rows stay
/// where they are, and a build that knows the table shows them again. The rollback list in docs/darling/admin.md says so.</para>
/// </summary>
public static class InvestigationReportCorrections
{
    /// <summary>The store schema version that adds the table. One constant so a renumber, when another rung lands first, is one edit.</summary>
    public const int Version = 332;

    /// <summary>The rung: one table and its index. Catalog-only, no data moves. Idempotent.</summary>
    public const string CreateSql = @"
CREATE TABLE IF NOT EXISTS config.investigation_report_corrections
(
    correction_id bigint GENERATED ALWAYS AS IDENTITY,
    report_id bigint NOT NULL,
    corrected_at timestamptz NOT NULL DEFAULT now(),
    agent_id text NOT NULL,
    text text NOT NULL,
    CONSTRAINT pk_investigation_report_corrections PRIMARY KEY (correction_id),
    CONSTRAINT fk_investigation_report_corrections_report FOREIGN KEY (report_id)
        REFERENCES config.investigation_reports (report_id) ON DELETE CASCADE,
    CONSTRAINT ck_investigation_report_corrections_agent CHECK (agent_id ~ '^[A-Za-z0-9._:-]{1,64}$'),
    CONSTRAINT ck_investigation_report_corrections_text CHECK (length(text) BETWEEN 1 AND 4000)
);

CREATE INDEX IF NOT EXISTS ix_investigation_report_corrections_report
    ON config.investigation_report_corrections (report_id, corrected_at);

REVOKE ALL ON config.investigation_report_corrections FROM PUBLIC;
DO $do$
DECLARE
   r text;
BEGIN
   /* Every role provision-roles.sql makes (admin, viewer, web, mcp) reads the table and none may change or remove a row. mcp alone inserts: the
      correct_investigation_report tool runs as that login. The service's own writes run as the store owner and need no grant. */
   FOREACH r IN ARRAY ARRAY['admin', 'viewer', 'web', 'mcp']
   LOOP
      IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = r) THEN
         EXECUTE pg_catalog.format('REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.investigation_report_corrections FROM %I', r);
         EXECUTE pg_catalog.format('GRANT SELECT ON config.investigation_report_corrections TO %I', r);
      END IF;
   END LOOP;
   IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'mcp') THEN
      GRANT INSERT ON config.investigation_report_corrections TO mcp;
   END IF;
END $do$;";
}
