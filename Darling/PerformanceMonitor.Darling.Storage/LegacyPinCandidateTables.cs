/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The old-format saved passwords in the store when it reached V167 (#5456), for the one-time pin step
/// (<c>DarlingPasswordKeyStore.SnapshotLegacyPinsAsync</c>). It pins a value only when the value and its connection still equal this record.
/// Nothing here writes: the owner-only trigger (<see cref="CreateSql"/>) refuses every other writer.
/// </summary>
public static class LegacyPinCandidateTables
{
    /// <summary>The store schema version of the rung that creates the table and records the values (V167).</summary>
    public const int RungVersion = 167;

    /// <summary>The connection columns the candidate table records, in the order <see cref="ServerConnectionIdentity.StoredColumns"/>
    /// lists them without <c>query_store_replica</c>, which V213 (#6254) added to the server table after this record was taken.
    /// A recorded value was sealed, or pinned, for a connection with no Query Store replica, so the pin step reads these columns
    /// and passes no replica; a live row that has one then no longer matches its record and its password is entered again.</summary>
    public const string ConnectionColumns = "host, port, engine, database, read_only_intent, auth, username, " +
        "encrypt_mode, trust_server_certificate, multi_subnet_failover";

    /// <summary>
    /// The table, its two owner-only triggers and row-level security. The triggers exist before <see cref="CaptureSql"/> runs, so no one else can write it.
    /// It holds the SHA-256 of each stored text (never the text) and the connection columns the pin binds it to. Idempotent.
    /// The V167 rung embeds this text: add a new rung, never edit this one.
    /// </summary>
    public const string CreateSql = @"
CREATE TABLE IF NOT EXISTS config.legacy_secret_pin_candidate
(
    server_id integer NOT NULL,
    slot text NOT NULL,
    value_sha256 bytea NOT NULL,
    host text,
    port integer,
    engine text,
    database text,
    read_only_intent boolean,
    auth text,
    username text,
    encrypt_mode text,
    trust_server_certificate boolean,
    multi_subnet_failover boolean,
    remediation_username text,
    smtp_use_ssl boolean,
    captured_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    CONSTRAINT pk_legacy_secret_pin_candidate PRIMARY KEY (server_id, slot),
    CONSTRAINT ck_legacy_secret_pin_candidate_slot CHECK (slot IN ('server', 'remediation', 'smtp'))
);

ALTER TABLE config.legacy_secret_pin_candidate ENABLE ROW LEVEL SECURITY;

DROP TRIGGER IF EXISTS trg_legacy_secret_pin_candidate_owner_only_row ON config.legacy_secret_pin_candidate;
CREATE TRIGGER trg_legacy_secret_pin_candidate_owner_only_row
    BEFORE INSERT OR UPDATE OR DELETE ON config.legacy_secret_pin_candidate
    FOR EACH ROW EXECUTE FUNCTION config.password_key_owner_only();
DROP TRIGGER IF EXISTS trg_legacy_secret_pin_candidate_owner_only_truncate ON config.legacy_secret_pin_candidate;
CREATE TRIGGER trg_legacy_secret_pin_candidate_owner_only_truncate
    BEFORE TRUNCATE ON config.legacy_secret_pin_candidate
    FOR EACH STATEMENT EXECUTE FUNCTION config.password_key_owner_only();

ALTER TABLE config.legacy_secret_pin_candidate ENABLE ALWAYS TRIGGER trg_legacy_secret_pin_candidate_owner_only_row;
ALTER TABLE config.legacy_secret_pin_candidate ENABLE ALWAYS TRIGGER trg_legacy_secret_pin_candidate_owner_only_truncate;";

    /// <summary>
    /// Records every old-format saved password now: server, remediation and mail-server values that are neither a reference (<c>env:</c> / <c>file:</c>) nor sealed.
    /// Runs only while the pin marker is <c>pending</c>. The mail server's row is <c>server_id</c> 0. Idempotent.
    /// </summary>
    public const string CaptureSql = @"
INSERT INTO config.legacy_secret_pin_candidate
    (server_id, slot, value_sha256, host, port, engine, database, read_only_intent, auth, username, encrypt_mode,
     trust_server_certificate, multi_subnet_failover, remediation_username, smtp_use_ssl)
SELECT v.server_id, v.slot, pg_catalog.sha256(pg_catalog.convert_to(v.stored, 'UTF8')), v.host, v.port, v.engine, v.database,
       v.read_only_intent, v.auth, v.username, v.encrypt_mode, v.trust_server_certificate, v.multi_subnet_failover,
       v.remediation_username, v.smtp_use_ssl
FROM (
    SELECT s.server_id, 'server'::text AS slot, s.encrypted_password AS stored, s.host, s.port, s.engine, s.database,
           s.read_only_intent, s.auth, s.username, s.encrypt_mode, s.trust_server_certificate, s.multi_subnet_failover,
           NULL::text AS remediation_username, NULL::boolean AS smtp_use_ssl
    FROM config.config_monitored_servers AS s
    UNION ALL
    SELECT s.server_id, 'remediation'::text, s.remediation_encrypted_password, s.host, s.port, s.engine, s.database,
           s.read_only_intent, s.auth, s.username, s.encrypt_mode, s.trust_server_certificate, s.multi_subnet_failover,
           s.remediation_username, NULL::boolean
    FROM config.config_monitored_servers AS s
    UNION ALL
    SELECT 0, 'smtp'::text, n.smtp_encrypted_password, n.smtp_host, n.smtp_port, NULL::text, NULL::text,
           NULL::boolean, NULL::text, n.smtp_username, NULL::text, NULL::boolean, NULL::boolean,
           NULL::text, n.smtp_use_ssl
    FROM config.config_notification AS n
    WHERE n.id = 1
) AS v
WHERE v.stored IS NOT NULL
  AND v.stored !~ '^\s*$'
  AND NOT pg_catalog.starts_with(v.stored, 'sealed:')
  AND NOT pg_catalog.starts_with(v.stored, 'env:')
  AND NOT pg_catalog.starts_with(v.stored, 'file:')
  AND EXISTS (SELECT 1 FROM config.legacy_secret_pin_marker AS m WHERE m.id = 1 AND m.state = 'pending')
ON CONFLICT (server_id, slot) DO NOTHING;";

    /// <summary>The two triggers <see cref="CreateSql"/> creates, by table. The service checks the catalog against them and expects both to be <c>ENABLE ALWAYS</c>.</summary>
    public static readonly IReadOnlyList<(string Table, string Trigger)> OwnerOnlyTriggers = new[]
    {
        ("legacy_secret_pin_candidate", "trg_legacy_secret_pin_candidate_owner_only_row"),
        ("legacy_secret_pin_candidate", "trg_legacy_secret_pin_candidate_owner_only_truncate"),
    };
}
