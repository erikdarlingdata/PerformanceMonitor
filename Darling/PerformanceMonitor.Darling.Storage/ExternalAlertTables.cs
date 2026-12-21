/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The store's tables for alerts another service raises through Darling's channels, routes and mute rules (V180, #5654), and the
/// column that lets a mute rule name such a source. Only the text lives here, and the V180 rung embeds it.
///
/// <para>Three tables, written by the store owner and the one function in the provisioning batch. <c>config.external_alert_source</c>
/// maps a login role to a source name (the function looks the caller up by <c>session_user</c>, so no source can claim another's
/// name). <c>config.external_alert_pending</c> is the queue the function appends to and the service drains on its 15 s pass.
/// <c>config.external_alert_state</c> remembers which keys are firing so a clear pairs with its fire. It is keyed on the trimmed,
/// lower-cased submitted server name (<c>server_label</c>) and keeps the server id, key and display name the fire was sent under, so
/// the clear closes that incident even if the server was registered, renamed or removed in between. The mute rule's column is
/// <c>external_source</c>, not <c>source</c>: Lite's alert history view already has a <c>source</c> column meaning live or archive.</para>
///
/// <para>Write privileges are revoked where the tables are made. The <c>config</c> schema's default privileges would give the
/// <c>admin</c> role INSERT, UPDATE and DELETE on new tables, and on a store provisioned with <c>tools/provision-roles.sql</c> those
/// defaults exist before the rung runs. The last statement of <see cref="CreateSql"/> revokes every write privilege from PUBLIC and the
/// <c>admin</c>, <c>viewer</c> and <c>mcp</c> roles when they exist (literal statements, because the ladder holds no dynamic SQL).
/// SELECT stays for the viewer roles. Granting a source role its one EXECUTE and re-asserting the revokes belong to the provisioning
/// batch that runs on every start, so they also reach a store provisioned before this rung.</para>
///
/// <para>The foreign keys cascade, so removing a source removes its queue and firing state. Its history stays in
/// <c>config.config_alert_log</c>, which has no foreign key to the registry.</para>
/// </summary>
public static class ExternalAlertTables
{
    /// <summary>The store schema version of the rung that creates the tables (V180). A store below it has none of them.</summary>
    public const int RungVersion = 180;

    /// <summary>
    /// The three tables, their two indexes and the mute-rule column, as the V180 rung runs them. Every statement is guarded
    /// (<c>IF NOT EXISTS</c>). The rung embeds this text, so once V180 has shipped, editing it edits a shipped rung: add a new rung.
    /// </summary>
    public const string CreateSql = @"
CREATE TABLE IF NOT EXISTS config.external_alert_source
(
    source_id integer GENERATED ALWAYS AS IDENTITY,
    source_name text NOT NULL,
    role_name text NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    max_per_minute integer NOT NULL DEFAULT 60,
    max_pending integer NOT NULL DEFAULT 500,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_external_alert_source PRIMARY KEY (source_id),
    CONSTRAINT uq_external_alert_source_name UNIQUE (source_name),
    CONSTRAINT uq_external_alert_source_role UNIQUE (role_name),
    CONSTRAINT ck_external_alert_source_name CHECK (source_name ~ '^[a-z][a-z0-9_]{1,30}$')
);

CREATE TABLE IF NOT EXISTS config.external_alert_pending
(
    pending_id bigint GENERATED ALWAYS AS IDENTITY,
    source_id integer NOT NULL,
    kind text NOT NULL,
    alert_key text NOT NULL,
    severity text NOT NULL,
    title text,
    detail text,
    server_name text,
    value double precision,
    submitted_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    status text NOT NULL DEFAULT 'pending',
    claimed_at timestamptz,
    service_instance text,
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz,
    reason text,
    completed_at timestamptz,
    CONSTRAINT pk_external_alert_pending PRIMARY KEY (pending_id),
    CONSTRAINT fk_external_alert_pending_source FOREIGN KEY (source_id)
        REFERENCES config.external_alert_source (source_id) ON DELETE CASCADE,
    CONSTRAINT ck_external_alert_pending_kind CHECK (kind IN ('fire', 'clear')),
    CONSTRAINT ck_external_alert_pending_severity CHECK (severity IN ('warning', 'critical')),
    CONSTRAINT ck_external_alert_pending_status CHECK (status IN
        ('pending', 'claimed', 'delivered', 'muted', 'no_channel', 'failed', 'expired', 'interrupted', 'ignored'))
);

CREATE INDEX IF NOT EXISTS ix_external_alert_pending_status ON config.external_alert_pending (status, pending_id);

CREATE INDEX IF NOT EXISTS ix_external_alert_pending_source ON config.external_alert_pending (source_id, submitted_at);

CREATE TABLE IF NOT EXISTS config.external_alert_state
(
    source_id integer NOT NULL,
    alert_key text NOT NULL,
    server_label text NOT NULL DEFAULT '',
    server_id integer NOT NULL DEFAULT 0,
    server_key text NOT NULL DEFAULT '',
    server_name text NOT NULL DEFAULT '',
    firing boolean NOT NULL DEFAULT false,
    fired_severity text,
    last_fired_at timestamptz,
    CONSTRAINT pk_external_alert_state PRIMARY KEY (source_id, alert_key, server_label),
    CONSTRAINT fk_external_alert_state_source FOREIGN KEY (source_id)
        REFERENCES config.external_alert_source (source_id) ON DELETE CASCADE
);

ALTER TABLE config.config_mute_rules ADD COLUMN IF NOT EXISTS external_source text;

DO $do$
BEGIN
   REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.external_alert_source, config.external_alert_pending, config.external_alert_state FROM PUBLIC;
   IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'admin') THEN
      REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.external_alert_source, config.external_alert_pending, config.external_alert_state FROM admin;
   END IF;
   IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'viewer') THEN
      REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.external_alert_source, config.external_alert_pending, config.external_alert_state FROM viewer;
   END IF;
   IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'mcp') THEN
      REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER ON config.external_alert_source, config.external_alert_pending, config.external_alert_state FROM mcp;
   END IF;
END $do$;
";
}
