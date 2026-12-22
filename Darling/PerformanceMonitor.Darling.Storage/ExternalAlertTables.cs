/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Tables for alerts another service raises through Darling's channels, routes and mute rules (V180, #5654). The mute column is
/// <c>external_source</c>: Lite's history view already has <c>source</c>. A source is looked up by <c>session_user</c>, so none can claim
/// another's name. Firing state keeps the fire's server id, key and name, so a clear closes it after a rename or removal. Removing a source
/// cascades its queue and state, not its history.
/// <para>Only the store owner and one provisioned function write these. Default privileges would give <c>admin</c> writes, so
/// <see cref="CreateSql"/> ends by revoking them from PUBLIC, <c>admin</c>, <c>viewer</c> and <c>mcp</c> (literal SQL: the ladder holds no
/// dynamic SQL). SELECT stays for viewers. The provisioning batch, run every start, grants each source its one EXECUTE and re-asserts the
/// revokes, reaching older stores.</para>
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
