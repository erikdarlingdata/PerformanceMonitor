/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingManagedRoles
{
    /// <summary>The journal rows only the store owner writes (#6003). <c>mcp</c> and <c>admin</c> hold INSERT on
    /// <c>config.investigation_journal</c>, so this <c>BEFORE INSERT</c> trigger refuses a non-owner's owner event
    /// (except the one <c>opened</c> row of a practice request, #5918) or a once key outside
    /// <see cref="JournalWriterOnceKeyPrefixes"/>. A future date is clamped to the store clock, or it would move long-poll
    /// cursors past real events. The owner is exempt. The same text is in <c>tools/provision-roles.sql</c>.</summary>
    internal static string BuildJournalEventRulesSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.investigation_journal_owner_rows()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $rules$
DECLARE
   v_practice boolean := false;
BEGIN
   IF pg_has_role(current_user, (SELECT c.relowner FROM pg_catalog.pg_class AS c WHERE c.oid = TG_RELID), 'USAGE') THEN
      RETURN NEW;
   END IF;

   IF NEW.event IN ({JournalOwnerEventList}) THEN
      IF NEW.event = 'opened'
         AND EXISTS (SELECT 1 FROM {config}.investigation_requests AS r
                     WHERE r.request_id = NEW.request_id AND r.practice_of IS NOT NULL
                       AND NEW.reason = 'practice of ' || r.practice_of::text)
         AND NOT EXISTS (SELECT 1 FROM {config}.investigation_journal AS j
                         WHERE j.request_id = NEW.request_id AND j.event = 'opened') THEN
         v_practice := true;
      ELSE
         RAISE EXCEPTION 'Only the Darling service journals the request event %.', NEW.event USING ERRCODE = '42501';
      END IF;
   END IF;

   IF NEW.once_key IS NOT NULL AND split_part(NEW.once_key, ':', 1) NOT IN ({JournalWriterOnceKeyList}) THEN
      RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'Only the Darling service writes the once keys of request events and their delivery marks.';
   END IF;

   IF v_practice THEN
      NEW.once_key := 'practice_opened:' || NEW.request_id::text;
   END IF;

   IF NEW.event_time > now() THEN
      NEW.event_time := now();
   END IF;

   RETURN NEW;
END;
$rules$;
REVOKE ALL ON FUNCTION {config}.investigation_journal_owner_rows() FROM PUBLIC;
CREATE OR REPLACE TRIGGER trg_investigation_journal_owner_rows
   BEFORE INSERT ON {config}.investigation_journal
   FOR EACH ROW EXECUTE FUNCTION {config}.investigation_journal_owner_rows();";

    /// <summary>
    /// The columns of <c>config.investigation_journal</c> that <c>mcp</c> and <c>admin</c> may set on an insert. Not <c>journal_id</c> (a role
    /// that set it could exhaust the sequence range and fail every service insert) and not <c>event_id</c> (the unique webhook id).
    /// </summary>
    internal const string JournalWriterColumns = "event_time, request_id, route_id, server_id, event, actor, reason, detail, once_key";

    private static string JournalWriterOnceKeyList => string.Join(", ", JournalWriterOnceKeyPrefixes.Select(k => "'" + k + "'"));

    /// <summary>
    /// The alert links of a request (<c>config.investigation_request_alerts</c>) say which alerts it waits on. Only the service writes them,
    /// but for the Viewer's practice request copy (#5918), for which <c>admin</c> holds INSERT. A link to a live request would keep it from
    /// ever resolving, so it is refused for any role but the owner. The same text is in <c>tools/provision-roles.sql</c>.
    /// </summary>
    internal static string BuildRequestAlertLinkRulesSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.investigation_request_alerts_owner_rows()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $rules$
BEGIN
   IF pg_has_role(current_user, (SELECT c.relowner FROM pg_catalog.pg_class AS c WHERE c.oid = TG_RELID), 'USAGE') THEN
      RETURN NEW;
   END IF;

   IF NOT EXISTS (SELECT 1 FROM {config}.investigation_requests AS r
                  WHERE r.request_id = NEW.request_id AND r.practice_of IS NOT NULL) THEN
      RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'Only the Darling service links an alert to a request, and only a practice request takes a link from anyone else.';
   END IF;

   RETURN NEW;
END;
$rules$;
REVOKE ALL ON FUNCTION {config}.investigation_request_alerts_owner_rows() FROM PUBLIC;
CREATE OR REPLACE TRIGGER trg_investigation_request_alerts_owner_rows
   BEFORE INSERT ON {config}.investigation_request_alerts
   FOR EACH ROW EXECUTE FUNCTION {config}.investigation_request_alerts_owner_rows();";

    /// <summary>The journal events only the owner writes (<see cref="BuildJournalEventRulesSql"/>), as a SQL list. The service journals each on
    /// the owner connection, so no other login can forge it. <see cref="InvestigationRequestStore.AskerJournalEvent"/> is here because the
    /// approver check reads askers from it, and <see cref="InvestigationEvents.ChangeWindowClosed"/> (#9485) is audit only, so not in
    /// <see cref="InvestigationEvents.Kinds"/>.</summary>
    internal static string JournalOwnerEventList => string.Join(", ",
        InvestigationEvents.Kinds.Append(InvestigationEvents.Delivered).Append(InvestigationEvents.FallbackSent).Append(ServerActionSwitches.JournalEvent)
            .Concat(AgentActionEvents.OwnerOnly)
            .Concat(PersonEvents.OwnerOnly)
            .Concat(PersonalTokenEvents.OwnerOnly)
            .Concat(ProposalEvents.OwnerOnly)
            .Append(InvestigationRequestStore.ProposalNoticeSent)
            .Append(InvestigationRequestStore.SlackThreadPosted)
            .Append(InvestigationRequestStore.SlackPressed)
            .Append(InvestigationRequestStore.AskerJournalEvent)
            .Append(InvestigationRequestStore.AgentMessage)
            .Append(InvestigationEvents.ChangeWindowClosed)
            .Select(k => "'" + k + "'"));

    /// <summary>
    /// The store's password rules for every role but the owner: a <c>BEFORE INSERT OR UPDATE</c> trigger on <c>config_monitored_servers</c>
    /// and its function. It refuses a password starting with <c>env:</c> or <c>file:</c> (<see cref="DarlingSecretSource.IsReference"/>), an
    /// update that changes how the row connects while keeping a stored password, and (<c>PW003</c>) one on a row holding a remediation login.
    /// The owner is exempt, and no existing row is touched. The same text is in <c>tools/provision-roles.sql</c>.
    /// </summary>
    internal static string BuildServerPasswordRulesSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.monitored_server_password_rules()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $rules$
DECLARE
   v_reference_main boolean;
   v_reference_remediation boolean;
   v_reference_hypothetical boolean;
   v_reference_pgbouncer boolean;
   v_held boolean;
   v_moved boolean;
BEGIN
   -- The store owner (the role that owns the table, and a superuser) writes what it writes: the service, the
   -- --add-server verb, the configuration-file seed, and the body of edit_monitored_server, which runs as the
   -- function's owner. Every other role is held to the two rules below.
   IF pg_has_role(current_user, (SELECT c.relowner FROM pg_catalog.pg_class AS c WHERE c.oid = TG_RELID), 'USAGE') THEN
      RETURN NEW;
   END IF;

   v_reference_main := COALESCE(left(NEW.encrypted_password, 4) = 'env:' OR left(NEW.encrypted_password, 5) = 'file:', false);
   v_reference_remediation := COALESCE(left(NEW.remediation_encrypted_password, 4) = 'env:' OR left(NEW.remediation_encrypted_password, 5) = 'file:', false);
   -- #6170: the hypothetical-index login's password column is held to the same rule as the remediation one.
   -- It is read through to_jsonb, not by name, so this function also runs on a store below V203 that does not have the columns
   -- yet (a script run before the service migrated it): the value is then NULL and these checks do nothing.
   v_reference_hypothetical := COALESCE(left((to_jsonb(NEW) ->> 'hypothetical_index_encrypted_password'), 4) = 'env:' OR left((to_jsonb(NEW) ->> 'hypothetical_index_encrypted_password'), 5) = 'file:', false);

   -- #12844: the PgBouncer password, read through to_jsonb for the same reason.
   v_reference_pgbouncer := COALESCE(left((to_jsonb(NEW) ->> 'pgbouncer_encrypted_password'), 4) = 'env:' OR left((to_jsonb(NEW) ->> 'pgbouncer_encrypted_password'), 5) = 'file:', false);

   IF TG_OP = 'INSERT' THEN
      -- A new row never holds a reference. The one pass: an upsert's proposed row for a server whose stored value is
      -- already that exact reference (the row is locked, so it cannot go away before the write), which then meets the
      -- UPDATE rules below. A role that cannot read or lock the row (viewer, mcp) gets the refusal.
      IF v_reference_main OR v_reference_remediation OR v_reference_hypothetical OR v_reference_pgbouncer THEN
         v_held := false;
         BEGIN
            PERFORM 1
            FROM {config}.config_monitored_servers AS s
            WHERE s.server_id = NEW.server_id
              AND (NOT v_reference_main OR s.encrypted_password = NEW.encrypted_password)
              AND (NOT v_reference_remediation OR s.remediation_encrypted_password = NEW.remediation_encrypted_password)
              AND (NOT v_reference_hypothetical OR (to_jsonb(s) ->> 'hypothetical_index_encrypted_password') = (to_jsonb(NEW) ->> 'hypothetical_index_encrypted_password'))
              AND (NOT v_reference_pgbouncer OR (to_jsonb(s) ->> 'pgbouncer_encrypted_password') = (to_jsonb(NEW) ->> 'pgbouncer_encrypted_password'))
            FOR UPDATE OF s;
            v_held := FOUND;
         EXCEPTION WHEN insufficient_privilege THEN
            v_held := false;
         END;

         IF NOT v_held THEN
            RAISE EXCEPTION '%', 'Enter the password itself. References (env: or file:) can only be set in the configuration file.' USING ERRCODE = 'PW001';
         END IF;
      END IF;

      RETURN NEW;
   END IF;

   -- An update never sets a reference.
   IF (v_reference_main AND NEW.encrypted_password IS DISTINCT FROM OLD.encrypted_password)
      OR (v_reference_remediation AND NEW.remediation_encrypted_password IS DISTINCT FROM OLD.remediation_encrypted_password)
      OR (v_reference_hypothetical AND (to_jsonb(NEW) ->> 'hypothetical_index_encrypted_password') IS DISTINCT FROM (to_jsonb(OLD) ->> 'hypothetical_index_encrypted_password'))
      OR (v_reference_pgbouncer AND (to_jsonb(NEW) ->> 'pgbouncer_encrypted_password') IS DISTINCT FROM (to_jsonb(OLD) ->> 'pgbouncer_encrypted_password')) THEN
      RAISE EXCEPTION '%', 'Enter the password itself. References (env: or file:) can only be set in the configuration file.' USING ERRCODE = 'PW001';
   END IF;

   -- An update that changes how the row connects (the set edit_monitored_server counts, plus the engine) never keeps
   -- a stored secret that is still there: the main password is typed again with the change, and a remediation
   -- password is changed on the service host.
   v_moved := NEW.host IS DISTINCT FROM OLD.host
      OR NEW.port IS DISTINCT FROM OLD.port
      OR NEW.engine IS DISTINCT FROM OLD.engine
      OR NEW.database IS DISTINCT FROM OLD.database
      OR NEW.read_only_intent IS DISTINCT FROM OLD.read_only_intent
      OR lower(NEW.auth) IS DISTINCT FROM lower(OLD.auth)
      OR NEW.username IS DISTINCT FROM OLD.username
      OR lower(NEW.encrypt_mode) IS DISTINCT FROM lower(OLD.encrypt_mode)
      OR NEW.trust_server_certificate IS DISTINCT FROM OLD.trust_server_certificate
      OR NEW.multi_subnet_failover IS DISTINCT FROM OLD.multi_subnet_failover
      -- The Query Store replica (#6254) is a host the stored password would be sent to. Read through to_jsonb, blank as none, so this
      -- function also runs on a store below V213 that does not have the column yet.
      OR COALESCE(NULLIF(btrim(to_jsonb(NEW) ->> 'query_store_replica'), ''), '') IS DISTINCT FROM COALESCE(NULLIF(btrim(to_jsonb(OLD) ->> 'query_store_replica'), ''), '');

   -- A remediation secret that is kept goes with the login name it was stored for: that name is as much a part of how
   -- the row is reached as the host is, so it is not changed here either. Not part of v_moved, so it never raises PW002.
   -- The hypothetical-index login's secret (#6170) goes with its login name in the same way.
   IF (COALESCE(OLD.remediation_encrypted_password, '') <> ''
       AND NEW.remediation_encrypted_password IS NOT DISTINCT FROM OLD.remediation_encrypted_password
       AND (v_moved OR NEW.remediation_username IS DISTINCT FROM OLD.remediation_username))
      OR (COALESCE((to_jsonb(OLD) ->> 'hypothetical_index_encrypted_password'), '') <> ''
       AND (to_jsonb(NEW) ->> 'hypothetical_index_encrypted_password') IS NOT DISTINCT FROM (to_jsonb(OLD) ->> 'hypothetical_index_encrypted_password')
       AND (v_moved OR (to_jsonb(NEW) ->> 'hypothetical_index_username') IS DISTINCT FROM (to_jsonb(OLD) ->> 'hypothetical_index_username'))) THEN
      RAISE EXCEPTION '%', 'This server has a remediation, hypothetical-index or PgBouncer login stored. Change how it is reached on the service host, in the configuration file or with --add-server.' USING ERRCODE = 'PW003';
   END IF;

   -- A kept PgBouncer password (#12844) goes only where it was saved for: the addresses, the login, the TLS mode (the entry's
   -- when PgBouncer's is blank) and the certificate trust. The main host is not one of them.
   IF COALESCE((to_jsonb(OLD) ->> 'pgbouncer_encrypted_password'), '') <> ''
      AND (to_jsonb(NEW) ->> 'pgbouncer_encrypted_password') IS NOT DISTINCT FROM (to_jsonb(OLD) ->> 'pgbouncer_encrypted_password')
      AND ((to_jsonb(NEW) ->> 'pgbouncer_addresses') IS DISTINCT FROM (to_jsonb(OLD) ->> 'pgbouncer_addresses')
        OR (to_jsonb(NEW) ->> 'pgbouncer_username') IS DISTINCT FROM (to_jsonb(OLD) ->> 'pgbouncer_username')
        OR lower(to_jsonb(NEW) ->> 'pgbouncer_encrypt_mode') IS DISTINCT FROM lower(to_jsonb(OLD) ->> 'pgbouncer_encrypt_mode')
        OR (COALESCE(btrim(to_jsonb(NEW) ->> 'pgbouncer_encrypt_mode'), '') = '' AND lower(NEW.encrypt_mode) IS DISTINCT FROM lower(OLD.encrypt_mode))
        OR NEW.trust_server_certificate IS DISTINCT FROM OLD.trust_server_certificate) THEN
      RAISE EXCEPTION '%', 'This server has a remediation, hypothetical-index or PgBouncer login stored. Change how it is reached on the service host, in the configuration file or with --add-server.' USING ERRCODE = 'PW003';
   END IF;

   IF v_moved
      AND COALESCE(OLD.encrypted_password, '') <> ''
      AND NEW.encrypted_password IS NOT DISTINCT FROM OLD.encrypted_password THEN
      RAISE EXCEPTION '%', 'Changing the host, port or any other connection setting of this server needs its password sent with the change, because a saved password is only ever sent to the server it was saved for. Send the password together with the new settings.' USING ERRCODE = 'PW002';
   END IF;

   -- A new AWS role (#5452) never inherits an external ID stored for the old one, unseen: the update names the ID
   -- again, or clears it. The owner is not held to this; edit_monitored_server answers it first.
   IF NEW.aws_role_arn IS NOT NULL
      AND NEW.aws_role_arn IS DISTINCT FROM OLD.aws_role_arn
      AND OLD.aws_external_id IS NOT NULL
      AND NEW.aws_external_id IS NOT DISTINCT FROM OLD.aws_external_id THEN
      RAISE EXCEPTION '%', 'Changing the AWS role needs the external ID with it: send the external ID again, or clear it.' USING ERRCODE = 'PW004';
   END IF;

   RETURN NEW;
END;
$rules$;
REVOKE ALL ON FUNCTION {config}.monitored_server_password_rules() FROM PUBLIC;
CREATE OR REPLACE TRIGGER trg_monitored_server_password_rules
   BEFORE INSERT OR UPDATE ON {config}.config_monitored_servers
   FOR EACH ROW EXECUTE FUNCTION {config}.monitored_server_password_rules();";

    /// <summary>Runs <see cref="BuildServerPasswordRulesSql"/> on every start, since a self-managed store otherwise gets
    /// the rules only from <c>tools/provision-roles.sql</c>. Never fails the start: if it may not create them, one warning
    /// names that script. Rules in place are left with no table lock. Runs under the provisioning advisory lock (#5560).
    /// The <c>edit_monitored_server</c> overloads (#6170) and the journal function (#6569) are replaced the same way.
    /// Returns whether the rules are in place.</summary>
    public static async Task<bool> EnsureServerPasswordRulesAsync(
        NpgsqlDataSource dataSource, ILogger logger, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);

        try
        {
            await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.RoleProvisioning, cancellationToken);

            /* #5560: the check and the CREATE OR REPLACE run under the provisioning lock, like the provisioning batch.
               Two services on one self-managed store would otherwise both find the function stale and both replace
               the same pg_proc row at once, and the second would fail "tuple concurrently updated". The check runs
               inside the lock, so the one that waited finds the function the other wrote and runs nothing. */
            var alreadyInPlace = false;
            await ExecuteSerializedAsync(connection, async (transaction, token) =>
            {
                alreadyInPlace = await ServerPasswordRulesAreInPlaceAsync(connection, transaction, token);
                /* #6170: the edit function is part of the same rules (it answers the host change before the trigger is reached),
                   and a store whose script was not re-run keeps the version that knows only the remediation column. */
                alreadyInPlace &= await EditMonitoredServerFunctionsAreCurrentAsync(connection, transaction, token);
                /* #6569: the journal's owner-only event list is part of the same start check. A store upgraded by replacing the binaries
                   keeps the older function, which still accepts action_called, action_done and action_failed from mcp and admin. */
                var journal = await JournalEventRulesAreInPlaceAsync(connection, transaction, token);
                alreadyInPlace &= journal is not false;
                return alreadyInPlace
                    ? null
                    : new NpgsqlCommand(BuildServerPasswordRulesSql("config") + BuildEditMonitoredServerFunctionsSql("config") + (journal is null ? "" : BuildJournalEventRulesSql("config")), connection, transaction)
                    {
                        CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds,
                    };
            }, logger, cancellationToken);

            logger.LogInformation(
                alreadyInPlace
                    ? "The store's password and journal rules are already in place"
                    : "The store's password and journal rules are in place");
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(
                "Could not create the store's password or journal rules ({Message}). Run " + ProvisionRolesScriptPath + " against the store as the role that owns its tables.",
                ex.Message);
            return false;
        }
    }

    /// <summary>
    /// Whether the trigger is on <c>config_monitored_servers</c>, enabled, row-level BEFORE INSERT OR UPDATE, and its function has the text
    /// <see cref="BuildServerPasswordRulesSql"/> builds (full-line comments and spacing aside) and the pinned search path. A failed read
    /// answers false, so the caller creates them.
    /// </summary>
    internal static async Task<bool> ServerPasswordRulesAreInPlaceAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        try
        {
            await TakeReadSavepointAsync(transaction, cancellationToken);
            await using var read = new NpgsqlCommand(@"
SELECT p.prosrc, p.proconfig
FROM pg_catalog.pg_trigger AS t
JOIN pg_catalog.pg_proc AS p ON p.oid = t.tgfoid
WHERE t.tgrelid = 'config.config_monitored_servers'::regclass
  AND t.tgname = 'trg_monitored_server_password_rules'
  AND t.tgenabled = 'O'
  AND t.tgtype = 23
  AND p.proname = 'monitored_server_password_rules'
  AND p.pronamespace = 'config'::regnamespace", connection, transaction)
            {
                CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds,
            };
            await using var reader = await read.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return false;
            }

            var stored = reader.GetString(0);
            var settings = reader.IsDBNull(1) ? Array.Empty<string>() : reader.GetFieldValue<string[]>(1);
            if (settings.Length != 1 || !string.Equals(settings[0], "search_path=pg_catalog, pg_temp", StringComparison.Ordinal))
            {
                return false;
            }

            var built = BuildServerPasswordRulesSql("config");
            const string quote = "$rules$";
            var open = built.IndexOf(quote, StringComparison.Ordinal);
            var close = built.IndexOf(quote, open + quote.Length, StringComparison.Ordinal);
            if (open < 0 || close < 0)
            {
                return false;
            }

            return string.Equals(
                NormalizeRulesText(stored),
                NormalizeRulesText(built.Substring(open + quote.Length, close - open - quote.Length)),
                StringComparison.Ordinal);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await RecoverFromReadAsync(transaction);
            return false;
        }
    }

    /// <summary>
    /// Whether the journal's owner-row trigger (<see cref="BuildJournalEventRulesSql"/>) is on <c>config.investigation_journal</c>, enabled,
    /// row-level BEFORE INSERT, and its function has the text this build writes (full-line comments and spacing aside) and the pinned search
    /// path (#6569). A store below V191 answers null: there is nothing to replace until the service migrates it. A failed read answers false.
    /// </summary>
    internal static async Task<bool?> JournalEventRulesAreInPlaceAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        try
        {
            await TakeReadSavepointAsync(transaction, cancellationToken);
            await using (var applicable = new NpgsqlCommand(@"
SELECT pg_catalog.to_regclass('config.investigation_journal') IS NOT NULL
   AND pg_catalog.to_regclass('config.investigation_request_alerts') IS NOT NULL
   AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
               WHERE attrelid = pg_catalog.to_regclass('config.investigation_requests')
                 AND attname = 'practice_of' AND NOT attisdropped)", connection, transaction)
            {
                CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds,
            })
            {
                if (!(bool)(await applicable.ExecuteScalarAsync(cancellationToken) ?? false))
                {
                    return null;
                }
            }

            await using var read = new NpgsqlCommand(@"
SELECT p.prosrc, p.proconfig
FROM pg_catalog.pg_trigger AS t
JOIN pg_catalog.pg_proc AS p ON p.oid = t.tgfoid
WHERE t.tgrelid = 'config.investigation_journal'::regclass
  AND t.tgname = 'trg_investigation_journal_owner_rows'
  AND t.tgenabled = 'O'
  AND t.tgtype = 7
  AND p.proname = 'investigation_journal_owner_rows'
  AND p.pronamespace = 'config'::regnamespace", connection, transaction)
            {
                CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds,
            };
            await using var reader = await read.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return false;
            }

            var stored = reader.GetString(0);
            var settings = reader.IsDBNull(1) ? Array.Empty<string>() : reader.GetFieldValue<string[]>(1);
            if (settings.Length != 1 || !string.Equals(settings[0], "search_path=pg_catalog, pg_temp", StringComparison.Ordinal))
            {
                return false;
            }

            var built = BuildJournalEventRulesSql("config");
            const string quote = "$rules$";
            var open = built.IndexOf(quote, StringComparison.Ordinal);
            var close = built.IndexOf(quote, open + quote.Length, StringComparison.Ordinal);
            if (open < 0 || close < 0)
            {
                return false;
            }

            return string.Equals(
                NormalizeRulesText(stored),
                NormalizeRulesText(built.Substring(open + quote.Length, close - open - quote.Length)),
                StringComparison.Ordinal);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await RecoverFromReadAsync(transaction);
            return false;
        }
    }

    /// <summary>The argument list of <c>config.set_monitored_server_azure_resource_id</c> (#12299).</summary>
    internal const string SetAzureResourceIdSignature = "integer, text";

    /// <summary>
    /// <c>config.set_monitored_server_azure_resource_id</c> (#12299): sets or clears one server's Azure resource id, called after
    /// <c>edit_monitored_server</c> in the transaction that holds the row. <c>SECURITY DEFINER</c>, and the caller adds the <c>GRANT EXECUTE</c>.
    /// It answers <c>saved</c> or <c>invalid_value</c> and never lets the table's CHECK error out, whose DETAIL carries the whole row to a login
    /// with no SELECT on some columns (#12315). The rules are <c>AzureResourceSettings</c>'s, applied before the call.
    /// </summary>
    internal static string BuildSetAzureResourceIdFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.set_monitored_server_azure_resource_id(
   p_server_id integer,
   p_azure_resource_id text)
RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
BEGIN
   UPDATE {config}.config_monitored_servers AS s
      SET azure_resource_id = NULLIF(btrim(p_azure_resource_id), '')
    WHERE s.server_id = p_server_id;
   RETURN 'saved';
EXCEPTION WHEN integrity_constraint_violation THEN
   -- The table's own error text is not passed on: its DETAIL names the whole row, built with the owner's rights (#12315).
   RETURN 'invalid_value';
END;
$fn$;
REVOKE ALL ON FUNCTION {config}.set_monitored_server_azure_resource_id({SetAzureResourceIdSignature}) FROM PUBLIC;";

    /// <summary>The argument list of <c>config.set_monitored_server_google_resource_name</c> (#13213).</summary>
    internal const string SetGoogleResourceNameSignature = "integer, text";

    /// <summary>
    /// <c>config.set_monitored_server_google_resource_name</c> (#13213): sets or clears one server's Google resource name, with the shape and
    /// answers of the Azure resource id function. The rules are <c>GoogleResourceSettings</c>'s, applied before the call.
    /// </summary>
    internal static string BuildSetGoogleResourceNameFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.set_monitored_server_google_resource_name(
   p_server_id integer,
   p_google_resource_name text)
RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
BEGIN
   UPDATE {config}.config_monitored_servers AS s
      SET google_resource_name = NULLIF(btrim(p_google_resource_name), '')
    WHERE s.server_id = p_server_id;
   RETURN 'saved';
EXCEPTION WHEN integrity_constraint_violation THEN
   -- The table's own error text is not passed on: its DETAIL names the whole row, built with the owner's rights (#12315).
   RETURN 'invalid_value';
END;
$fn$;
REVOKE ALL ON FUNCTION {config}.set_monitored_server_google_resource_name({SetGoogleResourceNameSignature}) FROM PUBLIC;";

    /// <summary>The argument list of <c>config.set_monitored_server_patroni_urls</c> (#12875).</summary>
    internal const string SetPatroniUrlsSignature = "integer, text";

    /// <summary>
    /// <c>config.set_monitored_server_patroni_urls</c> (#12875): sets or clears one server's Patroni addresses, with the shape and
    /// answers of the Azure resource id function. The rules are <c>PatroniUrlsSetting</c>'s, applied before the call.
    /// </summary>
    internal static string BuildSetPatroniUrlsFunctionSql(string config) => $@"
CREATE OR REPLACE FUNCTION {config}.set_monitored_server_patroni_urls(
   p_server_id integer,
   p_patroni_urls text)
RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $fn$
BEGIN
   UPDATE {config}.config_monitored_servers AS s
      SET patroni_urls = NULLIF(btrim(p_patroni_urls), '')
    WHERE s.server_id = p_server_id;
   RETURN 'saved';
EXCEPTION WHEN integrity_constraint_violation THEN
   -- The table's own error text is not passed on: its DETAIL names the whole row, built with the owner's rights (#12315).
   RETURN 'invalid_value';
END;
$fn$;
REVOKE ALL ON FUNCTION {config}.set_monitored_server_patroni_urls({SetPatroniUrlsSignature}) FROM PUBLIC;";

    /// <summary>
    /// All three <c>config.edit_monitored_server</c> overloads (#5240, #5452, #6254), the 18-argument function first, plus the Azure resource id,
    /// Google resource name and Patroni addresses functions. A self-managed store replaces these on every start (<see cref="EnsureServerPasswordRulesAsync"/>) because
    /// <c>CREATE OR REPLACE</c> keeps the script's grants. The same text is in <c>tools/provision-roles.sql</c>.
    /// </summary>
    internal static string BuildEditMonitoredServerFunctionsSql(string config) =>
        BuildEditMonitoredServerFunctionSql(config) + BuildEditMonitoredServerSeventeenWrapperSql(config) + BuildEditMonitoredServerLegacyWrapperSql(config)
        + BuildSetAzureResourceIdFunctionSql(config)
        + BuildSetGoogleResourceNameFunctionSql(config)
        + BuildSetPatroniUrlsFunctionSql(config);

    /// <summary>
    /// Whether the <c>config.edit_monitored_server</c> overloads are the ones this build writes (#6170): body text (full-line comments and
    /// spacing aside) and the pinned search path. A store with neither overload answers true. One overload, an older body or a failed read
    /// answers false, so the caller replaces them.
    /// </summary>
    internal static async Task<bool> EditMonitoredServerFunctionsAreCurrentAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, CancellationToken cancellationToken)
    {
        try
        {
            await TakeReadSavepointAsync(transaction, cancellationToken);
            var present = 0;
            foreach (var (function, signature, builder) in new (string, string, Func<string, string>)[]
            {
                ("edit_monitored_server", EditMonitoredServerSignature, BuildEditMonitoredServerFunctionSql),
                ("edit_monitored_server", EditMonitoredServerSeventeenSignature, BuildEditMonitoredServerSeventeenWrapperSql),
                ("edit_monitored_server", EditMonitoredServerLegacySignature, BuildEditMonitoredServerLegacyWrapperSql),
                ("set_monitored_server_azure_resource_id", SetAzureResourceIdSignature, BuildSetAzureResourceIdFunctionSql),
                ("set_monitored_server_google_resource_name", SetGoogleResourceNameSignature, BuildSetGoogleResourceNameFunctionSql),
                ("set_monitored_server_patroni_urls", SetPatroniUrlsSignature, BuildSetPatroniUrlsFunctionSql),
            })
            {
                await using var read = new NpgsqlCommand(
                    "SELECT p.prosrc, p.proconfig FROM pg_catalog.pg_proc AS p WHERE p.oid = pg_catalog.to_regprocedure(@signature)", connection, transaction)
                {
                    CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds,
                };
                read.Parameters.AddWithValue("signature", "config." + function + "(" + signature + ")");
                await using var reader = await read.ExecuteReaderAsync(cancellationToken);
                if (!await reader.ReadAsync(cancellationToken))
                {
                    continue;
                }

                present++;
                var stored = reader.GetString(0);
                var settings = reader.IsDBNull(1) ? Array.Empty<string>() : reader.GetFieldValue<string[]>(1);
                if (settings.Length != 1 || !string.Equals(settings[0], "search_path=pg_catalog, pg_temp", StringComparison.Ordinal))
                {
                    return false;
                }

                var built = builder("config");
                const string quote = "$fn$";
                var open = built.IndexOf(quote, StringComparison.Ordinal);
                var close = built.IndexOf(quote, open + quote.Length, StringComparison.Ordinal);
                if (open < 0 || close < 0
                    || !string.Equals(
                        NormalizeRulesText(stored),
                        NormalizeRulesText(built.Substring(open + quote.Length, close - open - quote.Length)),
                        StringComparison.Ordinal))
                {
                    return false;
                }
            }

            return present is 0 or 5;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await RecoverFromReadAsync(transaction);
            return false;
        }
    }

    /// <summary>The function text with full-line comments and runs of white space set aside, the comparison the script's
    /// copy of the rules is held to as well.</summary>
    private static string NormalizeRulesText(string sql) =>
        Regex.Replace(Regex.Replace(sql, @"(?m)^\s*--.*$", ""), @"\s+", " ").Trim();

    /// <summary>
    /// Fails closed unless <paramref name="secret"/> is a SCRAM-SHA-256 verifier (#3910). A plain password is refused because the batch is
    /// recorded wherever statement text is (the store log's STATEMENT line, which the viewer role reads).
    /// </summary>
    private static void RequireVerifier(string secret, string parameterName)
    {
        if (!ScramSha256Verifier.IsVerifier(secret))
        {
            throw new ArgumentException(
                "Role secrets must be SCRAM-SHA-256 verifiers (ScramSha256Verifier.Create), never the password: the provisioning batch can be recorded by the store's own log.",
                parameterName);
        }
    }

    /// <summary>
    /// Each managed role's stored secret (<c>pg_authid.rolpassword</c>), keyed by role. A role that does not exist yet is absent. Needs a
    /// superuser. A refused read returns nothing, so every role is re-asserted.
    /// </summary>
    internal static async Task<Dictionary<string, string?>> ReadStoredRoleSecretsAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, ILogger logger, CancellationToken cancellationToken)
    {
        var stored = new Dictionary<string, string?>(StringComparer.Ordinal);
        try
        {
            await TakeReadSavepointAsync(transaction, cancellationToken);
            await using var command = new NpgsqlCommand(
                "SELECT rolname::text, rolpassword FROM pg_catalog.pg_authid WHERE rolname = ANY($1)", connection, transaction) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
            command.Parameters.AddWithValue(new[] { DarlingManagedPostgres.AdminRoleName, DarlingManagedPostgres.ViewerRoleName, DarlingManagedPostgres.WebRoleName, DarlingManagedPostgres.McpRoleName });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                stored[reader.GetString(0)] = reader.IsDBNull(1) ? null : reader.GetString(1);
            }
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.InsufficientPrivilege)
        {
            await RecoverFromReadAsync(transaction);
            logger.LogDebug("Could not read the managed roles' stored verifiers ({Message}); re-asserting every role's password.", ex.Message);
            stored.Clear();
        }

        return stored;
    }

    /// <summary>
    /// Which roles need their password re-asserted (#3910): those whose stored secret is missing, is not a SCRAM-SHA-256 verifier (an MD5
    /// hash from an older store), or does not accept the credential file's password. Pure.
    /// </summary>
    internal static PasswordReassert PlanPasswordReassert(
        IReadOnlyDictionary<string, string?> stored, string adminPassword, string viewerPassword, string mcpPassword, string webPassword)
    {
        ArgumentNullException.ThrowIfNull(stored);

        var reassert = PasswordReassert.None;
        if (!ScramSha256Verifier.Verifies(stored.GetValueOrDefault(DarlingManagedPostgres.AdminRoleName), adminPassword))
        {
            reassert |= PasswordReassert.Admin;
        }

        if (!ScramSha256Verifier.Verifies(stored.GetValueOrDefault(DarlingManagedPostgres.ViewerRoleName), viewerPassword))
        {
            reassert |= PasswordReassert.Viewer;
        }

        if (!ScramSha256Verifier.Verifies(stored.GetValueOrDefault(DarlingManagedPostgres.McpRoleName), mcpPassword))
        {
            reassert |= PasswordReassert.Mcp;
        }

        if (!ScramSha256Verifier.Verifies(stored.GetValueOrDefault(DarlingManagedPostgres.WebRoleName), webPassword))
        {
            reassert |= PasswordReassert.Web;
        }

        return reassert;
    }

    private static string DescribeReassert(PasswordReassert reassert)
    {
        var roles = new List<string>(3);
        if ((reassert & PasswordReassert.Admin) != 0)
        {
            roles.Add(DarlingManagedPostgres.AdminRoleName);
        }

        if ((reassert & PasswordReassert.Viewer) != 0)
        {
            roles.Add(DarlingManagedPostgres.ViewerRoleName);
        }

        if ((reassert & PasswordReassert.Mcp) != 0)
        {
            roles.Add(DarlingManagedPostgres.McpRoleName);
        }

        if ((reassert & PasswordReassert.Web) != 0)
        {
            roles.Add(DarlingManagedPostgres.WebRoleName);
        }

        return string.Join(", ", roles);
    }

}
