/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for session states, from the <c>pg_session_states</c> collector (#2540). The collector stores durations and a horizon age. This tool
/// decides what a long idle-in-transaction session MEANS, gated on <c>peak_horizon_age</c> and not on duration.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgSessionStatesTools
{
    /// <summary>
    /// The duration past which an idle-in-transaction session deserves attention even when it pins nothing. Five minutes: it costs vacuum nothing but
    /// holds a connection and any locks, and looks like a code path that forgot to commit rather than application latency.
    /// </summary>
    internal const long IdleWithoutHorizonAttentionMs = 5 * 60 * 1000;

    /// <summary>
    /// What this session was doing to the database, and the one place the causal claim is made or withheld.
    /// <para><c>peak_horizon_age</c> decides, not the duration. Measured on PostgreSQL 16.15: a READ COMMITTED transaction that only read releases its
    /// snapshot when the statement ends, and an UPDATE matching zero rows never gets a transaction id. Both sit idle in transaction with
    /// <c>backend_xmin</c> and <c>backend_xid</c> NULL, and killing them would not move the horizon.</para>
    /// </summary>
    internal static string HorizonFinding(DarlingPgSessionStatesReader.PgSessionStateRow r)
    {
        /* Redaction first, and it outranks everything: if the state columns were redacted then the inputs
           to every other branch below are NULL, and a finding derived from them would be an artefact of a
           missing GRANT rather than an observation about the database. */
        if (r.StateWasRedacted)
        {
            return "CANNOT SAY - the monitoring login lacks pg_monitor on this target, so PostgreSQL "
                 + "redacted this row. Only pid, application_name, database and user survive - state, "
                 + "state_change, xact_start, query_start, backend_start, wait_event, backend_type, "
                 + "client_addr and query_id all came back NULL and the query text was replaced. "
                 + "backend_xmin and backend_xid are NOT redacted, which is why an xid age can still "
                 + "appear above: the horizon still reads as pinned and nothing here can say by what. "
                 + "Grant pg_monitor to the monitoring role and this becomes answerable.";
        }

        var sustained = DarlingPgSessionStatesReader.IsSustainedHolder(r);

        if (r.HorizonHolderSamples > 0 && sustained)
        {
            /* #8092: the age is the evidence, so the sentence states it beside the sample share. */
            return "PINS THE XMIN HORIZON at a peak age of "
                 + r.PeakHorizonAge.ToString("N0", CultureInfo.InvariantCulture)
                 + " transactions, and did so across most of the samples that saw it "
                 + $"({r.HorizonHolderSamples} of {r.SampleCount}). While this transaction stays open, "
                 + "VACUUM cannot reclaim any row version newer than it on ANY table in the cluster - which "
                 + "is why bloat grows on tables this session never touched, and why autovacuum keeps "
                 + "running and reporting success while reclaiming nothing. Cross-check the same window in "
                 + "get_pg_xmin_horizon: its 'session' row should name this pid. The fix is to make the "
                 + "transaction end, which is an application change, not a database one - terminating the "
                 + "backend releases the horizon immediately but the code path that opened it will do it "
                 + "again.";
        }

        if (r.HorizonHolderSamples > 0 && r.PeakHorizonAge > 0 && DarlingPgSessionStatesReader.HoldsAcrossSamples(r))
        {
            /* #8092: the oldest holder in enough samples to count, but at an age too small to have held
               anything back. Said with the age and the floor so the row explains its own band. It is a short
               writer caught at each sample only when no sample saw its transaction open for long (#13898). */
            var isShort = r.PeakXactDurationMs is >= 0 and < IdleWithoutHorizonAttentionMs;
            var brief = "Was the oldest open transaction on the instance in "
                      + $"{r.HorizonHolderSamples} of {CountText.Plural(r.SampleCount, "sample")}, but its horizon age peaked at "
                      + CountText.Plural(r.PeakHorizonAge, "transaction")
                      + ", under the "
                      + DarlingPgSessionStatesReader.MinSustainedHolderHorizonAge.ToString("N0", CultureInfo.InvariantCulture)
                      + " that makes a hold: at most "
                      + r.PeakHorizonAge.ToString("N0", CultureInfo.InvariantCulture)
                      + (r.PeakHorizonAge == 1 ? " transaction's" : " transactions'")
                      + " row versions waited behind it"
                      + (isShort
                          ? ", which is the shape of a short writer seen at each sample."
                          : r.PeakXactDurationMs >= 0
                              ? $", and a transaction was open for {FormatDuration(r.PeakXactDurationMs)}."
                              : ".")
                      + " The age counts transactions, not rows, and one of them can leave any number of dead rows. When a "
                      + "table of the same database stays past its line in get_pg_autovacuum_health while this holder stays, this "
                      + "holder can be what keeps the rows."
                      + " It becomes a finding if the age climbs.";

            return brief + LongIdleOtherAxis(r,
                ", though its horizon age was small. A forgotten commit is still a forgotten commit.");
        }

        if (r.HorizonHolderSamples > 0 && r.PeakHorizonAge == 0)
        {
            /* #7381: the oldest open transaction on the instance, but at age 0 it held the newest xid or
               snapshot, so no row version waited behind it. On a quiet instance the oldest is simply
               whatever ran. Said plainly so a count like 5 of 5 does not read as a hold. */
            var zero = "Was the oldest open transaction on the instance in "
                     + $"{r.HorizonHolderSamples} of {CountText.Plural(r.SampleCount, "sample")}, but its horizon age never rose "
                     + "above 0: it held the newest xid or snapshot, so no row version waited behind it and "
                     + "VACUUM lost nothing. On a quiet instance the oldest transaction is just whatever ran.";

            /* Same long-idle check as the passing branch below, and for the same reason: a forgotten
               idle-in-transaction writer on a quiet target is age 0 here AND Warning in SessionSeverity,
               so returning only the sentence above put "lost nothing" and a Warning in one JSON row. */
            return zero + LongIdleOtherAxis(r,
                ", though at age 0 it pinned nothing for VACUUM to wait behind. A forgotten commit is "
                + "still a forgotten commit on a quiet instance.");
        }

        if (r.HorizonHolderSamples > 0)
        {
            var passing = "Held the oldest xmin in "
                        + $"{r.HorizonHolderSamples} of {CountText.Plural(r.SampleCount, "sample")} - a passing sighting "
                        + "rather than a sustained hold. Every write transaction is briefly the oldest "
                        + "holder, so the hold ON ITS OWN is normal traffic. It becomes a finding if the "
                        + "share climbs.";

            /* But the hold is not the only thing this row can be. A session that is ALSO idle in
               transaction past the attention floor is a real finding whatever its share of the holds -
               and returning only the sentence above for it was a genuine bug: the severity band said
               Warning while this text said "not a finding", in the same JSON object. The two now agree,
               and the reason they nearly did not is that is_horizon_holder means OLDEST rather than
               HOLDS: several long transactions on one instance take turns being oldest, so none of them
               reaches the sustained threshold and every one of them still needs saying. */
            return passing + LongIdleOtherAxis(r,
                ", and it did pin the horizon while it did so - just not as the oldest holder for most of "
                + "the window. Being the oldest is a property of the INSTANCE, not of this "
                + "session: on a busy one several long transactions take turns.");
        }

        if (r.PeakHorizonAge < 0 && r.IdleInTransactionSamples > 0)
        {
            var note = "Idle in transaction, but pinned NOTHING - it held neither a snapshot "
                     + "(backend_xmin) nor a transaction id (backend_xid) in any sample. This is the "
                     + "ordinary shape of a READ COMMITTED transaction that has only read, or whose write "
                     + "matched no rows: the snapshot is released at the end of each statement. It is "
                     + "costing VACUUM nothing, so killing it will not help bloat or wraparound.";

            return r.PeakIdleInTransactionDurationMs >= IdleWithoutHorizonAttentionMs
                ? note + " It is still worth looking at on its own terms: at "
                       + FormatDuration(r.PeakIdleInTransactionDurationMs) + " idle inside a transaction it is holding a "
                       + "connection and any locks the transaction already took, which is a forgotten "
                       + "commit rather than a vacuum problem."
                : note;
        }

        /* #12643: only a plain VACUUM is stored with a snapshot or xid age and no horizon age. */
        if (r.PeakHorizonAge < 0 && (r.PeakXminAge >= 0 || r.PeakXidAge >= 0))
        {
            return "Pinned nothing - a plain VACUUM, which PostgreSQL leaves out when it works out what cleanup "
                 + "may remove.";
        }

        if (r.PeakHorizonAge < 0)
        {
            return "Pinned nothing - no snapshot and no transaction id in any sample. Held a transaction "
                 + "open, but not one that VACUUM had to wait behind.";
        }

        return "Held a transaction id or snapshot at a peak age of "
             + r.PeakHorizonAge.ToString("N0", CultureInfo.InvariantCulture)
             + " transactions, but was never the OLDEST holder on the instance, so something else was "
             + "setting the horizon. See get_pg_xmin_horizon for what.";
    }

    /// <summary>
    /// The long-idle-in-transaction sentence both holder branches of <see cref="HorizonFinding"/> share, so the text agrees with the Warning arm of
    /// <see cref="SessionSeverity"/>. Empty when the row is not long idle. <paramref name="tail"/> starts with its own punctuation.
    /// </summary>
    private static string LongIdleOtherAxis(DarlingPgSessionStatesReader.PgSessionStateRow r, string tail)
        => r.IdleInTransactionSamples > 0 && r.PeakIdleInTransactionDurationMs >= IdleWithoutHorizonAttentionMs
            ? " It is a finding on the OTHER axis though: at " + FormatDuration(r.PeakIdleInTransactionDurationMs)
              + " idle inside a transaction it is holding a connection and any locks the transaction took"
              + tail
            : "";

    /// <summary>The note's sentence about sessions that were idle in transaction yet pinned nothing, or nothing when there were none.</summary>
    internal static string IdleWithoutHorizonSentence(int count) => count == 0
        ? string.Empty
        : $" {CountText.Plural(count, "session")} here {(count == 1 ? "was" : "were")} idle in transaction and pinned "
          + $"NOTHING - {(count == 1 ? "it" : "they")} held no snapshot and no transaction id, so terminating {(count == 1 ? "it" : "them")} "
          + "would not reclaim a single dead row.";

    /// <summary>The note's sentence about rows PostgreSQL returned with every state column NULL, or nothing when there were none.</summary>
    internal static string RedactedSentence(int count) => count == 0
        ? string.Empty
        : $" {CountText.Plural(count, "row")} {(count == 1 ? "is" : "are")} REDACTED: the monitoring login lacks pg_monitor on this "
          + "target, so PostgreSQL returned the rows with every state column NULL rather "
          + $"than refusing the read. {(count == 1 ? "That row says" : "Those rows say")} nothing about session state and {(count == 1 ? "its" : "their")} "
          + "severity is reported as unknown.";

    /// <summary>
    /// Severity band, server-computed so the browser and the WPF row styles paint the same decision. The words are the house vocabulary (<c>Healthy</c>,
    /// <c>Warning</c>, <c>Critical</c>, <c>Unknown</c>), the only set the shared <c>sev-*</c> CSS defines: another word renders unstyled.
    /// </summary>
    internal static string SessionSeverity(DarlingPgSessionStatesReader.PgSessionStateRow r)
    {
        if (r.StateWasRedacted)
        {
            /* Its own band, above every severity, for the same reason pg_table_bloat_stats gives
               estimate_unavailable one: this row carries no trustworthy state at all, and painting it as
               healthy or as critical would both be inventions. */
            return "Unknown";
        }

        var sustained = DarlingPgSessionStatesReader.IsSustainedHolder(r);

        if (r.HorizonHolderSamples > 0 && sustained)
        {
            return "Critical";
        }

        /* The Warning band is LONG IDLE IN TRANSACTION, and it is deliberately not conditioned on
           whether the session pinned anything. Review suggested adding "&& PeakHorizonAge < 0" here to
           match the viewer; the agreement was real and the direction was wrong. is_horizon_holder means
           OLDEST on the instance rather than HOLDS, so on a busy instance several genuinely long idle
           transactions each take turns being oldest, none of them clears the sustained threshold, and
           that gate would have painted every one of them Healthy - the dangerous direction. The viewer
           and the finding text were changed to agree with THIS instead. */
        if (r.IdleInTransactionSamples > 0 && r.PeakIdleInTransactionDurationMs >= IdleWithoutHorizonAttentionMs)
        {
            return "Warning";
        }

        /* A passing sighting collapses into Healthy rather than getting a band of its own. Every write
           transaction is briefly the oldest xmin holder, so a distinct band there would paint ordinary
           traffic and teach people to ignore the column. The sample counts are on the row for anyone who
           wants to see the difference. */
        return "Healthy";
    }

    /// <summary>#7528: the reader answers -1 for a duration the collector did not measure (an autovacuum worker in state <c>starting</c> has no query
    /// start). The numeric <c>_ms</c> field answers null so -1 is not read as a measurement. <c>peak_horizon_age</c> and the xmin/xid ages keep their
    /// documented -1 (pinned nothing).</summary>
    internal static long? MeasuredMs(long milliseconds) => milliseconds >= 0 ? milliseconds : null;

    internal static string FormatDuration(long milliseconds)
    {
        if (milliseconds < 0)
        {
            return "not measured";
        }

        var span = TimeSpan.FromMilliseconds(milliseconds);
        if (span.TotalMinutes < 1)
        {
            return span.TotalSeconds.ToString("0.#", CultureInfo.InvariantCulture) + "s";
        }

        return span.TotalHours < 1
            ? span.TotalMinutes.ToString("0.#", CultureInfo.InvariantCulture) + "m"
            : span.TotalHours.ToString("0.#", CultureInfo.InvariantCulture) + "h";
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_session_states")]
    [Description("Gets PostgreSQL sessions holding a transaction open: how long, and WHETHER they are pinning the xmin horizon. peak_horizon_age carries that, not duration; -1 means pinned NOTHING, not a small age. THIS IS A SAMPLE at the collection interval - a transaction that opened and closed between samples is invisible; captures_in_window is the denominator, and captures_in_window = 0 means unavailable, not a clean bill. Requires pg_monitor; without it a row's state columns come back NULL (state_was_redacted) rather than refused. last_query_text is the statement text. Window ends at as_of. <<GUIDE>> PostgreSQL sessions holding a transaction open - who is idle in transaction, for how long, and WHETHER THAT SESSION IS ACTUALLY PINNING THE XMIN HORIZON. That last part is the whole point and it is not the same question as the first two: measured on a live instance, an idle-in-transaction session under READ COMMITTED that has only read, or whose UPDATE matched zero rows, holds neither a snapshot nor a transaction id and starves VACUUM of nothing at all. Only a transaction that has written (holding backend_xid) or one under REPEATABLE READ (holding backend_xmin) pins anything. So peak_horizon_age, not the duration, is what supports a causal claim, and a peak_horizon_age of -1 means the session pinned NOTHING rather than something small. Pairs with get_pg_xmin_horizon, which names the CLASS of holder; this names the session. Critical (PINS THE XMIN HORIZON) needs a hold across the samples AND a peak_horizon_age of at least 10,000 transactions: the oldest holder at every sample at an age of 1 or 2 pinned nothing worth a red (a short writer when open under 5 minutes) and reads Healthy, or Warning when it is also long idle in transaction. Rolled up per backend across the window, horizon holders first, then longest transaction. THIS IS A SAMPLE at the collection interval, not an event log - PostgreSQL records nothing about session state unless something asks, so a transaction that opened and closed between samples is invisible; the capture counts are reported so 'nothing found' is distinguishable from 'nobody looked'. No raw query text is stored: pg_stat_activity.query carries literal parameter values, so the normalised query_id and a whitelisted command keyword are stored instead - last_query_text is that statement's normalised text with placeholders (a 400-character preview, last_query_text_truncated says it was cut, full_text: true returns it whole), null until the hourly statement capture reaches the id and always null for query id 0 and a null id; join last_query_id to get_pg_top_queries for its call counts. Requires pg_monitor on the target; without it PostgreSQL silently returns rows with every state column NULL, which the read reports rather than hides. This is what bounds the page - read truncated to know whether the window held more sessions than were returned; it is observed by fetching one row past this cap, never inferred from a full page. offset skips that many sessions (a page start). The page is also held to the 32,768-byte response budget, whole rows only: budget_truncated = true says sessions were left off the end for the budget (truncated is then true as well), budget_note says how many of how many fit, and next_offset is the offset that reads on.")]
    public static Task<string> GetPgSessionStates(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum sessions to return, horizon holders first then longest transaction. Default 25. See the tool's reading guide.")] int limit = 25,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Return each row's full last_query_text instead of a 400-character preview. Default false.")] bool full_text = false,
        ILogger? logger = null,
        [Description("Sessions to skip before the page (a page start). Default 0; use next_offset when truncated is true.")] int offset = 0,
        CancellationToken cancellationToken = default) =>
        GetPgSessionStates(postgres, server_name, hours_back, limit, as_of, full_text, logger, offset, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// get_pg_session_states under an explicit <paramref name="responseByteBudget"/> (#8568): the MCP tool keeps the rows that fit
    /// <see cref="McpResponseBudget.DefaultBytes"/>, the web <c>/api/read</c> mirror passes null and keeps its page.
    /// </summary>
    internal static async Task<string> GetPgSessionStates(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int limit, string? as_of, bool full_text, ILogger? logger,
        int offset, int? responseByteBudget, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;
        if (offset < 0 || offset > DarlingMcpPgServerStateTools.MaxPageOffset)
        {
            return McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be 0-{DarlingMcpPgServerStateTools.MaxPageOffset}.");
        }

        try
        {
            var end = windowEnd;
            var start = end.AddHours(-hours_back);
            /* #3653 (one vocabulary): the page cut is OBSERVED off a limit + 1 fetch through McpHelpers.BoundPage
               (the #3594 dialect), replacing `limit_reached = sessions.Count >= limit` — which read a window of
               exactly `limit` sessions as a cut page. */
            var fetched = await DarlingPgSessionStatesReader.GetPgSessionStatesAsync(
                postgres, resolved.ServerId, start, end, offset + limit + 1, cancellationToken);
            if (offset > 0 && fetched.Count > 0 && fetched.Count <= offset)
            {
                return McpHelpers.Status("empty", $"offset {offset} is past the {CountText.Plural(fetched.Count, "session")} this window holds for {resolved.DisplayName}.");
            }

            var fromOffset = offset > 0 ? fetched.Skip(offset).ToList() : fetched;
            var (rows, truncated) = McpHelpers.BoundPage(fromOffset, limit);

            /* Fetched whether or not there are rows. On a surface where zero rows is the healthy answer, the
               denominator is not an error path - it is what makes a healthy answer believable. */
            var captures = await DarlingPgSessionStatesReader.GetPgSessionStatesCaptureCountsAsync(
                postgres, resolved.ServerId, start, end, cancellationToken);

            if (rows.Count == 0)
            {
                return await EmptyAsync(postgres, resolved.ServerId, resolved.ServerName, resolved.DisplayName, hours_back, captures, start, end, logger, cancellationToken);
            }

            /* #4966: decided after the empty branch, whose not-collected answer carries no notice. */
            var (notice, capturesAfter) = await DarlingMcpWindowNotice.ReadForToolWithKeptStartAsync(
                postgres, "get_pg_session_states", resolved.ServerName, start, end, emptyAnswer: false, logger, cancellationToken);
            if (capturesAfter is DateTime after)
            {
                /* #12933: the collection log outlives the session rows, so the counts beside them cover the kept part. */
                captures = await DarlingPgSessionStatesReader.GetPgSessionStatesCaptureCountsAsync(postgres, resolved.ServerId, after, end, cancellationToken);
            }

            var sessions = rows.Select(r => new
            {
                pid = r.Pid,
                /* The collector's synthetic (backend_start, pid) identity, and the reason a pid alone is not
                   the key: pids are reused, and this id is comparable to the one on get_pg_blocking's rows
                   for the same backend. */
                backend_id = r.BackendId.ToString(CultureInfo.InvariantCulture),
                severity = SessionSeverity(r),
                database = r.DatabaseName,
                username = r.Username,
                application_name = r.ApplicationName,
                client_addr = r.ClientAddr,
                backend_type = r.BackendType,
                last_state = r.LastState,
                last_wait_event_type = r.LastWaitEventType,
                last_wait_event = r.LastWaitEvent,
                /* The leading SQL keyword, whitelisted at collection. Not a truncation of the statement -
                   see the collector for why a substring would be a data-leak vector. */
                last_command_tag = r.LastCommandTag,
                /* Normalised statement identity. Join it to get_pg_top_queries for the text with $1
                   placeholders where the literals were. Text, because a JSON number loses digits above 2^53 (#13180). */
                last_query_id = r.LastQueryId?.ToString(CultureInfo.InvariantCulture),
                /* #7428: the statement behind the id, a preview unless full_text, null until the hourly capture reaches
                   that id (the same rules as get_pg_top_queries), and always null for query id 0 and a null id. */
                last_query_text = DarlingMcpPgStatementTools.StatementTextFor(r.LastQueryText, full_text).Text,
                last_query_text_truncated = DarlingMcpPgStatementTools.StatementTextFor(r.LastQueryText, full_text).Truncated,
                query_id_note = r.LastQueryId is null
                    ? "No query_id. PostgreSQL 13 does not have the column at all; on 14+ it is NULL when "
                    + "compute_query_id is off, and on a redacted row it is NULL with everything else "
                    + "privileged. Check the target's version before reading anything into this."
                    : null,
                peak_xact_duration_ms = MeasuredMs(r.PeakXactDurationMs),
                peak_xact_duration = FormatDuration(r.PeakXactDurationMs),
                peak_state_duration_ms = MeasuredMs(r.PeakStateDurationMs),
                peak_state_duration = FormatDuration(r.PeakStateDurationMs),
                peak_idle_in_transaction_duration_ms = MeasuredMs(r.PeakIdleInTransactionDurationMs),
                peak_idle_in_transaction_duration = r.PeakIdleInTransactionDurationMs < 0 ? null : FormatDuration(r.PeakIdleInTransactionDurationMs),
                peak_query_duration_ms = MeasuredMs(r.PeakQueryDurationMs),
                /* How long the BACKEND has existed, against how long it has held its transaction. The pair
                   separates two different bugs that look identical in the transaction duration alone: a
                   connection created ten minutes ago that has been idle in transaction for all ten is a
                   pool handing out a session nobody finished with, while a three-day-old worker that has
                   held one for ten minutes is a code path that forgot to commit. */
                backend_age_ms = MeasuredMs(r.PeakBackendDurationMs),
                backend_age = FormatDuration(r.PeakBackendDurationMs),
                /* -1 means pinned NOTHING. Not a small age - no age. */
                peak_horizon_age = r.PeakHorizonAge,
                peak_xmin_age = r.PeakXminAge,
                peak_xid_age = r.PeakXidAge,
                pinned_the_horizon = r.PeakHorizonAge >= 0,
                horizon_holder_samples = r.HorizonHolderSamples,
                idle_in_transaction_samples = r.IdleInTransactionSamples,
                sample_count = r.SampleCount,
                first_seen_at = McpHelpers.FormatUtcInstant(r.FirstSeenAt),
                last_seen_at = McpHelpers.FormatUtcInstant(r.LastSeenAt),
                state_was_redacted = r.StateWasRedacted,
                /* Capture context from this backend's most recent sample: two idle-in-transaction sessions
                   out of six connections is a different instance from two out of four thousand. */
                sessions_on_instance = r.TotalSessions,
                active_sessions_on_instance = r.ActiveSessions,
                idle_in_transaction_on_instance = r.IdleInTransactionSessions,
                reportable_sessions_on_instance = r.ReportableSessions,
                capture_was_truncated = r.CaptureWasTruncated,
                finding = HorizonFinding(r),
            })
            .ToList();

            /* #8568: the answer for the first `kept` rows of the page, horizon holders first. Under a response budget that
               is as many whole rows as fit it, and every count below covers exactly the rows the answer lists. Its
               `truncated` is the page's: true when the window held more sessions than the answer lists, whether the
               limit or the budget ended it. */
            string Reply(int kept, bool truncated)
            {
                var budgetCut = kept < rows.Count;
                var shown = rows.Take(kept).ToList();
                var holders = shown.Count(r => r.HorizonHolderSamples > 0 && !r.StateWasRedacted);
                var idleHolders = shown.Count(r => r.HorizonHolderSamples > 0 && r.IdleInTransactionSamples > 0
                                                  && !r.StateWasRedacted);
                var idleWithoutHorizon = shown.Count(r => r.IdleInTransactionSamples > 0 && r.PeakHorizonAge < 0
                                                         && !r.StateWasRedacted);
                var redacted = shown.Count(r => r.StateWasRedacted);
                /* The collector's per-capture cap, a SOURCE-side fact carried per row as capture_was_truncated — a
                   different cut from the page's `truncated` above, and named apart from it on purpose. */
                var captureWasTruncated = shown.Any(r => r.CaptureWasTruncated);

                return JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    /* #4966: the window floor, right after hours_back. */
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    status = "session_states",
                    /* The page's count under the page's name (#3594). */
                    sessions_returned = kept,
                    horizon_holder_count = holders,
                    idle_in_transaction_holder_count = idleHolders,
                    /* Reported as its own number because it is the correction this tool exists to make: these
                       sessions look exactly like the harmful ones and are not. */
                    idle_in_transaction_pinning_nothing = idleWithoutHorizon,
                    /* The denominator, always, on a sampled surface. */
                    captures_in_window = captures.CapturesTotal,
                    captures_with_sessions = captures.CapturesWithSessions,
                    first_capture_at = McpHelpers.FormatUtcInstant(captures.FirstCaptureAt),
                    last_capture_at = McpHelpers.FormatUtcInstant(captures.LastCaptureAt),
                    redacted_row_count = redacted,
                    truncated,
                    offset,
                    next_offset = truncated ? offset + kept : (int?)null,
                    budget_truncated = budgetCut,
                    budget_note = budgetCut
                        ? McpResponseBudget.PageCutNote(rows.Count, kept, "horizon holders first, then longest transaction", "sessions",
                            $"The counts above cover only the sessions returned. Call again with offset {offset + kept} for the next page.")
                        : null,
                    note = "This is a SAMPLE taken every collection cycle, not an event log. PostgreSQL records "
                         + "nothing about session state unless something asks it, so a transaction that opened "
                         + "and closed between two samples left no trace - "
                         + $"{captures.CapturesWithSessions} of {CountText.Plural(captures.CapturesTotal, "capture")} in this "
                         + "window found any reportable session at all. Duration alone is NOT evidence that a "
                         + "session is starving VACUUM: read peak_horizon_age, where -1 means the session pinned "
                         + "nothing."
                         + IdleWithoutHorizonSentence(idleWithoutHorizon)
                         + RedactedSentence(redacted)
                         + (captureWasTruncated
                             ? " At least one capture hit the collector's per-capture row cap, so the stored "
                             + "rows for it are a worst-first sample of a larger set - compare "
                             + "reportable_sessions_on_instance against the rows returned."
                             : string.Empty)
                         + (truncated && !budgetCut
                             ? $" TRUNCATED: the window held more sessions than the {limit} returned, so the counts "
                             + "above cover only the sessions returned. Raise limit for the full picture."
                             : string.Empty),
                    sessions = sessions.Take(kept),
                }, McpHelpers.JsonOptions);
            }

            return DarlingMcpWindowNotice.Finish(
                responseByteBudget is int budget
                    ? McpResponseBudget.FitPrefix(rows.Count, kept => Reply(kept, truncated || kept < rows.Count), budget).Json
                    : Reply(rows.Count, truncated),
                notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_session_states", ex);
        }
    }

    /// <summary>
    /// Which KIND of nothing an empty result is. The engine question is asked FIRST (#2532): "no long transactions" is false for a SQL Server target.
    /// <para>The denominator comes from <c>collection_log</c>, not the data. This is an EXCEPTION surface: the collector stores nothing when every session
    /// behaves, so no rows is the healthy state and probing the table would report a monitored server as uncollected (#2508).</para>
    /// </summary>
    private static async Task<string> EmptyAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string displayName, int hoursBack,
        DarlingPgSessionStatesReader.PgSessionStatesCaptureCounts captures,
        DateTime start, DateTime end, ILogger? logger, CancellationToken cancellationToken = default)
    {
        var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
            postgres, serverId, displayName, "pg_session_states", cancellationToken);
        if (gated != null)
        {
            return gated;
        }

        /* #4966: the all-clear carries the window floor beside its own hints; an unavailable answer stays bare. #12933: the collection log
           outlives the session rows, so the all-clear speaks only for the captures from where the kept rows start. */
        var (notice, capturesAfter) = captures.CapturesTotal == 0
            ? (McpWindowNotice.Unavailable, null)
            : await DarlingMcpWindowNotice.ReadForToolWithKeptStartAsync(
                postgres, "get_pg_session_states", serverName, start, end, emptyAnswer: true, logger, cancellationToken);
        var kept = capturesAfter is DateTime after
            ? await DarlingPgSessionStatesReader.GetPgSessionStatesCaptureCountsAsync(postgres, serverId, after, end, cancellationToken)
            : captures;

        var hints = new
        {
            server = displayName,
            hours_back = hoursBack,
            captures_in_window = kept.CapturesTotal,
            captures_with_sessions = kept.CapturesWithSessions,
            first_capture_at = McpHelpers.FormatUtcInstant(kept.FirstCaptureAt),
            last_capture_at = McpHelpers.FormatUtcInstant(kept.LastCaptureAt),
        };

        if (DarlingMcpWindowNotice.HoldsNothing(notice))
        {
            /* No offline sentence in front (#12963): the rows were recorded, so "nothing was recorded" would be false. */
            return McpHelpers.Status(
                "unavailable",
                DarlingMcpWindowNotice.NotHeldFinding(
                    "session", "no session can be shown", kept.CapturesTotal,
                    $"{(kept.CapturesWithSessions == 0 ? "none" : kept.CapturesWithSessions.ToString(CultureInfo.InvariantCulture))} of them found one"),
                new
                {
                    hints.server,
                    hints.hours_back,
                    effective_start = notice.EffectiveStart,
                    effective_end = notice.EffectiveEnd,
                    window_truncated = notice.WindowTruncated,
                    window_state = notice.WindowState,
                    truncation_note = notice.TruncationNote,
                });
        }

        if (kept.CapturesTotal > 0)
        {
            return await DarlingServerOfflineNote.EmptyAsync(postgres, serverId, displayName, end, McpHelpers.Status(
                "empty",
                notice.QuietUnlessCut(
                    factual: $"No session held a transaction open past the collector's floor on {displayName} "
                        + $"{McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, across {CountText.Plural(kept.CapturesTotal, "capture")}",
                    coveredClaim: ". This is the healthy "
                        + "state and a real all-clear rather than missing data - the collector stores nothing when "
                        + "every transaction is short.",
                    tail: " One caveat that is not a hedge: this samples at the "
                        + "collection interval, so a transaction that opened and closed between two samples is "
                        + "genuinely invisible here."),
                notice.IsUnavailable ? hints : new
                {
                    hints.server,
                    hints.hours_back,
                    hints.captures_in_window,
                    hints.captures_with_sessions,
                    hints.first_capture_at,
                    hints.last_capture_at,
                    effective_start = notice.EffectiveStart,
                    effective_end = notice.EffectiveEnd,
                    window_truncated = notice.WindowTruncated,
                    window_state = notice.WindowState,
                    truncation_note = notice.TruncationNote,
                }), cancellationToken, start);
        }

        if (captures.CapturesTotal == 0
            && await DarlingServerOfflineNote.AddedAfterRangeAsync(postgres, serverId, start, end, hints, cancellationToken) is { } addedLater)
        {
            return addedLater;
        }

        return await DarlingServerOfflineNote.UnavailableAsync(
            postgres, serverId, displayName,
            (captures.CapturesTotal > 0
                ? $"The session rows the store holds for this window start at {notice.EffectiveStart}, and no successful capture is logged from "
                    + $"then to its end for {displayName}"
                : $"No captures at all for {displayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}")
            + ", so the window says "
            + "nothing either way - this is NOT an all-clear. Check that collection is running and enabled "
            + "for this server with get_collection_health, or widen hours_back.",
            hints, cancellationToken);
    }
}
