/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Whether this PostgreSQL target could capture execution plans at all, and if not, exactly which step is
/// missing (#2564, the shippable first slice of #2538).
///
/// <para><b>The failure this fixes is SILENCE.</b> A PostgreSQL target has no plans today, and someone
/// evaluating us against DBM on Aurora cannot tell whether the product does not support plans, their server
/// is not configured for them, or something is broken. Those need three different actions and we say nothing.
/// This collector does not capture a plan; it records whether capture is POSSIBLE, so the read surface can
/// answer the question instead of returning an honest-looking empty.</para>
///
/// <para><b>Why <c>auto_explain</c> and not something else.</b> #2538 has not settled the capture mechanism,
/// and this deliberately does not settle it either — it records facts that are true regardless. But
/// <c>auto_explain</c> is the one that matters on Aurora and RDS, it is detectable read-only with no
/// configuration change, and the remedy is specific enough to act on: it goes in a custom CLUSTER parameter
/// group and needs a writer reboot. That is advice, not a shrug.</para>
///
/// <para><b>The trap this exists to report.</b> <c>auto_explain.log_min_duration = -1</c> means the library is
/// loaded and capturing NOTHING. From the outside that is indistinguishable from not-loaded — same absence of
/// plans — but the remedy is completely different: one is a parameter-group change plus a reboot, the other
/// is a single setting. Reporting them as one state would send half the readers to the wrong fix, so the two
/// are separate rows.</para>
///
/// <para><b>What it must NOT claim.</b> That the library is loaded is not the same fact as plans being
/// captured, and neither is the same as us being able to READ them — auto_explain writes to the server log,
/// which is a separate problem (#2566/#2567). This records readiness only, and the column names say so.</para>
///
/// <para><b>Why a message locale is a readiness facet (#3061).</b> Reading a captured plan is still
/// #2566/#2567's and this claims nothing about it — but one PRECONDITION for reading is a configuration
/// state on the target, which is exactly what this collector reports. Every log read this product performs
/// matches PostgreSQL's ENGLISH message text, and <c>lc_messages</c> decides whether the target writes any.
/// The <c>message_locale</c> facet reports that setting so an empty read becomes a NAMED unmet precondition
/// rather than a silent zero.</para>
///
/// <para><b>Measured, not inferred</b> — PostgreSQL 17.11 with <c>lc_messages = 'de_DE.UTF-8'</c>, a real
/// deadlock provoked and read back out of the server log. The line is
/// <c>FEHLER:  Verklemmung (Deadlock) entdeckt</c>: the severity label AND the message body. <c>HINT:</c>
/// becomes <c>TIPP:</c> and <c>CONTEXT:</c> becomes <c>ZUSAMMENHANG:</c>, while <c>DETAIL:</c> comes
/// through UNCHANGED — so a translated catalogue does not mean every label differs, and nothing here should
/// rest on that. It does not help the parser: the block pattern needs the <c>ERROR:</c> line and the
/// <c>DETAIL:</c> line together, so the surviving half matches and the report is still lost whole. Against
/// one log holding a German report and an English one, <c>PgDeadlockLogParser.Extract</c> returned ONE —
/// the English — and a caller cannot tell a partial answer from a complete one. The mode also renders
/// <c>ShareLock-Sperre</c>, whose hyphen the edge pattern's <c>[A-Za-z ]+</c> group excludes.</para>
///
/// <para><b>It is the deadlock read, not the plan read, that makes this urgent.</b> Zero rows is the healthy
/// resting state for <c>pg_deadlocks</c>, so a locale-blinded parser and a server that simply did not
/// deadlock produce identical output and nothing else distinguishes them — the #3030 failure shape from a
/// new cause. Plan capture is worse-placed for a fallback but less dangerous for being noticed:
/// <c>auto_explain</c> writes at LOG level with SQLSTATE <c>00000</c>, so there is no error code to key on
/// even under <c>csvlog</c>, but nobody mistakes a missing plan for a healthy answer. Both the
/// <c>get_pg_deadlocks</c> empty-result advice and the WPF deadlock panel already point HERE for whether
/// the log can be read at all; before this facet, neither could see the one precondition that is
/// invisible.</para>
///
/// <para>Core catalog surfaces only (<c>pg_settings</c>, <c>pg_available_extensions</c>), both readable by any
/// role, so this runs on every PostgreSQL target including standbys — a replica's parameter group can differ
/// from its writer's, and that difference is exactly the kind of thing nobody notices.</para>
///
/// <para><b>What SQL cannot answer here.</b> Whether an UNLOADED <c>auto_explain</c> is available on the
/// server is not visible to any read-only query: it is a preload-only module with no <c>CREATE EXTENSION</c>,
/// so it is absent from <c>pg_available_extensions</c> on every server including the ones running it. The
/// <c>extension_available</c> facet therefore reports availability it can PROVE — catalogued, or already
/// loaded — and says plainly that a negative is inconclusive rather than asserting a platform limitation it
/// has not established. The authoritative answer on Aurora/RDS lives in the cluster parameter group's allowed
/// values, which is an AWS API surface rather than a SQL one.</para>
/// </summary>
public sealed class PgPlanCaptureReadinessCollector : PostgresCollectorDefinitionBase<PgPlanCaptureReadinessCollector.Row>
{
    public static PgPlanCaptureReadinessCollector Instance { get; } = new();

    private PgPlanCaptureReadinessCollector()
    {
    }

    /// <param name="Facet">Which fact this row carries — see the query's own comments.</param>
    /// <param name="IsSatisfied">Whether that fact is in the state plan capture needs.</param>
    /// <param name="Observed">What the server actually answered, verbatim, so a reader can see the value
    /// rather than trust our interpretation of it.</param>
    /// <param name="Detail">The operator-facing consequence and remedy for this facet.</param>
    public readonly record struct Row(
        string Facet,
        bool IsSatisfied,
        string? Observed,
        string? Detail);

    /* Each facet is a separate row, because each has a DIFFERENT remedy and collapsing them would
       produce the one thing this collector exists to prevent: a single "plans unavailable" that tells
       nobody what to do.

         library_loaded      - is auto_explain in shared_preload_libraries? A parameter-group change plus a
                               reboot on Aurora/RDS; not a SET, which is the misconception worth heading off.
         capture_threshold   - auto_explain.log_min_duration. -1 is the trap: loaded and capturing nothing,
                               visually identical to not-loaded from where the user is standing. 0 is the
                               OTHER trap and the remedy no longer suggests it - measured at 31 percent of
                               throughput and 772 MB of log per 20 seconds (#2565), where the same
                               instrumentation at a 10ms threshold cost nothing measurable.
         extension_available - available as far as this can PROVE: catalogued, or already loaded. A negative
                               is inconclusive and says so, because auto_explain is preload-only and never
                               appears in pg_available_extensions - see the type header.

         plan_text_setting   - auto_explain.log_format. Satisfied only for json (#7182): the plan reader
                               parses JSON and skips every other block without counting it, so auto_explain's
                               default text format loads, logs, and stores no plan at all.
         plan_attribution    - (#7292: a target with csvlog listed is judged by the csv record's own query_id column
                               instead, PostgreSQL 14 or later, and log_line_prefix does not matter, because the plan readers
                               take the csv route whenever csvlog is listed, stderr or not; jsonlog without csvlog
                               or stderr is unmet, as the plan readers have no jsonlog route) log_line_prefix carrying %Q directly after [%p], as the last thing in the prefix and
                               followed by one space (the only shape the stderr plan readers match, #7182). Measured on PostgreSQL 17 while investigating
                               #2538: auto_explain's JSON output contains NO query identifier, even with
                               compute_query_id on. The only place the id appears is the LOG LINE PREFIX,
                               and with %Q present it equals pg_stat_statements.queryid exactly. So without
                               it a plan has no id to be joined to the statement it belongs to, so the stderr
                               readers store none - and the failure looks like the feature working, which is
                               why this is a facet rather than a footnote.
         message_locale      - lc_messages. Whether the target writes its messages in the language every
                               log read here matches, which decides whether ANY of them can find an anchor.
                               Judged rather than merely recorded: a facet that reported the value and drew
                               no conclusion would leave the reader exactly where the empty result already
                               left them. Its own comment carries which locales count as satisfied, and why
                               an EMPTY value is a third state rather than a translated one.

       current_setting(..., true) throughout — the MISSING_OK form. Reading a GUC that does not exist because
       the library was never loaded is the NORMAL case here, and the two-argument form answers NULL instead of
       raising 42704, which would turn the collector's entire purpose into an error every cycle.

       Catalog reads are schema-qualified as pg_catalog.<view>, matching every other PostgreSQL collector
       here. pg_catalog is searched implicitly but not necessarily FIRST, so an unqualified read can resolve
       to an object a user created in a schema earlier in the monitoring login's search_path — which for this
       collector would mean fabricating an answer about whether plan capture is possible.

       No unit arithmetic anywhere. log_min_duration is a memory-less integer of milliseconds, but the
       skill's own scar tissue applies: current_setting renders GUCs WITH their unit on some settings, so the
       value is stored as TEXT exactly as the server rendered it and interpreted downstream. Casting it here
       is how a collector starts failing on one major version and not another. */
    private const string QueryText = @"
WITH settings AS (
    " + /* Every GUC this collector judges, read ONCE. Facets consume these columns and never call
       current_setting themselves - which is the structural point, not tidiness: the shipped bug was one
       fact (is auto_explain loaded) derived in five separate places, where the fifth simply forgot to
       derive it and asserted the opposite of the other four. */ @"
    SELECT
        current_setting('shared_preload_libraries', true)                        AS preload,
        current_setting('auto_explain.log_min_duration', true)                   AS threshold,
        current_setting('auto_explain.log_format', true)                         AS log_format,
        current_setting('log_line_prefix', true)                                 AS line_prefix,
        " + /* #7292: where the server writes its log. A target whose log_destination lists csvlog is read through its
           csvlog file, and a jsonlog-only target through its jsonlog file, and those readers take the pid and the
           query id from columns of their own, never from log_line_prefix. server_version_num decides whether the csv record has a query_id column at all. */ @"
        current_setting('log_destination', true)                                 AS log_dest,
        current_setting('server_version_num', true)                              AS version_num,
        " + /* current_setting rather than a pg_settings subquery, matching the four above. lc_messages is
           PGC_SUPERUSER by context - a superuser can SET it - but it carries no GUC_SUPERUSER_ONLY flag, so
           any role may read it. The decisive evidence is next door rather than in the docs: this collector
           already reads shared_preload_libraries this way and #2564/#2605 measured that against a live
           Aurora target, and shared_preload_libraries is the more restricted of the two.

           WHAT THIS CANNOT SEE, and the facet says so on the row rather than leaving it implied: a log
           entry is written by the backend that raised it, in THAT backend's lc_messages, and the setting
           is overridable per role and per database. This read resolves on the monitoring connection, so
           it is the server's value only when nothing overrode it - which is the ordinary case, since the
           setting normally comes from postgresql.conf or from nowhere. The direction that matters is a
           global de_DE with an override putting the MONITORING role at C: the facet would then read
           satisfied about a server whose backends translate. Distinguishing it means reading
           pg_settings.source rather than the resolved value, which is a refinement and not this change;
           naming the limit is what stops the row being over-read in the meantime. */ @"
        current_setting('lc_messages', true)                                     AS message_locale,
        " + /* #8912: whether this target is Aurora, spliced by BuildQuery from the target facts the host probed at attach
           (the same IsAurora every Aurora gate reads), never read from the server here. */ @"
        {{IS_AURORA}}::boolean                                                   AS is_aurora,
        " + /* #12102: the three things a self-hosted log read needs that no other facet judges. {{IS_SELF_HOSTED}} is spliced by
           BuildQuery (neither Aurora nor RDS). logging_collector is read MISSING_OK like every setting here. The grant is asked
           with has_function_privilege, callable by any role, against the exact signature the shared tail calls, and
           coalesces a NULL to false, the direction that never presents a precondition this cannot prove as met. */ @"
        {{IS_SELF_HOSTED}}::boolean                                              AS self_hosted,
        current_setting('logging_collector', true)                               AS logging_collector,
        coalesce(pg_catalog.has_function_privilege('pg_catalog.pg_read_file(text, bigint, bigint)', 'EXECUTE'), false) AS read_file_granted,
        coalesce(pg_catalog.has_function_privilege('pg_catalog.pg_current_logfile(text)', 'EXECUTE'), false) AS current_logfile_granted,
        pg_catalog.quote_ident(current_user)                                     AS login_name
),
probe AS (
    SELECT
        s.preload,
        s.threshold,
        s.log_format,
        s.line_prefix,
        s.message_locale,
        s.is_aurora,
        s.self_hosted,
        s.logging_collector,
        s.log_dest,
        s.read_file_granted,
        s.current_logfile_granted,
        s.login_name,
        " + /* BOUNDARY-AWARE, not a substring. shared_preload_libraries is a comma-separated list, and a plain
           substring test reports true for any library whose name merely CONTAINS this one (measured: both
           my_auto_explain_shim and auto_explain_extra false-positive that way). */ @"
        coalesce(s.preload, '') ~ '(^|,)\s*auto_explain\s*(,|$)'                 AS loaded,
        EXISTS (SELECT 1 FROM pg_catalog.pg_available_extensions WHERE name = 'auto_explain') AS catalogued,
        (SELECT max(default_version) FROM pg_catalog.pg_available_extensions WHERE name = 'auto_explain') AS catalog_version,
        " + /* DERIVED ONCE, for the reason library_loaded is: the shipped #2605 bug was one fact derived in
           five places where the fifth forgot, and this fact is consulted by both the is_satisfied column
           and the detail arms of its facet. A second copy is how they come to disagree.

           SATISFIED means a locale that PROVABLY leaves PostgreSQL's message catalogue untranslated, never
           one that merely looks acceptable. Two families qualify: the C family (C, POSIX, and any
           C.<codeset> such as C.UTF-8) has no catalogue to load at all, and the English locales are the
           catalogue's own source language, so gettext hands back the msgid unchanged.

           THE ANCHOR IS THE LOAD-BEARING HALF, and it is the ONLY one - a mutation removing it was the one
           that got through a first draft of the test. Unanchored, '^C' passes Czech_Czech Republic.1250 and
           Chinese (Simplified)_China.936, both real Windows locale names beginning with a literal C, and
           reports a TRANSLATED catalogue as readable. Anchored, they are rejected however the comparison
           treats case, which is why the test is case-INSENSITIVE: no language has the ISO code 'c', so a
           name whose first character is C and whose second is a dot or nothing is the C locale under any
           spelling convention, and matching case-insensitively tolerates the POSIX/posix variation at no
           cost. Case sensitivity here would only produce false NEGATIVES.

           'english' is matched beside 'en' because that is the form a Windows PostgreSQL reports
           (English_United States.1252). The longer alternative is written first so the result does not
           depend on the regex engine's alternation order. */ @"
        coalesce(s.message_locale, '') ~* '^(C|POSIX)(\.|$)'
            OR coalesce(s.message_locale, '') ~* '^(english|en)(_|\.|@|$)'     AS english_messages,
        " + /* Its own flag, not the negation of the one above. An EMPTY lc_messages means PostgreSQL takes the
           message language from the server PROCESS's environment, which no SQL read can see - so it is
           UNKNOWN rather than translated, and it gets its own detail arm because what a reader may conclude
           from an empty deadlock result differs between the two. */ @"
        coalesce(s.message_locale, '') = ''                                      AS locale_unset,
        " + /* #4735 item 3: DERIVED ONCE, for the reason library_loaded is. SATISFIED means a log_line_prefix the stderr
           log readers can read: it starts with a timestamp (%t or %m) followed by a space or a colon, and carries the process id alone in brackets,
           [%p]. The readers anchor on that bracket, so a prefix with an unbracketed %p (%m %p, %t %p:) or with more in
           the bracket than the pid (%t [%p-%l]) has every line dropped, and an empty deadlock, plan or log-event read
           then looks like a quiet server. Case-sensitive on purpose: %P is not %p, and %T is not %t. A NULL or empty
           prefix reads as unsatisfied, the direction that never presents a precondition this cannot prove as met.
           The space or colon right after %t or %m is the block pattern's own rule: it needs a space or a colon after the
           time zone token, so '%t[%p] ' writes '... UTC[123] ' and every line is dropped.
           Nothing between the timestamp and [%p] may be a literal '['. Every stderr reader's gap before the pid bracket
           passes one bracket only, the exact text [local] that %r and %h render for a Unix-socket session, and those
           escapes carry no '[' in the format string. So '%m [%l] [%p] ', '%m [%a] [%p] ' and '%m [%c] [%p] ' write a
           bracket the gap cannot pass (or, for %l, take the line number for the pid) and every line is dropped. */ @"
        coalesce(s.line_prefix, '') ~ '^%[tm][ :][^[]*\[%p\]'                    AS prefix_readable,
        " + /* #7182: the shape the stderr plan block pattern (PgPlanLogParser, the block regex) can match: a prefix
           that starts with a timestamp (%t or %m, which the pattern's leading date needs) and a space or a colon right
           after it (the pattern needs one after the time zone token, so '%t[%p] %Q ' matches nothing), then the bracketed pid,
           ONE separator (a space or a colon), %Q, ONE space, then the end of the prefix, because
           PostgreSQL writes 'LOG:  ' straight after the prefix with no space of its own. So '%m [%p] %Q ' and
           '%t:%r:%u@%d:[%p]:%Q ' match, while '%m [%p] %Q%u@%d ', '%m [%p] %Q %u@%d ' and '%m [%p] %Q' (no
           trailing space) put text between the id and LOG: or none after it, and '%u [%p] %Q ' has no leading timestamp, so each
           captures no plan at all, and so does '%m [%l] [%p] %Q ' (a literal bracket between the timestamp and the pid
           bracket: the pattern's gap passes only the rendered text [local], which %r and %h write and whose format
           string carries no '['), while a
           bare 'contains %Q' test, or 'next escape after %p', reads as met. This is the block pattern's rule
           for whether a block matches at all, not PrefixCarriesQueryIdAfterPid, which only decides whether to
           trust the token as the id once the block has matched. */ @"
        coalesce(s.line_prefix, '') ~ '^%[tm][ :][^[]*\[%p\][ :]%Q $'            AS prefix_qid_after_pid,
        " + /* #7182: the plan reader parses JSON only. Case-insensitive because auto_explain accepts any case for
           an enum value, and trimmed because a placeholder read may carry what the file spelled. */ @"
        lower(btrim(coalesce(s.log_format, ''))) = 'json'                       AS log_format_json,
        " + /* #7292: the log_destination list, spaces stripped and lowercased the way PgLogFormatCapability.ProbeSql
           normalises it (PostgreSQL accepts 'Stderr, CSVlog'). The readers route on csvlog being LISTED
           (context.PgLogUsesCsvlog is 'csvlog' = ANY (log_destination) and never looks at stderr), so csv_listed
           decides, stderr or not: log_line_prefix is not what the plan, deadlock and log-event reads use then, and
           the plan reader takes the query id from the csv record's own query_id column, which exists from
           PostgreSQL 14 (13 writes 24 columns). jsonlog_only is jsonlog listed with neither csvlog nor stderr: the
           log-event reader takes jsonlog first, the plan and deadlock readers have no jsonlog route (the plan
           reader would take the stderr route and skip with 'no stderr log file'). Everything else (stderr without
           csvlog, a NULL or empty list, syslog) keeps the prefix rule. */ @"
        'csvlog' = ANY (d.dest)                                                  AS csv_listed,
        'jsonlog' = ANY (d.dest) AND NOT 'csvlog' = ANY (d.dest)
            AND NOT 'stderr' = ANY (d.dest)                                      AS jsonlog_only,
        'csvlog' = ANY (d.dest) AND d.pg14_or_later                              AS csv_has_query_id,
        " + /* #12048: the version rule, derived once beside the destination list. A csvlog record has a query_id column from
           PostgreSQL 14, and an unreadable version reads as older, the direction that never presents a precondition this cannot
           prove as met. csv_has_query_id and the Aurora arms of plan_attribution both read it. */ @"
        d.pg14_or_later,
        " + /* #12102: the destination test the self-hosted readers need, derived once beside the list. syslog and eventlog write
           somewhere SQL cannot read, so only stderr, csvlog or jsonlog counts. */ @"
        d.dest && ARRAY['stderr', 'csvlog', 'jsonlog']                           AS dest_readable,
        coalesce(s.logging_collector, '') = 'on'                                 AS collector_on
    FROM settings AS s
    CROSS JOIN LATERAL (
        SELECT string_to_array(lower(replace(coalesce(s.log_dest, ''), ' ', '')), ',') AS dest,
               coalesce(nullif(s.version_num, '')::int, 0) >= 140000 AS pg14_or_later
    ) AS d
)
SELECT
    'library_loaded'::text                                                        AS facet,
    p.loaded                                                                      AS is_satisfied,
    coalesce(p.preload, '(unreadable)')                                           AS observed,
    'auto_explain must be listed in shared_preload_libraries. On Aurora/RDS this is a custom CLUSTER '
        || 'parameter group plus a WRITER REBOOT - it cannot be turned on with SET or ALTER SYSTEM.'::text AS detail
FROM probe AS p

UNION ALL

SELECT
    'capture_threshold'::text,
    " + /* GATED ON loaded, and that gate is the whole point. A GUC named auto_explain.* can EXIST with no
       auto_explain behind it: PostgreSQL accepts any qualified custom variable, so a parameter group (or a
       plain SET) can define auto_explain.log_min_duration on a server where the library was never loaded.
       Measured on a live Aurora target: threshold 60000 with shared_preload_libraries carrying no
       auto_explain, and this facet reported SATISFIED with the words 'auto_explain is loaded and capturing
       at this threshold' - directly contradicting library_loaded in the same result set, on the single most
       important claim the panel makes. Reproduced locally on PostgreSQL 17 with one SET. */ @"
    p.loaded AND coalesce(p.threshold, '-1') <> '-1',
    coalesce(p.threshold, '(setting absent - library not loaded)'),
    CASE
        WHEN NOT p.loaded AND p.threshold IS NOT NULL
            THEN 'This value is a PLACEHOLDER and nothing is reading it. auto_explain is not in '
                 || 'shared_preload_libraries, and PostgreSQL accepts any qualified custom variable, so a '
                 || 'parameter group can define auto_explain.log_min_duration on a server that never loaded '
                 || 'the module. It starts taking effect once library_loaded is satisfied - fix that first.'
        WHEN p.threshold IS NULL
            THEN 'This setting does not exist because auto_explain is not loaded. Fix library_loaded first - '
                 || 'the threshold cannot be set independently of the library.'
        WHEN p.threshold = '-1'
            THEN 'auto_explain IS loaded but log_min_duration is -1, so it captures NOTHING - which looks '
                 || 'identical to not being loaded from the outside. Set a MILLISECOND THRESHOLD, not 0: '
                 || 'a threshold captures the statements somebody actually wants a plan for, and skips the '
                 || 'fast ones that produce the volume. On Aurora/RDS this is a parameter-group change that '
                 || 'applies WITHOUT a reboot, unlike the library itself.'
        WHEN p.threshold = '0'
            THEN 'auto_explain is capturing EVERY statement, which is the setting to move off. Measured on '
                 || 'PostgreSQL 17 (pgbench, 8 clients): capture-everything cost 31 percent of throughput '
                 || 'and wrote 772 MB of server log in 20 seconds, while the same instrumentation at a 10ms '
                 || 'threshold cost nothing measurable. On Aurora/RDS the log is also bounded by '
                 || 'rds.log_retention_period, so at this rate plans age out before they can be read. Set a '
                 || 'millisecond threshold instead - it is a dynamic parameter and needs no reboot.'
        ELSE 'auto_explain is loaded and capturing at this threshold. Capture is not the same fact as the '
             || 'plans being readable by this product, which is tracked separately.'
    END
FROM probe AS p

UNION ALL

SELECT
    'extension_available'::text,
    " + /* A loaded library IS proof of availability, so that alternative is part of the test and the earlier
       contradiction with library_loaded cannot recur. The catalog check is kept rather than dropped because
       a managed provider may ship a control file this does not know about. */ @"
    p.catalogued OR p.loaded,
    CASE
        WHEN p.catalogued THEN p.catalog_version
        WHEN p.loaded     THEN '(loaded, and therefore available - not listed as an extension)'
        ELSE '(not listed, which is the NORMAL answer and not evidence of absence)'
    END,
    CASE
        WHEN p.catalogued OR p.loaded
            THEN 'auto_explain is available on this server.'
        ELSE 'Availability could NOT be confirmed, and that is not the same as unavailable. auto_explain is a '
             || 'preload-only module with no CREATE EXTENSION, so it does not appear in pg_available_extensions '
             || 'even on servers that ship it - which is most of them, since it is standard contrib. The '
             || 'authoritative check on Aurora/RDS is whether auto_explain is in the allowed values for '
             || 'shared_preload_libraries on the cluster parameter group, which SQL cannot see. Do not read '
             || 'this row as a platform limitation.'
    END
FROM probe AS p

UNION ALL

SELECT
    'plan_text_setting'::text,
    " + /* Gated on loaded for the same reason as capture_threshold: auto_explain.log_format is equally
       definable as a placeholder on a server with no auto_explain. */ @"
    p.loaded AND p.log_format_json,
    coalesce(p.log_format, '(setting absent - library not loaded)'),
    CASE
        WHEN NOT p.loaded AND p.log_format IS NOT NULL
            THEN 'This value is a PLACEHOLDER - auto_explain is not loaded, so nothing is writing plans in '
                 || 'this or any format. Fix library_loaded first.'
        " + /* #8572: with the library not loaded the setting does not exist, so the library-loads-and-logs-plans sentence below
           would describe a loaded library on a row whose own observed value says it is not loaded. Same wording as capture_threshold. */ @"
        WHEN NOT p.loaded
            THEN 'This setting does not exist because auto_explain is not loaded. Fix library_loaded first - '
                 || 'plans cannot be written in any format until the library is loaded.'
        WHEN p.log_format_json
            THEN 'auto_explain writes plans as JSON, the format the plan capture reads.'
        ELSE 'auto_explain.log_format is not json. The plan capture reads only JSON and skips every other '
             || 'block without a trace, so with auto_explain''s default text format the library loads and '
             || 'logs plans while none are stored. SET auto_explain.log_format = json (a reload, no restart: '
             || 'ALTER SYSTEM or the parameter group, then pg_reload_conf()).'
    END
FROM probe AS p

UNION ALL

SELECT
    'plan_attribution'::text,
    " + /* strpos, NOT like. This is a printf-style format string rather than a delimited list, so a boundary
       regex would be wrong here - but LIKE is wrong in a way that is much easier to miss: a wildcard pattern
       matches ANY value containing the letter Q and reports attribution working on a prefix that has none.

       Case-sensitive, and that is load-bearing: %q and %Q are DIFFERENT log_line_prefix escapes - %q stops
       the prefix in non-session processes, %Q is the query identifier - and %q is common in real prefixes.

       NOT gated on loaded: log_line_prefix is a real core GUC that always exists and always means what it
       says, and it is worth knowing this is wrong BEFORE the library goes on, because fixing it afterwards
       means every plan captured in between is stored without its query id or not at all. */ @"
    CASE WHEN p.csv_listed THEN p.csv_has_query_id WHEN p.jsonlog_only THEN false ELSE p.prefix_qid_after_pid END,
    coalesce(p.line_prefix, '(unreadable)'),
    CASE
        " + /* #7292: a target with csvlog listed is not judged by the prefix: the plan reader takes the csv route
           whenever csvlog is listed, stderr or not, and reads the query id from the record's own column. */ @"
        WHEN p.csv_has_query_id
            THEN 'log_destination lists csvlog, so the plan reader reads the csvlog and takes the query '
                 || 'id from the record''s own query_id column; log_line_prefix plays no part. Nothing to change in '
                 || 'log_line_prefix for this.'
        " + /* #12048: Aurora cannot put %Q in log_line_prefix, so before PostgreSQL 14 no setting meets this and the only step is an upgrade. */ @"
        WHEN p.csv_listed AND p.is_aurora
            THEN 'log_destination lists csvlog, but this PostgreSQL is older than 14 and its csvlog '
                 || 'record has no query_id column, so a captured plan cannot be joined to its statement. '
                 || 'No parameter group setting adds one on Aurora, so the step is an upgrade to PostgreSQL 14 or later.'
        WHEN p.csv_listed
            THEN 'log_destination lists csvlog, but this PostgreSQL is older than 14 and its csvlog '
                 || 'record has no query_id column, so a captured plan cannot be joined to its statement. '
                 || 'The plan reader reads the csvlog whenever it is listed, so a log_line_prefix with %Q does not '
                 || 'help while csvlog stays in log_destination. Take csvlog out of log_destination so the server logs '
                 || 'to stderr, with %Q directly after [%p] in log_line_prefix, or upgrade to PostgreSQL 14 or later.'
        WHEN p.jsonlog_only
            THEN 'log_destination has jsonlog and no csvlog or stderr. The plan readers read stderr or csvlog and '
                 || 'never jsonlog, so no plan is stored from this target at all. Add csvlog to log_destination '
                 || '(PostgreSQL 14 or later; the plan reader then takes the query id from the csvlog query_id '
                 || 'column), or add stderr and put %Q directly after [%p] in log_line_prefix, for example '
                 || '''%m [%p] %Q ''. log_destination needs a reload, not a restart.'
        WHEN p.prefix_qid_after_pid
            THEN 'log_line_prefix carries %Q directly after [%p], as the last thing in the prefix and followed by one space, so each captured plan is stamped with the '
                 || 'query id that joins it to pg_stat_statements.'
        " + /* #8912, #12048: on Aurora the prefix cannot be fixed, so the arms below that tell the operator to change log_line_prefix
           describe a change the parameter group refuses. The row stays unmet (no plan is stored). From PostgreSQL 14, log_destination
           is a dynamic parameter that can list csvlog, so the remedy is that setting and the row is not an engine limit. Before 14 (or with an
           unreadable version) no setting meets it and the detail opens with the engine-limit prefix. */ @"
        WHEN p.is_aurora AND p.pg14_or_later
            THEN 'Set log_destination to csvlog in the DB cluster parameter group. Aurora does not let %Q into log_line_prefix, '
                 || 'so the stderr plan reader stores no plan from this target. log_destination is a dynamic parameter and needs no restart. '
                 || 'The plan reader then reads the csvlog and takes the query id from its query_id column. '
                 || 'Aurora keeps writing the stderr log as well, so the log files take about twice the space on the instance. '
                 || 'Nothing to change in log_line_prefix.'
        WHEN p.is_aurora
            THEN '" + AuroraPlanAttributionLimitPrefix + @"The parameter group does not let you put %Q in log_line_prefix: '
                 || 'the parameter is either not modifiable or accepts only fixed values, and none of them carries %Q. '
                 || 'Without it a plan in the log has no query id to join on, and the stderr plan reader stores no plan at all from a prefix like this one. '
                 || 'The plan rows it does store keep no process id and no log time, so there is no other way to join a plan to its statement. '
                 || 'PostgreSQL 14 or later can list csvlog in log_destination, whose records carry the query id. '
                 || 'Nothing to change in log_line_prefix.'
        WHEN strpos(coalesce(p.line_prefix, ''), '%Q') > 0
            THEN 'log_line_prefix carries %Q, but not directly after [%p] as the last thing in the prefix, '
                 || 'followed by one space, or it does not start with %t or %m followed by a space or a colon, or it has a literal '
                 || 'bracket between the timestamp and [%p]. The stderr plan readers need a '
                 || 'leading timestamp with a space or a colon right after it, no bracket before the pid bracket (only the [local] that %r and %h write), '
                 || 'take the query id from the token right after the bracketed pid and need '
                 || 'LOG: right after it, so with %Q anywhere else, with text after it, or with no leading '
                 || 'timestamp, no plan is stored at all. Put %Q directly after [%p], as the last thing '
                 || 'in the prefix, followed by one space, and start the prefix with %t or %m followed by a space or a colon, for example '
                 || '''%m [%p] %Q ''; it is a dynamic parameter and needs no restart.'
        ELSE 'log_line_prefix does NOT carry %Q. auto_explain does not put a query identifier in the plan '
             || 'itself - the id appears ONLY in the log line prefix - so a plan read without it cannot be '
             || 'joined to the statement it belongs to, and the stderr plan readers store no plan at all. Add '
             || '%Q directly after [%p], as the last thing in the prefix and followed by one space, in log_line_prefix, for example ''%m [%p] %Q ''; it is a dynamic '
             || 'parameter and needs no restart.'
    END
FROM probe AS p

UNION ALL

SELECT
    'message_locale'::text,
    " + /* NOT gated on loaded, and for a stronger reason than plan_attribution's: lc_messages governs whether
       ANY of this product's log reads can find their anchor, and the deadlock read depends on it with no
       auto_explain in the picture at all. A locale that hides deadlocks is worth reporting on a server that
       will never load auto_explain.

       An unset locale reads as UNSATISFIED, which is the same direction the reader takes for a NULL: a
       precondition this cannot prove must not be presented as met. The detail arm says it is unknown rather
       than wrong, so the row does not overclaim in the other direction either - the extension_available
       convention, where a negative is inconclusive and says so. */ @"
    p.english_messages,
    CASE
        WHEN p.locale_unset THEN '(empty - the server takes its message language from its own environment)'
        ELSE p.message_locale
    END,
    CASE
        WHEN p.locale_unset
            THEN 'lc_messages is EMPTY, so PostgreSQL takes its message language from the server process''s '
                 || 'environment - which no SQL read can see. That makes this UNKNOWN, not wrong: the '
                 || 'messages may well be English. But every log read this product performs matches English '
                 || 'message text, so an empty deadlock or plan result from this target is an empty result '
                 || 'of unknown meaning rather than an answer. Set lc_messages = ''C'' to make it knowable; '
                 || 'it is a dynamic parameter and needs a reload, not a restart.'
        WHEN p.english_messages
            THEN 'PostgreSQL writes its messages untranslated under this locale, so the log reads that match '
                 || 'English message text can find their anchor. That is a precondition being met, not a '
                 || 'claim that anything was read. One limit on how far to trust this row: lc_messages is '
                 || 'overridable per role and per database, and a log entry is written in the language of '
                 || 'the backend that raised it, while this value is the one the monitoring connection '
                 || 'resolved. They are the same wherever the setting comes from postgresql.conf or from '
                 || 'nowhere, which is the ordinary case - but an override aimed at the monitoring role '
                 || 'alone would make this row agree with itself and not with the server.'
        ELSE 'PostgreSQL TRANSLATES its own messages under this locale, the severity label included - a '
             || 'German catalogue writes FEHLER: where an English one writes ERROR:. Every log read this '
             || 'product performs matches English message text, so on this target they find nothing. THE '
             || 'DEADLOCK READ IS THE DANGEROUS ONE: zero deadlocks is also the healthy answer, so a '
             || 'blinded read and a server that did not deadlock are indistinguishable - use '
             || 'pg_stat_database''s cumulative deadlock counter, which is a number rather than text, '
             || 'before believing an empty deadlock result from here. Plan capture has no error code to '
             || 'fall back on either: auto_explain writes at LOG level with SQLSTATE 00000, so there is no '
             || 'severity-independent anchor even under csvlog. Set lc_messages = ''C''; it is a dynamic '
             || 'parameter and needs a reload. One honest caveat: this reports what the product can '
             || 'CONFIRM, not a verdict on your build - a PostgreSQL compiled without NLS support writes '
             || 'English whatever this is set to, and SQL cannot see that.'
    END
FROM probe AS p

UNION ALL

SELECT
    'log_line_prefix_readable'::text,
    " + /* NOT gated on loaded, for message_locale's reason: the deadlock and log-event reads depend on the prefix with
       no auto_explain in the picture at all. */ @"
    p.prefix_readable OR p.csv_listed OR p.jsonlog_only,
    coalesce(p.line_prefix, '(unreadable)'),
    CASE
        " + /* #7292: the destination gate the detail text below has always described. */ @"
        WHEN p.csv_listed OR p.jsonlog_only
            THEN 'log_destination lists csvlog, or lists jsonlog without csvlog or stderr, so the log readers take '
                 || 'the process id and every other field from the structured log''s own columns and '
                 || 'log_line_prefix plays no part. '
                 || 'That is a precondition being met, not a claim that anything was read. The deadlock and plan '
                 || 'reads have no jsonlog route, though: they read csvlog or stderr only.'
        WHEN p.prefix_readable
            THEN 'log_line_prefix starts with a timestamp (%t or %m) followed by a space or a colon and carries the process id in brackets ([%p]), '
                 || 'which is the shape the stderr log readers understand. That is a precondition being met, not a '
                 || 'claim that anything was read. csvlog and jsonlog carry the process id in a column of their own '
                 || 'and do not depend on the prefix.'
        ELSE 'The stderr log readers cannot read this log_line_prefix, so every line written under it is dropped '
             || 'and an empty deadlock, plan or log-event result from this target means nothing. They need the '
             || 'prefix to start with a timestamp (%t or %m) followed by a space or a colon, and to carry the process id alone in brackets, as '
             || 'in ''%m [%p] ''. A timestamp with no space or colon right after it (''%t[%p] ''), an unbracketed %p (''%m %p '', ''%t %p:'') or a bracket that holds more than the pid '
             || '(''%t [%p-%l]'') is not read, and neither is a literal bracket between the timestamp and [%p] (''%m [%l] [%p] '', '
             || '''%m [%a] [%p] ''): the readers pass only the [local] that %r and %h write there. Change log_line_prefix to include [%p]; it is a dynamic parameter and '
             || 'needs a reload, not a restart. A target whose log_destination lists csvlog, or lists jsonlog without stderr, does not depend on it.'
    END
FROM probe AS p

UNION ALL

SELECT
    'log_capture'::text,
    " + /* #12102: ONE row for the self-hosted log read, naming every missing piece with its own fix line. The three pieces are
       independent (a collector that is on with a syslog destination, a readable destination with no grant), so the detail
       lists each one that fails rather than the first, and the operator fixes them in one pass. NOT gated on auto_explain
       being loaded, for message_locale's reason: the deadlock and log-event reads depend on all three with no auto_explain in
       the picture. No row at all on Aurora or RDS, where the log arrives through the provider's API and none of the three
       applies. logging_collector is restart-only; log_destination takes a reload; the grant takes neither. */ @"
    p.collector_on AND p.dest_readable AND p.read_file_granted,
    'logging_collector=' || coalesce(p.logging_collector, '(unreadable)')
        || '; log_destination=' || coalesce(nullif(p.log_dest, ''), '(unreadable)')
        || '; pg_read_file EXECUTE=' || CASE WHEN p.read_file_granted THEN 'granted' ELSE 'missing' END
        || '; pg_current_logfile EXECUTE=' || CASE WHEN p.current_logfile_granted THEN 'granted' ELSE 'missing' END,
    CASE
        WHEN p.collector_on AND p.dest_readable AND p.read_file_granted
            THEN 'logging_collector is on, log_destination lists stderr, csvlog or jsonlog, and the monitoring login can execute '
                 || 'pg_read_file(text, bigint, bigint). That is a precondition being met, not a claim that anything was read.'
                 || CASE WHEN NOT p.current_logfile_granted THEN ' ' || {{CURRENT_LOGFILE_ADVISORY}} ELSE '' END
        ELSE 'This self-hosted target cannot have its server log read, so the deadlock, plan and log-event reads have nothing to take. Missing: '
             || concat_ws(' ',
                  CASE WHEN NOT p.collector_on
                       THEN '(1) logging_collector is off, so the server writes no log file. Run ALTER SYSTEM SET logging_collector = on; '
                            || 'then restart PostgreSQL. The setting needs a restart, not a reload.' END,
                  CASE WHEN NOT p.dest_readable
                       THEN '(2) log_destination has none of stderr, csvlog or jsonlog. syslog and eventlog write where SQL cannot read. '
                            || 'Run ALTER SYSTEM SET log_destination = ''stderr''; then SELECT pg_reload_conf(). A reload is enough.' END,
                  CASE WHEN NOT p.read_file_granted
                       THEN '(3) the monitoring login cannot execute pg_read_file(text, bigint, bigint), which pg_monitor does not carry. '
                            || 'Run GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_file(text, bigint, bigint) TO ' || p.login_name || '.' END)
             || CASE WHEN NOT p.current_logfile_granted THEN ' ' || {{CURRENT_LOGFILE_ADVISORY}} ELSE '' END
    END
FROM probe AS p
WHERE p.self_hosted";

    public override string Name => "pg_plan_capture_readiness";

    public override string TargetTable => "pg_plan_capture_readiness";

    /// <summary>
    /// Every PostgreSQL target, standbys included. A replica can carry a different parameter group from its
    /// writer, and gating this to writers would hide precisely that divergence — which is the sort of thing
    /// nobody notices until they wonder why plans appear for one node and not another.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    /// <summary>
    /// #8912: how the <c>plan_attribution</c> detail opens on an Aurora target before PostgreSQL 14 (or with an unreadable version), where
    /// <c>log_line_prefix</c> cannot carry <c>%Q</c> and no csvlog query id exists. From PostgreSQL 14 the detail names the <c>log_destination</c>
    /// setting instead (#12048). It is the one spelling the SQL above and every reader of the stored row share, so a reader can tell an engine limit
    /// from a setting the operator can change without parsing the sentence after it.
    /// </summary>
    public const string AuroraPlanAttributionLimitPrefix = "Engine limit on Aurora PostgreSQL, not a setting you can change. ";

    /// <summary>
    /// #12102: the advisory (not a failure) for a login that cannot execute <c>pg_current_logfile(text)</c>. The log tail works
    /// without it and picks the file by modification time, so it never turns the facet unsatisfied. It names the login and
    /// the GRANT, and says what the grant buys: the file the server says it is writing, which the guess gets wrong for a
    /// <c>log_filename</c> pattern that does not sort by time.
    /// </summary>
    public const string CurrentLogFileAdvisorySql =
        "'Advisory: the monitoring login cannot execute pg_current_logfile(text), which pg_monitor carries, so the log read picks the file by '"
        + " || 'modification time instead of the file the server says it is writing. That is wrong for a log_filename pattern that does not sort by time. '"
        + " || 'Run GRANT EXECUTE ON FUNCTION pg_catalog.pg_current_logfile(text) TO ' || p.login_name || '.'";

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        /* #12102: the log_capture facet is judged for a self-hosted target only. */
        var selfHosted = !context.Target.IsAurora && !context.Target.IsAwsRds;
        return new(QueryText
            .Replace("{{IS_AURORA}}", context.Target.IsAurora ? "true" : "false", StringComparison.Ordinal)
            .Replace("{{IS_SELF_HOSTED}}", selfHosted ? "true" : "false", StringComparison.Ordinal)
            .Replace("{{CURRENT_LOGFILE_ADVISORY}}", CurrentLogFileAdvisorySql, StringComparison.Ordinal));
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("facet", CollectorColumnType.Varchar),
        new CollectorColumn("is_satisfied", CollectorColumnType.Boolean),
        new CollectorColumn("observed", CollectorColumnType.Varchar),
        new CollectorColumn("detail", CollectorColumnType.Varchar),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var facets = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            facets.Add(new Row(
                Facet: reader.GetString(0),
                /* A NULL is_satisfied cannot happen for these expressions, but reading it defensively costs
                   nothing and an unsatisfied default is the safe direction: claiming readiness we have not
                   proven is the failure mode that matters. */
                IsSatisfied: !reader.IsDBNull(1) && reader.GetBoolean(1),
                Observed: reader.IsDBNull(2) ? null : reader.GetString(2),
                Detail: reader.IsDBNull(3) ? null : reader.GetString(3)));
        }

        return facets;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas. Every facet is a current configuration state, not a counter — what matters is what the
           server is set to now, and the history exists so somebody can see when it changed. */
        writer
            .Value(row.Facet)
            .Value(row.IsSatisfied)
            .Value(row.Observed)
            .Value(row.Detail);
    }
}
