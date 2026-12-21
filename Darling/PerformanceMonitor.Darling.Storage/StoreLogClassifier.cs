/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text;
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Turns a slab of the managed store's OWN server log into a per-class census (#3021).
///
/// <para>High-volume classes are counted, not listed. About 1,100 <c>canceling statement due to user request</c> lines a
/// day are client <c>CommandTimeout</c> cancels the service's own hourly sweep produces (see
/// <see cref="StoreSelfMetrics.SweepTimeoutSeconds"/>). Listing them trains a reader to ignore the surface (the cry-wolf
/// failure #1852's <c>target_has_user_databases</c> exists to prevent), so only the rate matters, and only classes whose
/// individual instances are worth reading keep their text.</para>
///
/// <para>Nothing is dropped. Every entry lands in exactly one class, and an entry at WARNING or above that matches no rule
/// becomes <see cref="UnclassifiedClass"/> and KEEPS its text, so a rule this file forgot costs one row, never a missed
/// condition. An exclusion moves an entry into a named, COUNTED bucket, unlike #3014's defect (an exclusion that skipped a
/// whole file).</para>
///
/// <para>Exclusions read a CONSTRUCT, not a phrase (#3014). A rule matches only when the entry's SEVERITY is one the rule
/// names and its text sits at the position it names. The two EXCLUDING rules are also restricted to
/// <see cref="MatchKind.StartsWith"/>, because an over-broad exclusion fails toward a MISSED shape (#3036).
/// <see cref="MatchKind.Contains"/> is legal only on a RETAINED rule, and never claims a LOG line of statement logging, whose
/// message is SQL (#3944). <see cref="EveryExcludingRuleIsAnchoredAndSeverityScoped"/> is pinned by
/// <c>StoreLogClassifierTests</c>.</para>
///
/// <para>It reads neither the log's prefix nor its clock. The anchor is PostgreSQL's severity field: <c>elog.c</c> writes
/// <c>"%s:  "</c> (severity, colon, TWO spaces) right after whatever <c>log_line_prefix</c> rendered, including the <c>%Q</c>
/// form that puts a query id against the severity with no separator (<c>[1549] 322048460535975151ERROR:  ...</c>), the
/// shape that cost #3030 six days of silent zero capture. <c>%m</c> renders in <c>log_timezone</c>, which
/// <see cref="DarlingManagedPostgres"/> does not set (asserted by <c>DarlingManagedPostgresTests</c>), so the log stamps are
/// in the HOST's zone. The census bins on the sweep's own UTC capture instant. The raw line of a retained class keeps
/// PostgreSQL's stamp with only its SQL normalized (#3915, #3944). <c>PgDeadlockLogParser</c> needs the instant and so
/// refuses a zone it cannot verify.</para>
/// </summary>
public static class StoreLogClassifier
{
    /// <summary>Where a rule's text has to sit for the rule to match.</summary>
    public enum MatchKind
    {
        /// <summary>The severity alone decides; <see cref="Rule.Text"/> is empty.</summary>
        SeverityOnly,

        /// <summary>The message BEGINS with the rule's text. The only kind an excluding rule may use.</summary>
        StartsWith,

        /// <summary>The message contains the rule's text anywhere. Retained rules only.</summary>
        Contains,
    }

    /// <summary>
    /// One classification rule. <paramref name="Severities"/> is exact, case-sensitive membership against what
    /// <c>error_severity()</c> writes. <paramref name="Retained"/> decides whether the message and raw text are stored or
    /// only counted.
    /// </summary>
    /// <param name="EventClass">The stored class name, a consumer API, so add a class rather than redefining one.</param>
    /// <param name="Severities">The severities this rule may match, exactly. Never empty.</param>
    /// <param name="Match">Where <paramref name="Text"/> must sit.</param>
    /// <param name="Text">The message text the rule looks for, empty for <see cref="MatchKind.SeverityOnly"/>.</param>
    /// <param name="Retained">True to keep the message and the raw entry, false to count only.</param>
    /// <param name="Why">Why this class exists, in one line. Carried on the rule so the surface can say it.</param>
    public readonly record struct Rule(
        string EventClass,
        string[] Severities,
        MatchKind Match,
        string Text,
        bool Retained,
        string Why);

    /// <summary>The residue class: WARNING or above, matching no rule. RETAINED, which is what makes the
    /// rule table below an aid to reading rather than a filter.</summary>
    public const string UnclassifiedClass = "unclassified";

    /// <summary>Everything below WARNING that matches no rule — checkpoints, connection authorisations,
    /// continuous-aggregate refresh chatter. Counted, never retained.</summary>
    public const string RoutineClass = "routine";

    /// <summary>
    /// A statement that ran past the store's slow-statement line (#3899). Its message is the statement, so every run of one
    /// slow query groups into one row, and its DETAIL lines (bind parameters) are dropped rather than masked
    /// (<see cref="TrySanitizeSlowStatement"/>). The classifier reads no role, so an operator's store-wide
    /// <c>log_min_duration_statement</c> lands here too.
    /// </summary>
    public const string SlowStatementClass = "slow_statement";

    /// <summary>
    /// An <c>auto_explain</c> plan, kept as redacted JSON (#5097). <see cref="TrySanitizePlan"/> decides the class AFTER the
    /// <c>duration: </c> rule has matched, so it has no rule in <see cref="Rules"/>: a second <c>duration: </c> rule would move
    /// first-match ordering for every other duration line. It is in <see cref="ClassNames"/> so a window that saw none names it.
    /// </summary>
    public const string SlowPlanClass = "slow_plan";

    /// <summary>
    /// An autovacuum PostgreSQL cancelled because another session asked for a conflicting lock (#8814). Retained: the
    /// entry's CONTEXT names the relation, and a table whose autovacuum is cancelled again and again never finishes.
    /// </summary>
    public const string AutovacuumCancelClass = "autovacuum_cancel";

    /* The relation an autovacuum names in its CONTEXT's last line, database first (`automatic vacuum of table
       "darling.public.orders"`). */
    private static readonly Regex s_autovacuumTable = new(
        @"automatic vacuum of table ""([^""]+)""", RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));

    private static readonly Regex s_toastTable = new(
        @"^(?:(.+)\.)?pg_toast\.(pg_toast_[0-9]+)$", RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));

    private static readonly Regex s_toastContextRelation = new(
        @"\bpg_toast\.(pg_toast_[0-9]+)\b", RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));

    /// <summary>The prefix of an autovacuum cancel's grouping key. The relation its CONTEXT names follows it, so each
    /// relation is its own row (#8822).</summary>
    private const string AutovacuumCancelKeyPrefix = "canceling autovacuum task: ";

    /// <summary>
    /// A TOAST relation a cancel's CONTEXT names (<see cref="ToastRelationOf"/>): the database the log gives it, null
    /// when the log names none, and the relation's name (<c>pg_toast_17428</c>).
    /// </summary>
    public readonly record struct ToastRelationRef(string? Database, string Name)
    {
        /// <summary>The relation as the log writes it: <c>darling.pg_toast.pg_toast_17428</c>, or
        /// <c>pg_toast.pg_toast_17428</c> when the log gives no database.</summary>
        public string Qualified => Database is null ? "pg_toast." + Name : Database + ".pg_toast." + Name;
    }

    /// <summary>
    /// The TOAST relation a stored entry's CONTEXT names (<c>darling.pg_toast.pg_toast_17428</c> from <c>automatic
    /// vacuum of table "darling.pg_toast.pg_toast_17428"</c>), or null (#8814). PostgreSQL names it by number only, so the
    /// reader resolves it to its owning table from the catalog in the database the log names. A CONTEXT with no database
    /// keeps a null <see cref="ToastRelationRef.Database"/>.
    /// </summary>
    public static ToastRelationRef? ToastRelationOf(string? sample)
    {
        if (string.IsNullOrEmpty(sample))
        {
            return null;
        }

        try
        {
            var vacuum = s_autovacuumTable.Match(sample);
            if (vacuum.Success)
            {
                var table = s_toastTable.Match(vacuum.Groups[1].Value);
                return table.Success
                    ? new ToastRelationRef(table.Groups[1].Success ? table.Groups[1].Value : null, table.Groups[2].Value)
                    : null;
            }

            var context = s_toastContextRelation.Match(sample);
            return context.Success ? new ToastRelationRef(null, context.Groups[1].Value) : null;
        }
        catch (RegexMatchTimeoutException)
        {
            return null;
        }
    }

    /// <summary>An autovacuum cancel's grouping key (#8822): the relation its CONTEXT's <c>automatic vacuum of table</c>
    /// line names, database qualifier included, or null when the entry has no such line. Kept apart from
    /// <see cref="GroupingKeyOf"/>, which would blank the relation's number.</summary>
    private static string? AutovacuumCancelKeyOf(string maskedEntry)
    {
        try
        {
            var vacuum = s_autovacuumTable.Match(maskedEntry);
            return vacuum.Success ? AutovacuumCancelKeyPrefix + vacuum.Groups[1].Value : null;
        }
        catch (RegexMatchTimeoutException)
        {
            return null;
        }
    }

    /// <summary>The message a kept plan has when it could not be read whole (text format, cut by the entry cap
    /// or a read boundary, not JSON): every such plan is one row, whatever the statement was.</summary>
    public const string WithheldPlanMessage = "plan withheld";

    /// <summary>What a plan that parsed but is too large to keep holds in place of its JSON: the marker and the
    /// JSON's length in characters, never any of its content.</summary>
    public const string PlanTooLargeMarker = "plan too large to keep: ";

    /// <summary>What a kept statement reads as when it cannot be read to its end (cut at a cap or a read
    /// boundary, or opening a literal it never closes): the masking fails closed rather than trusting a mask
    /// that cannot know what the cut hid.</summary>
    public const string WithheldStatement = PgLogTextRedactor.WithheldStatement;

    /// <summary>What a kept entry reads as from its first line that opens no field this reader knows (#3996's
    /// review): a label a translated <c>lc_messages</c> wrote, or a line the server did not write. Such a line
    /// cannot be told apart as prose or as SQL, so it and the rest of the entry are withheld.</summary>
    public const string WithheldLines = "<lines withheld: a line here opens no field this reader recognizes, as a translated lc_messages writes>";

    /// <summary>
    /// How many DISTINCT retained messages one class may keep per capture before the rest fold into the class's count. A
    /// bound is needed: ad-hoc SQL against the store produces one distinct <c>ERROR</c> per typo. Reported as
    /// <c>groups_dropped</c> so the budget never evicts state silently.
    /// </summary>
    public const int MaxRetainedGroupsPerClass = 20;

    /// <summary>Cap on a stored message. Long enough for any message PostgreSQL writes.</summary>
    public const int MaxMessageLength = 2000;

    /// <summary>Cap on a stored raw entry, which carries the DETAIL/HINT/STATEMENT body with it.</summary>
    public const int MaxSampleLength = 8000;

    /// <summary>What <c>error_severity()</c> can write at the head of a NEW entry.</summary>
    public static readonly string[] PrimarySeverities =
        ["DEBUG", "LOG", "INFO", "NOTICE", "WARNING", "ERROR", "FATAL", "PANIC"];

    /// <summary>The fields PostgreSQL emits as their own prefixed lines BELOW an entry. Each belongs to the
    /// entry above it, so a line starting with one never starts a new entry, which also stops a <c>STATEMENT:</c> line echoing
    /// SQL that contains <c>ERROR:  </c> from reading as an error. <c>BACKTRACE</c> (<c>backtrace_functions</c>) is kept as
    /// written (#3996).</summary>
    public static readonly string[] ContinuationFields =
        ["DETAIL", "HINT", "QUERY", "CONTEXT", "STATEMENT", "LOCATION", "BACKTRACE"];

    private static readonly string[] Error = ["ERROR"];
    private static readonly string[] Fatal = ["FATAL"];
    private static readonly string[] Log = ["LOG"];
    private static readonly string[] Panic = ["PANIC"];

    /// <summary>
    /// The rule table, evaluated IN ORDER, first match wins. The severity-only <c>panic</c> rule sits BELOW
    /// <c>data_integrity</c> and <c>crash_recovery</c>, so <c>PANIC:  could not write to file</c> files as a disk problem.
    /// Both are retained, so order decides only the heading. The EXCLUDING rules cannot reach a PANIC: each names ERROR, FATAL
    /// or LOG, which <see cref="EveryExcludingRuleIsAnchoredAndSeverityScoped"/> pins.
    /// </summary>
    public static readonly Rule[] Rules =
    [
        /* Retained — a store complaining about its own storage is the reason to read this at all. The list
           is deliberately NOT exhaustive and does not need to be: an unrecognised corruption message is
           still retained under `unclassified`, so these entries buy a better heading, not visibility. Every
           one is Contains because PostgreSQL puts the relation, block or file first in several of them.

           Every rule's text in this table is a string PostgreSQL or TimescaleDB itself authors. None is an
           OS strerror reached through %m ("No space left on device", and whatever Windows says instead),
           because that text is platform- AND locale-dependent: a rule written against one host's wording is
           a rule that silently does not fire on the store this actually runs on. The disk-full case is
           covered by the PostgreSQL-authored message that wraps it, `could not extend file`, and by the
           retained residue for anything else. */
        new("data_integrity", ["WARNING", "ERROR", "FATAL", "PANIC"], MatchKind.Contains, "page verification failed", true,
            "the store's own pages did not verify - a checksum or corruption complaint about its data"),
        new("data_integrity", ["WARNING", "ERROR", "FATAL", "PANIC"], MatchKind.Contains, "invalid page", true,
            "the store's own pages did not verify - a checksum or corruption complaint about its data"),
        new("data_integrity", ["WARNING", "ERROR", "FATAL", "PANIC"], MatchKind.Contains, "chunk number", true,
            "a TOAST chunk the store expected is missing or unexpected - large-value corruption"),
        new("data_integrity", ["WARNING", "ERROR", "FATAL", "PANIC"], MatchKind.Contains, "could not read block", true,
            "the store could not read its own data - a disk or file problem"),
        new("data_integrity", ["WARNING", "ERROR", "FATAL", "PANIC"], MatchKind.Contains, "could not write block", true,
            "the store could not write its own data - a disk or file problem"),
        new("data_integrity", ["WARNING", "ERROR", "FATAL", "PANIC"], MatchKind.Contains, "could not fsync", true,
            "the store could not flush its own writes - a disk problem, and the one PostgreSQL panics on"),
        new("data_integrity", ["WARNING", "ERROR", "FATAL", "PANIC"], MatchKind.Contains, "could not extend file", true,
            "the store could not grow a file - almost always the volume is full"),

        /* Retained - the store restarting uncleanly is the largest single fact this source can report, and
           nothing else in the product notices it: the service reconnects, collection resumes, and the only
           record that the store lost its memory state is these lines. */
        new("crash_recovery", Log, MatchKind.StartsWith, "database system was not properly shut down", true,
            "the store came up from an unclean shutdown and ran recovery"),
        new("crash_recovery", Log, MatchKind.StartsWith, "database system was interrupted", true,
            "the store came up from an unclean shutdown and ran recovery"),
        new("crash_recovery", Log, MatchKind.StartsWith, "all server processes terminated", true,
            "a backend crash took the whole store down and it reinitialised"),
        new("crash_recovery", Log, MatchKind.StartsWith, "terminating any other active server processes", true,
            "a backend crash took the whole store down and it reinitialised"),
        new("crash_recovery", Log, MatchKind.StartsWith, "server process (PID", true,
            "a backend died on a signal or exception rather than exiting"),
        new("crash_recovery", Fatal, MatchKind.StartsWith, "the database system is in recovery mode", true,
            "the service reached the store while it was still recovering"),
        /* Sits HERE and not in admin_termination, which is the reason that rule names the whole
           administrative phrase rather than the word `terminating`: this message is a crash, its wording
           begins identically, and a floor rule anchored on the shorter prefix would have counted the
           clearest crash signal the store can emit as expected job churn. */
        new("crash_recovery", Fatal, MatchKind.StartsWith, "terminating connection because of crash of another server process", true,
            "a backend crash took every other connection down with it"),

        /* Retained, and Contains because TimescaleDB embeds it: `failed to launch job 42 "Compression
           Policy [42]": out of background workers`. This is the silent compression-stopper - the store's
           archival tier simply stops advancing, and the only place it is ever said out loud is here. */
        new("worker_slots_exhausted", ["WARNING", "ERROR", "LOG", "FATAL"], MatchKind.Contains, "out of background worker", true,
            "a background job could not start because the store had no worker slot left"),

        /* Retained - the store deadlocking against ITSELF, which is a different fact from any monitored
           target's deadlock and is stored nowhere else. The DETAIL body rides along in the raw entry. */
        new("deadlock", Error, MatchKind.StartsWith, "deadlock detected", true,
            "two of the store's own sessions deadlocked against each other"),

        /* Retained - the convoy signature. 71 in the production day that sized this, clustered inside the
           refresh windows rather than spread across them, which is exactly the shape a count-only class
           would render invisible. Fixed message text, so retaining it costs one row per capture. */
        new("client_connection_lost", Fatal, MatchKind.StartsWith, "connection to client lost", true,
            "a backend found the service gone mid-statement - the store's half of a torn connection"),
        new("client_connection_lost", Log, MatchKind.StartsWith, "could not receive data from client", true,
            "a backend found the service gone mid-statement - the store's half of a torn connection"),
        new("client_connection_lost", Log, MatchKind.StartsWith, "unexpected EOF on client connection", true,
            "a backend found the service gone mid-statement - the store's half of a torn connection"),

        /* Retained despite being a cancel, because it is RARE (a handful a day) and because the entry's
           STATEMENT continuation names the query that ran out of budget - which is the actionable half and
           is thrown away by a count. Distinct from the user-request cancel below: this one means the STORE
           enforced its own limit, not that the client gave up. */
        new("statement_timeout", Error, MatchKind.StartsWith, "canceling statement due to statement timeout", true,
            "a statement hit the store's own statement_timeout"),
        new("lock_timeout", Error, MatchKind.StartsWith, "canceling statement due to lock timeout", true,
            "a statement hit the store's own lock_timeout waiting for a lock"),

        /* Counted (#9439) - log_lock_waits' own lines: `process 123 still waiting for ShareLock on ... after 1000.1 ms`, and the
           `acquired`, `avoided deadlock` and `detected deadlock` lines that end or continue the same wait. They are the only LOG
           messages PostgreSQL begins with `process `. One wait leaves two or more of them, so the count is lines, not waits. The waits
           themselves (who waited, behind whom, on what, how long) are kept as rows by StoreLockWaits.Parse, which get_store_lock_waits
           reads, so this class is only the rate. */
        new("lock_wait", Log, MatchKind.StartsWith, "process ", false,
            "log_lock_waits wrote a line for a session that waited on a lock past deadlock_timeout, one line when it was still waiting and one when it got the lock - get_store_lock_waits lists the waits with who held the lock"),

        /* Retained (#8814) - PostgreSQL cancels a plain autovacuum when another session asks for a lock that conflicts
           with it, which a schema upgrade or a manual VACUUM does. One is routine after a restart, so it is not a
           shape nobody anticipated. It is retained and not counted alone because the relation its CONTEXT names is the
           useful part: a table whose autovacuum is cancelled again and again never finishes (#5594). */
        new("autovacuum_cancel", Error, MatchKind.StartsWith, "canceling autovacuum task", true,
            "an autovacuum was cancelled because another session wanted a conflicting lock - routine after an upgrade, but a table cancelled again and again never finishes; the CONTEXT names the relation"),

        /* Retained (#3899) - a statement that ran past the slow-statement line provisioning sets on the viewer
           and mcp roles (a third of their statement_timeout, DarlingManagedRoles.SlowStatementThresholdMs), or
           past any line an operator sets. PostgreSQL writes it as LOG with the duration first and the statement
           after, on the same line and the tab-indented continuation lines below it. Retained for the reason
           statement_timeout is: the text is what makes one actionable, and a count throws it away. Its text is
           rewritten before it is kept (SlowStatementClass says how and why). A duration line that names no
           statement is counted as routine instead (log_duration's bare one), except auto_explain's plan head
           (`duration: N ms  plan:`): the same rule claims it, and MaskRetained keeps it as SlowPlanClass when
           the plan parses as JSON (Query Text and bind values removed, literals masked), or as its head alone
           when it does not. Its Query Text is verbatim, so raw plan text is never kept. */
        new(SlowStatementClass, Log, MatchKind.StartsWith, "duration: ", true,
            "a statement ran past the store's slow-statement line (a third of the viewer and mcp roles' statement_timeout) - kept as the statement, comments stripped, literals masked, bind parameters dropped"),

        /* EXCLUDING - the ~1,100/day floor. StartsWith and ERROR-scoped, so it cannot reach a FATAL or a
           PANIC and cannot match a message that merely mentions a cancel. */
        new("user_request_cancel", Error, MatchKind.StartsWith, "canceling statement due to user request", false,
            "the store's rendering of a client-side CommandTimeout cancel - expected, and the ordinary floor"),

        /* EXCLUDING - the ~190/day floor from job churn and service restarts. Three separate texts rather
           than one loose `terminating` prefix, because `terminating connection because of crash of another
           server process` is NOT administrative and must stay in crash_recovery's reach, not here. */
        new("admin_termination", Fatal, MatchKind.StartsWith, "terminating background worker", false,
            "a background worker was told to stop - job churn and service restarts, expected"),
        new("admin_termination", Fatal, MatchKind.StartsWith, "terminating connection due to administrator command", false,
            "a connection was told to stop - job churn and service restarts, expected"),
        new("admin_termination", Fatal, MatchKind.StartsWith, "terminating autovacuum process due to administrator command", false,
            "an autovacuum worker was told to stop - job churn and service restarts, expected"),

        /* EXCLUDING (#8814) - a client that connects while the store is stopping reads this FATAL. The service stops
           its own store with a fast shutdown whenever it stops, so every upgrade or restart writes it, and it
           belongs with the other restart messages above rather than in `unclassified`, which is for shapes nobody
           anticipated. FATAL-scoped and anchored at the start, like its neighbours. As with every text here it is
           PostgreSQL's English wording, which the managed store pins with lc_messages = 'C'. */
        new("shutdown_in_progress", Fatal, MatchKind.StartsWith, "the database system is shutting down", false,
            "a client reached the store while it was stopping - every service restart writes it, expected"),

        /* EXCLUDING (#9577) - the startup twin of the shutdown line above: a client that connects while the store is
           starting (recovery, or the first seconds after a restart) reads this FATAL. Every managed store restart
           writes it, once for each connection attempt made before the store accepts them, so it is counted under its
           own class rather than left in `unclassified`. FATAL-scoped and anchored at the start, like its twin. */
        new("startup_in_progress", Fatal, MatchKind.StartsWith, "the database system is starting up", false,
            "a client reached the store while it was starting - every managed store restart writes it, expected"),

        /* EXCLUDING (#9515) - TimescaleDB's WARNING when a hypertable is created on a `timestamp without time zone`
           column. The store keeps UTC in plain `timestamp` columns on purpose, so the HINT that follows (use TIMESTAMPTZ)
           does not apply, and every migration that creates a hypertable writes the pair once per time column. The HINT
           is a continuation line of this entry, so it is counted with it and never shows up alone. WARNING-scoped and
           anchored at the start of the message, so an ERROR that mentions the type is not filed here. */
        new("timescale_timestamp_column", ["WARNING"], MatchKind.StartsWith, "column type \"timestamp without time zone\" used for", false,
            "TimescaleDB's note that a hypertable time column is a plain timestamp - the store keeps UTC without a zone on purpose, expected after every upgrade"),

        /* EXCLUDING - the Windows fork-emulation artifact, ~170-290/day, auto-retried by PostgreSQL itself
           and documented at length behind the 1 GB shared_buffers cap (#1559, pgsql-bugs BUG #14050 /
           #18954). NAMED and counted rather than deleted, so "we are ignoring this" is a number on the
           surface instead of a decision buried in a filter. LOG-scoped and StartsWith, so an ERROR or PANIC
           that mentions shared memory - the case where it is no longer benign - is not swallowed by it. */
        new("shared_memory_reservation_retry", Log, MatchKind.StartsWith, "could not reserve shared memory region", false,
            "the Windows fork-emulation ASLR retry - PostgreSQL retries it itself, and it is benign"),

        /* Retained (#6647) - TimescaleDB's WARNING when a chunk compressed to a LARGER size than it started: a tiny chunk
           (48 KB before, 64 KB after) pays the compressed format's fixed overhead. Benign, and the one to read for what it
           names: its HINT carries the hypertable, so the text is kept rather than counted. WARNING-scoped and anchored at
           the start of the message, so an ERROR that mentions compression is not filed here. */
        new("compression_ratio_warning", ["WARNING"], MatchKind.StartsWith, "poor compression ratio detected for chunk", true,
            "TimescaleDB compressed a chunk to a larger size than it started - usually a tiny chunk, benign; the HINT names the hypertable"),

        /* Retained, severity alone. Anything that panicked and did not name a storage problem above. */
        new("panic", Panic, MatchKind.SeverityOnly, "", true,
            "the store panicked and restarted every backend"),
    ];

    /// <summary>One classified entry, before grouping.</summary>
    /// <param name="EventClass">The matched class.</param>
    /// <param name="Severity">What <c>error_severity()</c> wrote.</param>
    /// <param name="Message">For a retained class the grouping key (<see cref="GroupingKeyOf"/>, a slow statement's is its
    /// normalized statement), capped. For a counted class the message itself, which nothing stores.</param>
    /// <param name="RawText">The entry's own lines, continuations included, capped, with the SQL in them normalized
    /// (<see cref="MaskEntry"/>, #3915, #3944): the viewer and mcp roles read the store log through <c>get_store_log</c> and an
    /// ERROR's STATEMENT line carries whatever the failed statement carried, a password included.</param>
    /// <param name="Retained">Whether the matched rule keeps text.</param>
    public readonly record struct Entry(
        string EventClass,
        string Severity,
        string Message,
        string RawText,
        bool Retained);

    /// <summary>One stored row: a class, a severity, how many of them, and — for a retained class — the
    /// message's grouping key and the first entry of the group as its sample.</summary>
    public readonly record struct Group(
        string EventClass,
        string Severity,
        int Occurrences,
        string? MessageText,
        string? SampleLine);

    /// <summary>
    /// What one read of the log produced. <paramref name="GroupsDropped"/> counts distinct retained messages past
    /// <see cref="MaxRetainedGroupsPerClass"/>, folded into their class's count.
    /// </summary>
    public readonly record struct Census(
        IReadOnlyList<Group> Groups,
        int LinesRead,
        int EntriesRead,
        int ContinuationLines,
        int GroupsDropped);

    /// <summary>
    /// The retained-message budget of ONE capture of ONE file, carried across its slabs (#8904). Without it every slab would
    /// restart the budget, keeping <see cref="MaxRetainedGroupsPerClass"/> messages a class per slab and counting a message
    /// folded in two slabs twice. Holds only keys, never slab text.
    /// </summary>
    public sealed class CaptureBudget
    {
        internal HashSet<(string Class, string Severity, string? Message)> Kept { get; } = [];

        internal Dictionary<string, int> PerClass { get; } = new(StringComparer.Ordinal);

        internal HashSet<(string Class, string Severity, string? Message)> Folded { get; } = [];
    }

    /// <summary>
    /// The invariant behind every excluding rule: it names its severities explicitly and anchors its text at the START of
    /// the message. Exported so the pin asserts the shipped table. An excluding rule added with
    /// <see cref="MatchKind.Contains"/> is how a real shape becomes invisible.
    /// </summary>
    public static bool EveryExcludingRuleIsAnchoredAndSeverityScoped()
    {
        foreach (var rule in Rules)
        {
            if (rule.Retained)
            {
                continue;
            }

            if (rule.Match != MatchKind.StartsWith || rule.Severities.Length == 0 || rule.Text.Length == 0)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// The second invariant, ORDER-INDEPENDENT: no excluding rule's text may be a prefix of a retained rule's text at a
    /// severity they share. <c>admin_termination</c> excludes <c>terminating connection due to administrator command</c> and
    /// <c>crash_recovery</c> retains <c>terminating connection because of crash of another server process</c>. Shortening the
    /// excluding rule to <c>terminating connection</c> stays anchored and severity-scoped and classifies correctly only while
    /// the retained rule sits above it, which a re-sort breaks. Returns the offending pair.
    /// <para>It compares STARTS-WITH texts only. A retained <see cref="MatchKind.Contains"/> rule's population is not
    /// decidable from two strings, and its mistakes add visibility rather than remove it.</para>
    /// </summary>
    public static IReadOnlyList<string> ExcludingRulesThatCouldShadowARetainedRule()
    {
        var offenders = new List<string>();

        foreach (var excluding in Rules)
        {
            if (excluding.Retained || excluding.Match != MatchKind.StartsWith)
            {
                continue;
            }

            foreach (var retained in Rules)
            {
                if (!retained.Retained || retained.Match != MatchKind.StartsWith)
                {
                    continue;
                }

                if (!retained.Text.StartsWith(excluding.Text, StringComparison.Ordinal))
                {
                    continue;
                }

                foreach (var severity in excluding.Severities)
                {
                    if (Array.IndexOf(retained.Severities, severity) >= 0)
                    {
                        offenders.Add($"{excluding.EventClass} ('{excluding.Text}') can shadow "
                            + $"{retained.EventClass} ('{retained.Text}') at {severity}");
                        break;
                    }
                }
            }
        }

        return offenders;
    }

    /// <summary>
    /// Splits a slab of log text into entries, classifies each, and groups them for storage. Every line in
    /// <paramref name="slab"/> is assumed COMPLETE: <see cref="StoreLogSlab"/> never advances a read marker past the slab's
    /// last newline. A trailing line with no newline is still classified, because a fixture legitimately ends that way.
    /// </summary>
    public static Census Classify(string? slab, bool detailInEnglish = true, CaptureBudget? budget = null, bool lastLineCut = false)
    {
        var entries = new List<Entry>();
        var lines = 0;
        var continuations = 0;

        if (!string.IsNullOrEmpty(slab))
        {
            /* Split on '\n' and strip a trailing '\r' rather than splitting on Environment.NewLine or on
               "\r\n": the store runs on Windows and PostgreSQL's logging collector opens the file in the
               platform's default translation mode, so the same server writes '\n' on one host and '\r\n' on
               another, and a slab can hold both across a rotation. Splitting on the one byte both forms end
               with is the only form that reads either. */
            var start = 0;
            string? currentSeverity = null;
            string? currentMessage = null;
            var currentRaw = new StringBuilder();

            void Flush(bool cut = false)
            {
                if (currentSeverity is null || currentMessage is null)
                {
                    return;
                }

                var (eventClass, retained) = Match(currentSeverity, currentMessage);
                var message = currentMessage;
                var raw = currentRaw.ToString();
                if (retained)
                {
                    (eventClass, retained, message, raw) = MaskRetained(eventClass, currentMessage, raw, cut: cut, detailInEnglish: detailInEnglish);
                }

                entries.Add(new Entry(
                    EventClass: eventClass,
                    Severity: currentSeverity,
                    Message: Cap(message, MaxMessageLength),
                    RawText: Cap(raw, MaxSampleLength),
                    Retained: retained));

                currentSeverity = null;
                currentMessage = null;
                currentRaw.Clear();
            }

            while (start <= slab.Length)
            {
                var newline = slab.IndexOf('\n', start);
                var end = newline < 0 ? slab.Length : newline;
                var line = slab.AsSpan(start, end - start);
                if (line.Length > 0 && line[^1] == '\r')
                {
                    line = line[..^1];
                }

                start = newline < 0 ? slab.Length + 1 : newline + 1;

                if (line.Length == 0)
                {
                    continue;
                }

                lines++;

                /* A line that starts with a TAB is PostgreSQL's rendering of an embedded newline, so it
                   continues the entry above it whatever it contains: a statement line holding the text
                   `ERROR:  ` inside a literal must not open an entry of its own, which would then be stored
                   without passing the masking below (#3915's review). A new entry never starts with a tab:
                   log_line_prefix renders first, and with an empty prefix the severity does. */
                var field = line[0] == '\t' ? default : FindField(line);

                if (field.Kind == FieldKind.Primary)
                {
                    Flush();
                    currentSeverity = field.Name;
                    currentMessage = line[field.MessageStart..].ToString();
                    currentRaw.Append(line);
                }
                else if (currentSeverity is not null)
                {
                    /* A continuation field, or a bare line: PostgreSQL renders an embedded newline in a
                       message as newline-plus-tab, so a multi-line statement arrives as tab-indented lines
                       with no field of their own. Either way it belongs to the entry above it. So does a line
                       whose field this reader does not know (a translated label, #3996's review): it opens no
                       entry, and MaskEntry withholds it and what follows it. */
                    continuations++;
                    currentRaw.Append('\n').Append(line);
                }
                else
                {
                    /* A continuation with no entry above it in THIS slab: the entry it belongs to was
                       classified by the previous read. Counted as a continuation so lines_read and
                       entries_read still reconcile, and otherwise ignored - re-opening it as an entry of its
                       own would invent a severity the server never wrote. */
                    continuations++;
                }
            }

            /* The entry still open here holds the slab's last line, so it is the one a cut line can leave unfinished. */
            Flush(lastLineCut);
        }

        return new Census(
            Groups: GroupEntries(entries, budget ?? new CaptureBudget(), out var dropped),
            LinesRead: lines,
            EntriesRead: entries.Count,
            ContinuationLines: continuations,
            GroupsDropped: dropped);
    }

    /// <summary>
    /// Groups classified entries into stored rows. A retained class groups by its message's grouping key (the same error for
    /// two values is one row, a novel message is its own). An excluded class groups by class and severity alone, with no text.
    /// </summary>
    private static List<Group> GroupEntries(List<Entry> entries, CaptureBudget budget, out int dropped)
    {
        var counts = new Dictionary<(string Class, string Severity, string? Message), (int Count, string? Sample)>();
        var perClass = budget.PerClass;
        var order = new List<(string Class, string Severity, string? Message)>();

        /* Which over-budget MESSAGES have already been folded. Needed because a folded message's own key is
           never inserted into `counts` — only the untexted fold row is — so every repeat of it re-enters the
           budget branch below. Counting those repeats would report an operator's ONE retried typo as five
           hundred distinct messages folded, which is the opposite of what this figure is documented to mean
           in three places (this struct, CaptureSummary.MessagesFolded, and the sentence get_store_log
           renders) and would read to a human as five hundred separate problems. */
        var folded = budget.Folded;
        dropped = 0;

        foreach (var entry in entries)
        {
            var message = entry.Retained ? entry.Message : null;
            var key = (entry.EventClass, entry.Severity, message);

            if (counts.TryGetValue(key, out var existing))
            {
                counts[key] = (existing.Count + 1, existing.Sample);
                continue;
            }

            if (entry.Retained)
            {
                perClass.TryGetValue(entry.EventClass, out var distinct);

                /* A message an earlier slab of this capture kept is already inside the budget: it adds its
                   occurrences here as a row of its own (the store sums them) and spends no new place. */
                if (!budget.Kept.Contains(key) && distinct >= MaxRetainedGroupsPerClass)
                {
                    /* Past the budget: fold into the class's untexted row so the OCCURRENCE is never lost,
                       and report the fold ONCE PER DISTINCT MESSAGE, not once per occurrence of it. */
                    if (folded.Add(key))
                    {
                        dropped++;
                    }

                    var foldKey = (entry.EventClass, entry.Severity, (string?)null);
                    if (counts.TryGetValue(foldKey, out var fold))
                    {
                        counts[foldKey] = (fold.Count + 1, fold.Sample);
                    }
                    else
                    {
                        counts[foldKey] = (1, null);
                        order.Add(foldKey);
                    }

                    continue;
                }

                if (budget.Kept.Add(key))
                {
                    perClass[entry.EventClass] = distinct + 1;
                }
            }

            counts[key] = (1, entry.Retained ? entry.RawText : null);
            order.Add(key);
        }

        var groups = new List<Group>(order.Count);
        foreach (var key in order)
        {
            var (count, sample) = counts[key];
            groups.Add(new Group(key.Class, key.Severity, count, key.Message, sample));
        }

        return groups;
    }

    /* PostgreSQL's statement logging, which writes SQL where a message stands: log_statement's `statement: ` and
       `execute <name>: `, and log_min_duration_statement's `duration: N ms  statement: ` with its parse, bind and
       execute kinds. */
    private static readonly Regex s_statementLogHead = new(
        @"^(?:statement: |execute |duration: )",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>Whether an entry's message is a line of statement logging, whose text is SQL rather than
    /// prose.</summary>
    private static bool IsStatementLog(string severity, string message) =>
        severity == "LOG" && s_statementLogHead.IsMatch(message);

    /// <summary>The first rule whose severity and text both match, else the two defaults. A
    /// <see cref="MatchKind.Contains"/> rule never claims a LOG line of statement logging (#3944's review): its
    /// text would be matching the logged statement, a retained class keeps the entry's message as written, and that
    /// message is SQL, so only the slow-statement rule, which normalizes it, may claim one.</summary>
    private static (string EventClass, bool Retained) Match(string severity, string message)
    {
        var statementLog = IsStatementLog(severity, message);
        foreach (var rule in Rules)
        {
            if (Array.IndexOf(rule.Severities, severity) < 0)
            {
                continue;
            }

            var matched = rule.Match switch
            {
                MatchKind.SeverityOnly => true,
                MatchKind.StartsWith => message.StartsWith(rule.Text, StringComparison.Ordinal),
                MatchKind.Contains => !statementLog && message.Contains(rule.Text, StringComparison.Ordinal),
                _ => false,
            };

            if (matched)
            {
                return (rule.EventClass, rule.Retained);
            }
        }

        /* The default that makes the table above an aid rather than a filter. WARNING and above keeps its
           text; below it is chatter. */
        return IsAtLeastWarning(severity)
            ? (UnclassifiedClass, true)
            : (RoutineClass, false);
    }

    /// <summary>Whether a severity is one a reader wants to see an unrecognised message from.</summary>
    public static bool IsAtLeastWarning(string? severity) =>
        severity is "WARNING" or "ERROR" or "FATAL" or "PANIC";

    /// <summary>
    /// Every class this classifier can emit, in the order it decides them, the two defaults last. DERIVED from
    /// <see cref="Rules"/> so the read surface never describes a class set the classifier lacks.
    /// </summary>
    public static IReadOnlyList<string> ClassNames { get; } = BuildClassNames();

    private static string[] BuildClassNames()
    {
        var names = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var rule in Rules)
        {
            if (seen.Add(rule.EventClass))
            {
                names.Add(rule.EventClass);
            }
        }

        /* Decided by TrySanitizePlan, not by a rule (see SlowPlanClass), so it is added here. */
        names.Add(SlowPlanClass);
        names.Add(UnclassifiedClass);
        names.Add(RoutineClass);
        return [.. names];
    }

    /// <summary>
    /// Whether a class keeps its message and one entry, or is counted only. <see cref="UnclassifiedClass"/> is retained, which
    /// makes the rule table an aid rather than a filter, and <see cref="RoutineClass"/> is not.
    /// </summary>
    public static bool IsRetainedClass(string? eventClass)
    {
        if (string.Equals(eventClass, UnclassifiedClass, StringComparison.Ordinal))
        {
            return true;
        }

        if (string.Equals(eventClass, RoutineClass, StringComparison.Ordinal))
        {
            return false;
        }

        if (string.Equals(eventClass, SlowPlanClass, StringComparison.Ordinal))
        {
            return true;
        }

        foreach (var rule in Rules)
        {
            if (string.Equals(rule.EventClass, eventClass, StringComparison.Ordinal))
            {
                return rule.Retained;
            }
        }

        return false;
    }

    /// <summary>Why a class exists, in one line — the rule's own <see cref="Rule.Why"/>, so the surface and
    /// the classifier cannot disagree about what a class means.</summary>
    public static string WhyFor(string? eventClass)
    {
        if (string.Equals(eventClass, UnclassifiedClass, StringComparison.Ordinal))
        {
            return "a WARNING or worse that no rule recognises - kept with its text on purpose, so a shape "
                + "nobody anticipated is visible rather than filtered";
        }

        if (string.Equals(eventClass, SlowPlanClass, StringComparison.Ordinal))
        {
            return "an auto_explain plan - kept as redacted JSON (statement text and bind values removed, literals "
                + "masked), one row per plan (runs with the same plan and estimates share a row); a plan that could not be read whole keeps only its duration line";
        }

        if (string.Equals(eventClass, RoutineClass, StringComparison.Ordinal))
        {
            return "everything below WARNING that no rule names - checkpoints, connection authorisations, "
                + "continuous-aggregate refresh chatter";
        }

        foreach (var rule in Rules)
        {
            if (string.Equals(rule.EventClass, eventClass, StringComparison.Ordinal))
            {
                return rule.Why;
            }
        }

        return "a class this build's classifier does not name - the store was written by a newer build";
    }

    private enum FieldKind
    {
        None,
        Primary,
        Continuation,
    }

    private readonly record struct Field(FieldKind Kind, string Name, int MessageStart);

    /// <summary>
    /// The field <see cref="FindField"/> reads on a line, for a reader that walks entries itself (#9439): whether it is a
    /// primary severity (the line opens an entry), its name, where its label starts (the text before is the log prefix) and
    /// where its message starts. False when the line opens no field this reader knows.
    /// </summary>
    internal static bool TryReadField(ReadOnlySpan<char> line, out bool primary, out string name, out int labelStart, out int messageStart)
    {
        var field = FindField(line);
        primary = field.Kind == FieldKind.Primary;
        name = field.Name ?? string.Empty;
        messageStart = field.MessageStart;
        labelStart = field.Kind == FieldKind.None ? 0 : field.MessageStart - 3 - name.Length;
        return field.Kind != FieldKind.None;
    }

    /// <summary>
    /// The line's field: the label the line's FIRST label-shaped colon ends, when that label is a severity or continuation
    /// field this reader knows, and where its message starts.
    ///
    /// <para>First, not any: a <c>STATEMENT:  </c> line echoing SQL that contains <c>ERROR:  </c> would otherwise read as an
    /// error of its own. First label of any language, not the first this reader knows (#3996): under a translated
    /// <c>lc_messages</c> the line's own label (<c>SENTENCIA:  </c>) is not in the lists, and the earliest KNOWN token was
    /// <c>ERROR:  </c> inside the statement's literal. The field is decided at the first colon that ends a label in any
    /// catalogue PostgreSQL 18 ships (<see cref="IsLabelColon"/>), and a line whose first label is none of these opens no
    /// field, so <see cref="MaskEntry"/> withholds it (fail closed). The prefix's own colons are not label-shaped. The cost
    /// is a prefix with a label-shaped colon ahead of the severity (an application_name ending <c>:  </c> under
    /// <c>%a</c>): its lines open nothing, because they cannot be told from a translated label with SQL after it.</para>
    ///
    /// <para>The separator is exactly <c>":  "</c>, colon and TWO spaces, what <c>elog.c</c>'s <c>"%s:  "</c> writes. A role
    /// literally named <c>ERROR</c> under <c>%u@%d</c> puts <c>ERROR@</c> in the line and cannot match.</para>
    /// </summary>
    private static Field FindField(ReadOnlySpan<char> line)
    {
        var colon = line.IndexOf(':');
        while (colon >= 0 && !IsLabelColon(line, colon))
        {
            var next = line[(colon + 1)..].IndexOf(':');
            colon = next < 0 ? -1 : colon + 1 + next;
        }

        if (colon < 0 || !line[colon..].StartsWith(":  ", StringComparison.Ordinal))
        {
            return default;
        }

        foreach (var name in PrimarySeverities)
        {
            if (EndsAt(line, name, colon))
            {
                return IsRefusedBySecondLabel(line, colon - name.Length, name, colon)
                    ? default
                    : new Field(FieldKind.Primary, name, colon + 3);
            }
        }

        foreach (var name in ContinuationFields)
        {
            if (EndsAt(line, name, colon))
            {
                return IsRefusedBySecondLabel(line, colon - name.Length, name, colon)
                    ? default
                    : new Field(FieldKind.Continuation, name, colon + 3);
            }
        }

        return default;
    }

    /// <summary>The most bytes PostgreSQL keeps of <c>application_name</c>: <c>NAMEDATALEN</c> (64) minus the
    /// terminator. A forged label can therefore sit no more than this many characters into the field, plus one
    /// for the separator the prefix renders after it.</summary>
    private const int MaxApplicationNameBytes = 63;

    /// <summary>Every label <see cref="FindNextKnownLabel"/> looks for as M2 (the bounded refusal rule below):
    /// the severities, the DEBUG levels <see cref="PrimarySeverities"/> collapses to one name, and the
    /// continuation fields — the same alternation <see cref="PgLogEntryAssembler"/>'s own label group uses.</summary>
    private static readonly string[] RefusalLabels =
        [.. PrimarySeverities, "DEBUG1", "DEBUG2", "DEBUG3", "DEBUG4", "DEBUG5", .. ContinuationFields];

    /// <summary>
    /// Whether the label found at <paramref name="colon"/> (named <paramref name="name"/>, starting at
    /// <paramref name="nameStart"/>) is a forgery ahead of the line's REAL label: a bounded refusal rule (#4501), narrowed by
    /// the same-severity exception below.
    ///
    /// <para>Only <c>application_name</c>, the one client-chosen field between the pid and the severity in the Darling-managed
    /// prefix (<c>'%m [%p] %a '</c>), can forge. A name that renders <c>&lt;LABEL&gt;:  </c> makes <see cref="FindField"/>
    /// read it as the line's field. PostgreSQL bounds a name to <see cref="MaxApplicationNameBytes"/> bytes of printable
    /// ASCII 0x20-0x7E (<c>pg_clean_ascii</c>), so a second known label within that many such characters, separated by the
    /// prefix's own space, is ambiguous (it could be a genuine name ending in one) and is refused. A refused line ends the
    /// open entry and its tab-continuation lines do not attach.</para>
    ///
    /// <para>When the two labels name the SAME severity (<c>psql ERROR:  ERROR:  x</c> from <c>RAISE EXCEPTION 'ERROR:  x'</c>)
    /// the line reads the same either way, so it is kept with the first label's severity. Agreement is widened to the error
    /// class: <c>ERROR</c>, <c>FATAL</c> and <c>PANIC</c> agree with each other because a server message can carry a libpq
    /// error (<c>ERROR:  could not connect to the publisher: FATAL:  password authentication failed</c>). A companion field
    /// (<c>DETAIL</c>, <c>STATEMENT</c>) as the second label never agrees, and an error-class label paired with a non-error
    /// one (<c>LOG</c>, <c>WARNING</c>) is refused.</para>
    /// </summary>
    private static bool LabelsAgree(string name1, string name2) =>
        string.Equals(name1, name2, StringComparison.Ordinal)
        || (ErrorClass.Contains(name1) && ErrorClass.Contains(name2));

    /// <summary>The severities that agree with each other as well as with themselves (#4501 round 2): a
    /// server message can carry a libpq error inside it, and every member here is still an error.</summary>
    private static readonly HashSet<string> ErrorClass = new(StringComparer.Ordinal) { "ERROR", "FATAL", "PANIC" };

    private static bool IsRefusedBySecondLabel(ReadOnlySpan<char> line, int nameStart, string name, int colon)
    {
        var second = FindNextKnownLabel(line, colon + 3);
        if (second is not (int secondStart, string secondName))
        {
            return false;
        }

        if (secondStart - nameStart > MaxApplicationNameBytes + 1)
        {
            return false;
        }

        for (var i = nameStart; i < secondStart; i++)
        {
            if (line[i] < ' ' || line[i] > '~')
            {
                return false;
            }
        }

        if (secondStart == 0 || line[secondStart - 1] != ' ')
        {
            return false;
        }

        return !LabelsAgree(name, secondName);
    }

    /// <summary>The next label <see cref="RefusalLabels"/> knows, at or after <paramref name="from"/>: an exact
    /// <c>&lt;LABEL&gt;:  </c> whose name is not the tail of a longer all-caps token (the boundary
    /// <see cref="ContinuesAnUpperCaseToken"/> guards). Unlike <see cref="IsLabelColon"/> it knows nothing of unpadded
    /// translated labels or a <c>%Q</c> pid gluing: it is stated against the plain English alternation both readers share.</summary>
    private static (int Start, string Name)? FindNextKnownLabel(ReadOnlySpan<char> line, int from)
    {
        var pos = from;
        while (pos < line.Length)
        {
            var rel = line[pos..].IndexOf(':');
            if (rel < 0)
            {
                return null;
            }

            var colon = pos + rel;
            if (colon + 2 < line.Length && line[colon + 1] == ' ' && line[colon + 2] == ' ')
            {
                foreach (var name in RefusalLabels)
                {
                    if (EndsAt(line, name, colon))
                    {
                        return (colon - name.Length, name);
                    }
                }
            }

            pos = colon + 1;
        }

        return null;
    }

    /// <summary>Whether the field name ends right before <paramref name="colon"/> as a token of its own.</summary>
    private static bool EndsAt(ReadOnlySpan<char> line, string name, int colon) =>
        colon >= name.Length
        && line[(colon - name.Length)..colon].SequenceEqual(name)
        && !ContinuesAnUpperCaseToken(line, colon - name.Length);

    /// <summary>
    /// Whether the colon at <paramref name="at"/> ends a label as some catalogue of PostgreSQL 18's writes one (#3996). It is
    /// one when followed by two spaces, or ends a label a catalogue writes without them
    /// (<see cref="PgLogEntryAssembler.UnpaddedLabels"/>: Turkish <c>AYRINTI:</c>, <c>İPUCU:</c>, <c>SORGU:</c>, <c>ORTAM:</c>,
    /// Korean <c>쿼리:</c>, French <c>PILE D'APPEL :</c>) whatever follows but a pid in brackets (the managed family's
    /// <c>%d:[%p]</c>), or comes straight after a non-ASCII letter or three capitals and straight before text. A colon before a
    /// digit, bracket, colon or space is a prefix's (a time, <c>%r</c>, <c>]:</c>), as is one after two capitals at most
    /// (pgAdmin's <c>DB:postgres</c>).
    ///
    /// <para>The unpadded labels are named because the text after one need not start with a letter: PL/pgSQL's QUERY
    /// companion is the function body, which opens with a space after <c>AS $$ BEGIN</c>. By the shape rule alone
    /// <c>SORGU: BEGIN ... 'ERROR:  ...'</c> was no label, and the ERROR inside the body opened an entry whose kept prefix
    /// carried the body's password (#3996).</para>
    /// </summary>
    private static bool IsLabelColon(ReadOnlySpan<char> line, int at)
    {
        if (line[(at + 1)..].StartsWith("  ", StringComparison.Ordinal))
        {
            return true;
        }

        /* Except before a pid in brackets: the managed family's `%u@%d:[%p]:`, whose database or role can end in
           one of these names (`검색쿼리`). */
        var pid = line[(at + 1)..];
        var bracket = pid.StartsWith('[') ? pid.IndexOf(']') : -1;
        var beforePid = bracket > 1 && !pid[1..bracket].ContainsAnyExceptInRange('0', '9');
        foreach (var label in PgLogEntryAssembler.UnpaddedLabels)
        {
            if (!beforePid && at + 1 >= label.Length && line[(at + 1 - label.Length)..(at + 1)].SequenceEqual(label))
            {
                return true;
            }
        }

        if (at + 1 >= line.Length || char.IsAsciiDigit(line[at + 1]) || line[at + 1] is '[' or ':' || char.IsWhiteSpace(line[at + 1]))
        {
            return false;
        }

        return (at >= 1 && line[at - 1] >= '\u0080' && char.IsLetter(line[at - 1]))
            || (at >= 3 && char.IsAsciiLetterUpper(line[at - 1]) && char.IsAsciiLetterUpper(line[at - 2]) && char.IsAsciiLetterUpper(line[at - 3]));
    }

    /// <summary>
    /// Whether the field name found at <paramref name="at"/> is the tail of a longer ALL-CAPS token: <c>PG_CATALOG:  </c>
    /// ends in <c>LOG:  </c>. The scan searches the WHOLE line, prefix included (so the classifier is indifferent to
    /// <c>log_line_prefix</c>), and <c>%a</c>, <c>%u</c> or <c>%d</c> can render such a token ahead of the real severity.
    /// Without this check the real entry's severity is replaced by the spurious token's and an ERROR becomes a <c>routine</c>
    /// row, a MANUFACTURED line. With it such a line opens no field at all (#3996), a missed line instead.
    ///
    /// <para>Upper case and underscore ONLY. A digit before the name stays legal: <c>%Q</c> writes the query id with no
    /// separator, so the real field arrives as <c>…322048460535975151ERROR:  </c> (refusing it reintroduces #3030). Lower case
    /// stays legal for <c>%c</c>'s hex session id.</para>
    ///
    /// <para>Limit: a prefix that glues an upper-case-ending field directly onto the severity (an application_name of
    /// <c>MYAPP</c> under <c>log_line_prefix = '%a'</c>) has its real field refused. No measured prefix does that, and a
    /// missed line under one nobody writes beats a manufactured line under one somebody can.</para>
    /// </summary>
    private static bool ContinuesAnUpperCaseToken(ReadOnlySpan<char> line, int at)
    {
        if (at == 0)
        {
            return false;
        }

        var before = line[at - 1];
        return before == '_' || (before >= 'A' && before <= 'Z');
    }

    private static string Cap(string value, int max) =>
        value.Length <= max ? value : value[..max];

    /* The head of a statement-bearing duration line, as postgres.c writes it: "duration: %s ms  statement: %s"
       for a simple query, and "parse", "bind" and "execute" (or "execute fetch from") with the prepared
       statement's and portal's names for the extended protocol. The number is PostgreSQL's %.3f. */
    private static readonly Regex s_slowStatementHead = new(
        @"^duration: [0-9]+(?:\.[0-9]+)? ms  (?<kind>(?:statement|parse [^:]*|bind [^:]*|execute [^:]*):) ?(?<rest>.*)$",
        RegexOptions.Compiled | RegexOptions.CultureInvariant | RegexOptions.Singleline);

    /// <summary>
    /// A <see cref="SlowStatementClass"/> entry as KEPT (#3899). The statement is the text after the duration line's head plus
    /// the tab-indented lines below it, up to the first field line. Everything from that field line on (a DETAIL with bind
    /// parameters) is dropped. It is compacted and masked in one lexical pass
    /// (<see cref="PgLogTextRedactor.RedactStoredStatement"/>) and withheld when it cannot be read to its end. The MESSAGE is the
    /// head's kind and name plus the statement, with no duration, so one slow query is one row. The kept ENTRY is the first
    /// line's prefix and duration plus the same statement. False, counted as routine, when the first line is not a
    /// statement-bearing duration line (log_duration's bare one, auto_explain's plan): the decision reads the first line only,
    /// so a read boundary cannot move it.
    /// </summary>
    internal static bool TrySanitizeSlowStatement(string message, string rawText, out string sanitizedMessage, out string sanitizedRaw)
    {
        sanitizedMessage = message;
        sanitizedRaw = rawText;

        var head = s_slowStatementHead.Match(message);
        if (!head.Success)
        {
            return false;
        }

        /* The statement's own lines are the tab-led ones: any other line opens a field, one this reader knows or
           one a translated lc_messages wrote (#3996's review), which was read into the statement before. */
        var lines = rawText.Split('\n');
        var statement = new StringBuilder(head.Groups["rest"].Value);
        for (var i = 1; i < lines.Length && lines[i].StartsWith('\t'); i++)
        {
            statement.Append('\n').Append(lines[i]);
        }

        /* Empty when a read boundary fell between the first line and its continuation lines (the sweep reads
           capped slabs, #3021), and WITHHELD when the statement cannot be read to its end (cut inside a
           literal, the same boundary or the sample cap): the lexer refuses text it cannot finish rather than
           trusting a mask over what the cut hid. The entry stays in this class regardless: the class is
           decided by the FIRST line alone, like every other rule's, so the census cannot depend on where a
           slab happened to end. */
        var masked = PgLogTextRedactor.RedactStoredStatement(statement.ToString()) ?? WithheldStatement;
        var firstLine = lines[0];
        var prefixAndHead = firstLine[..(firstLine.Length - message.Length + head.Groups["rest"].Index)].TrimEnd();
        sanitizedMessage = masked.Length == 0 ? head.Groups["kind"].Value : head.Groups["kind"].Value + " " + masked;
        sanitizedRaw = masked.Length == 0 ? prefixAndHead : prefixAndHead + " " + masked;
        return true;
    }

    /// <summary>
    /// An <c>auto_explain</c> plan report as KEPT (#5097): <see cref="SlowPlanClass"/>. The plan is the tab-led lines under a
    /// <c>duration: N ms  plan:</c> first line (<see cref="PgLogTextRedactor.IsPlanHead"/>). It is kept ONLY if it parses whole
    /// as an <c>auto_explain</c> JSON plan through <see cref="PgPlanLogParser.FromBlock"/> (the redaction the monitored-target
    /// plan route uses: <c>Query Text</c> and <c>Query Parameters</c> removed, literals and condition numbers masked). The
    /// MESSAGE is <c>plan &lt;hash&gt; &lt;top node&gt; queryid=&lt;id or ?&gt;</c>, so one plan shape is one row. The kept
    /// ENTRY is the first line plus the compact redacted JSON on one tab-led line. A plan that does not parse whole keeps only
    /// its first line and <see cref="PgLogTextRedactor.WithheldPlan"/>. One that parses but whose entry would pass
    /// <see cref="MaxSampleLength"/> keeps a <see cref="PlanTooLargeMarker"/> in place of the JSON. Raw plan text is never
    /// kept, and lines under the plan that are not tab-led (CONTEXT) are dropped. Idempotent. False when the first line is not
    /// a plan head.
    /// </summary>
    internal static bool TrySanitizePlan(string message, string rawText, out string sanitizedMessage, out string sanitizedRaw)
    {
        sanitizedMessage = message;
        sanitizedRaw = rawText;

        if (!PgLogTextRedactor.IsPlanHead(message))
        {
            return false;
        }

        var lines = rawText.Split('\n');
        var firstLine = lines[0].TrimEnd();
        var body = new StringBuilder();
        for (var i = 1; i < lines.Length && lines[i].StartsWith('\t'); i++)
        {
            body.Append(lines[i], 1, lines[i].Length - 1).Append('\n');
        }

        /* Fail closed: a body the reader chokes on (a non-string Node Type, say) is withheld, never thrown, so one odd
           line cannot stop the sweep. */
        try
        {
            if (PgPlanLogParser.FromBlock(0, 0, body.ToString()) is { } plan)
            {
                sanitizedMessage = "plan " + plan.PlanHash + " " + (plan.TopNodeType ?? "?") + " queryid=" + QueryIdOf(plan.PlanJson);
                var kept = firstLine + "\n\t" + plan.PlanJson;
                sanitizedRaw = kept.Length <= MaxSampleLength
                    ? kept
                    : firstLine + "\n\t" + PlanTooLargeMarker + plan.PlanJson.Length.ToString(System.Globalization.CultureInfo.InvariantCulture) + " characters";
                return true;
            }
        }
        catch (Exception)
        {
        }

        sanitizedMessage = WithheldPlanMessage;
        sanitizedRaw = firstLine + "\n\t" + PgLogTextRedactor.WithheldPlan;
        return true;
    }

    /// <summary>The statement's query id in a redacted plan's root (<c>Query Identifier</c>), or <c>?</c>.</summary>
    private static string QueryIdOf(string planJson)
    {
        try
        {
            if (System.Text.Json.Nodes.JsonNode.Parse(planJson) is System.Text.Json.Nodes.JsonObject root
                && root["Query Identifier"] is System.Text.Json.Nodes.JsonValue value
                && value.TryGetValue<long>(out var id))
            {
                return id.ToString(System.Globalization.CultureInfo.InvariantCulture);
            }
        }
        catch (System.Text.Json.JsonException)
        {
        }

        return "?";
    }

    /// <summary>
    /// A retained entry as KEPT (#3915, #3944): <see cref="SlowStatementClass"/>'s own rewrite, or for every other retained
    /// class the grouping key (<see cref="GroupingKeyOf"/>) and the entry through <see cref="MaskEntry"/>. A slow-statement
    /// entry whose first line is a plan head becomes <see cref="SlowPlanClass"/> (<see cref="TrySanitizePlan"/>). One that names
    /// no statement and no plan falls to <see cref="RoutineClass"/>, counted with no text.
    /// </summary>
    internal static (string EventClass, bool Retained, string Message, string RawText) MaskRetained(
        string eventClass, string message, string rawText, bool cut = false, bool detailInEnglish = true)
    {
        if (eventClass == SlowStatementClass)
        {
            if (TrySanitizeSlowStatement(message, rawText, out var slowMessage, out var slowRaw))
            {
                return (eventClass, true, slowMessage, slowRaw);
            }

            return TrySanitizePlan(message, rawText, out var planMessage, out var planRaw)
                ? (SlowPlanClass, true, planMessage, planRaw)
                : (RoutineClass, false, message, rawText);
        }

        if (eventClass == SlowPlanClass)
        {
            return TrySanitizePlan(message, rawText, out var storedMessage, out var storedRaw)
                ? (SlowPlanClass, true, storedMessage, storedRaw)
                : (RoutineClass, false, message, rawText);
        }

        /* Keyed from the message as it is kept, so a syntax error's quoted SQL is normalized before the key reads
           it (#3996's review): the key keeps what lies between quoted runs, and an unterminated literal's quote
           pairs with nothing. Read off the kept entry's first line, not off the raw first line alone (#4006): a
           catalogue that writes the token first (`"$$ BEGIN` ... `"またはその近辺で...`) names its form only after
           the token, which can run past that line, and the first line alone named no form to withhold it by. */
        var masked = MaskEntry(rawText, cut, detailInEnglish);
        var kept = PrimaryMessageOf(masked) ?? PgLogTextRedactor.RedactMessage(message, cut) ?? message;
        var key = eventClass == AutovacuumCancelClass ? AutovacuumCancelKeyOf(masked) ?? GroupingKeyOf(kept) : GroupingKeyOf(kept);
        return (eventClass, true, key, masked);
    }

    /* The values PostgreSQL's prose carries, as the grouping key sees them (#3944): a single- or double-quoted run
       (`: "abc"`, `relation "orders"`) or a number not glued to a name (`block 12`, `PID 6100`, `at character
       15`, but not `f1` or `0xC0000005`). A single quote after a letter is an apostrophe (`can't`, `order's`), not
       an opening quote, so two of them never pair across the text between them. */
    private static readonly Regex s_groupingValue = new(
        @"(?<![A-Za-z])'[^']*'|""[^""]*""|(?<![A-Za-z0-9_])[0-9]+(?:\.[0-9]+)?(?![A-Za-z0-9_])",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// The GROUPING key a retained message is stored and counted under (#3944): every quoted run becomes <c>"?"</c> or
    /// <c>'?'</c> and every number not glued to a name <c>?</c>, so <c>"abc"</c> and <c>"def"</c> are one message, as are
    /// <c>block 12</c> and <c>block 99</c>. Coarse on purpose, so two missing relations do not each spend a place in
    /// <see cref="MaxRetainedGroupsPerClass"/>. It decides only which entries are one row: the row still shows one entry as
    /// PostgreSQL wrote it (<see cref="DisplayMessageOf"/>). NOT a privacy mechanism, the sample beside it keeps every value.
    /// Idempotent.
    /// </summary>
    internal static string GroupingKeyOf(string message) =>
        s_groupingValue.Replace(message, m => m.Value[0] switch
        {
            '\'' => "'?'",
            '"' => "\"?\"",
            _ => "?",
        });

    /// <summary>
    /// The message a retained row SHOWS (#3944): its sample's own message as PostgreSQL wrote it, because the stored message is
    /// the grouping key (<see cref="GroupingKeyOf"/>). A slow statement, and a row whose sample's first line carries no
    /// message, show the key.
    /// </summary>
    public static string DisplayMessageOf(string eventClass, string? key, string? sample)
    {
        if (eventClass == SlowStatementClass || eventClass == SlowPlanClass || sample is null)
        {
            return key ?? string.Empty;
        }

        return Cap(PrimaryMessageOf(sample) ?? key ?? string.Empty, MaxMessageLength);
    }

    /// <summary>The message on an entry's first line: what follows its primary severity, or null when the
    /// first line carries none. A tab-led line never opens an entry (<see cref="Classify"/>), so it has none.</summary>
    private static string? PrimaryMessageOf(string entry)
    {
        var firstLine = entry.Split('\n', 2)[0];
        var field = firstLine.StartsWith('\t') ? default : FindField(firstLine);
        return field.Kind == FieldKind.Primary ? firstLine[field.MessageStart..] : null;
    }

    /// <summary>
    /// An entry's lines with the SQL in them normalized (#3915, #3944), field by field. A STATEMENT or QUERY field is SQL
    /// (<see cref="PgLogTextRedactor.RedactStoredStatement"/>, one line, or <see cref="WithheldStatement"/> when it cannot be
    /// read to its end). A DETAIL or CONTEXT keeps its prose with its SQL normalized
    /// (<see cref="PgLogTextRedactor.RedactDetail"/>, <see cref="PgLogTextRedactor.RedactContext"/>, #3920). Every other line
    /// (prefix, primary message, HINT, LOCATION) is kept as written, except an auto_explain plan's plan
    /// (<see cref="PgLogTextRedactor.WithholdPlan"/>). Each field's tab-continuation lines go with it. Idempotent, so rows
    /// stored by an earlier build go through the same function. <paramref name="cut"/> says the entry's end may be missing and
    /// goes to <see cref="PgLogTextRedactor.RedactMessage"/>.
    /// </summary>
    internal static string MaskEntry(string rawText, bool cut = false, bool detailInEnglish = true)
    {
        var lines = rawText.Split('\n');
        var result = new StringBuilder(rawText.Length);
        var i = 0;
        while (i < lines.Length)
        {
            var line = lines[i];
            var field = line.StartsWith('\t') ? default : FindField(line);

            /* A field's own lines are the one it opens on and the tab-led lines under it: PostgreSQL writes an
               embedded newline as newline-plus-tab, and every other line it writes opens with the prefix. */
            var next = i + 1;
            while (next < lines.Length && lines[next].StartsWith('\t'))
            {
                next++;
            }

            if (i > 0)
            {
                result.Append('\n');
            }

            /* A line that opens no field this reader knows (#3996's review): a label a translated lc_messages
               wrote (`SENTENCIA:  INSERT ...`, `DETALLE:  ...`), or a line the server did not write at all. Folded
               into the field above, as releases before this one did, its SQL was kept as that field's prose. It
               is withheld with everything after it, because a message's lines are written together and what
               follows belongs to this line's message: a German `FEHLER:` line's untranslated `DETAIL:` is its
               own, and would otherwise be read as the entry's. */
            if (field.Kind == FieldKind.None)
            {
                result.Append(WithheldLines);
                break;
            }

            if (field.Kind == FieldKind.Primary)
            {
                var message = FieldText(lines, i, next, field.MessageStart);
                result.Append(line, 0, field.MessageStart).Append(PgLogTextRedactor.RedactMessage(message, cut));
            }
            else if (field.Name is "STATEMENT" or "QUERY" or "DETAIL" or "CONTEXT")
            {
                /* A deadlock report's later queries are read past one cut inside a literal only when the DETAIL is
                   proven whole (#3996's review): a companion field follows it in the entry. DeadLockReport always
                   writes its HINT, so a report without one was cut between its lines. */
                var detailComplete = next < lines.Length
                    && FindField(lines[next]) is { Kind: FieldKind.Continuation } after
                    && after.Name != "DETAIL";
                var text = FieldText(lines, i, next, field.MessageStart);
                var masked = field.Name switch
                {
                    "STATEMENT" or "QUERY" => PgLogTextRedactor.RedactStoredStatement(text) ?? WithheldStatement,
                    "DETAIL" when !detailInEnglish => WithheldDetail,
                    "DETAIL" => MaskRowValues(PgLogTextRedactor.RedactDetail(text, detailComplete) ?? string.Empty),
                    _ => PgLogTextRedactor.RedactContext(text) ?? string.Empty,
                };

                result.Append(line, 0, field.MessageStart).Append(masked);
            }
            else
            {
                result.Append(line);
                for (var k = i + 1; k < next; k++)
                {
                    result.Append('\n').Append(lines[k]);
                }
            }

            i = next;
        }

        return result.ToString();
    }

    /* The failing-row label in any case (`Failing row contains`, `Partition key of the failing row contains`). */
    private static readonly Regex FailingRowPattern = new(
        @"(failing row contains) \(.*",
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase | RegexOptions.Singleline, TimeSpan.FromSeconds(1));

    /* The key's column list takes one level of parentheses, so an expression index's key
       (`Key (COALESCE(parent_id, 0), lower(name))=(0, prod)`) reads like a plain column list. */
    private static readonly Regex KeyValuePattern = new(
        @"Key \(((?:[^()]|\([^()]*\))*)\)=\(.*\)(?= (?:already exists|is not present|is still referenced))",
        RegexOptions.CultureInvariant | RegexOptions.Singleline, TimeSpan.FromSeconds(1));

    private static readonly Regex KeyValueUnterminatedPattern = new(
        @"Key \(((?:[^()]|\([^()]*\))*)\)=\((?!\.\.\.\))(.*)",
        RegexOptions.CultureInvariant | RegexOptions.Singleline, TimeSpan.FromSeconds(1));

    /// <summary>The DETAIL a retained entry keeps when the store's <c>lc_messages</c> is not English: the row-carrying
    /// forms are worded by the catalogue in use, so the patterns of <see cref="MaskRowValues"/> would not read them.</summary>
    public const string WithheldDetail = "<detail withheld: the store's lc_messages is not English>";

    /// <summary>
    /// Whether a store's <c>lc_messages</c> writes PostgreSQL's English wording: <c>C</c> (also <c>C.UTF-8</c>), <c>POSIX</c>,
    /// or an <c>en</c> locale. A setting that could not be read (null or blank) counts as not English.
    /// </summary>
    public static bool IsEnglishLcMessages(string? lcMessages)
    {
        if (string.IsNullOrWhiteSpace(lcMessages))
        {
            return false;
        }

        var value = lcMessages.Trim();
        return value.Equals("C", StringComparison.OrdinalIgnoreCase)
            || value.Equals("POSIX", StringComparison.OrdinalIgnoreCase)
            || value.StartsWith("C.", StringComparison.OrdinalIgnoreCase)
            || value.StartsWith("en", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// A DETAIL's row values withheld (#5452): the tuple in <c>Failing row contains (...)</c> and the value in
    /// <c>Key (columns)=(value)</c> become <c>...</c>, so the text names the constraint and columns and holds no value.
    /// Idempotent, like <see cref="MaskEntry"/>.
    /// </summary>
    internal static string MaskRowValues(string detail)
    {
        if (detail.Length == 0)
        {
            return detail;
        }

        /* A DETAIL the patterns cannot finish reading in time is withheld whole: it is never stored as written, and the
           timeout never reaches the sweep. */
        try
        {
            detail = Bound(FailingRowPattern).Replace(detail, "$1 (...).");
            detail = Bound(KeyValuePattern).Replace(detail, "Key ($1)=(...)");
            return Bound(KeyValueUnterminatedPattern).Replace(detail, "Key ($1)=(...)");
        }
        catch (RegexMatchTimeoutException)
        {
            return PgLogTextRedactor.WithheldValues;
        }
    }

    private static readonly System.Threading.AsyncLocal<TimeSpan?> s_matchTimeoutForTest = new();

    /// <summary>A test seam: a timeout that replaces the patterns' own for the current async flow. Null, the default,
    /// leaves every pattern under its compiled-in timeout.</summary>
    internal static TimeSpan? MatchTimeoutForTest
    {
        get => s_matchTimeoutForTest.Value;
        set => s_matchTimeoutForTest.Value = value;
    }

    private static Regex Bound(Regex pattern)
    {
        if (MatchTimeoutForTest is not { } timeout)
        {
            return pattern;
        }

        return new Regex(pattern.ToString(), pattern.Options & ~RegexOptions.Compiled, timeout);
    }

    /// <summary>A field's text (<see cref="MaskEntry"/>): its first line from <paramref name="from"/>, and the
    /// tab-led lines under it up to <paramref name="next"/>. Sized to the field, not to the entry (#3996's round-2
    /// review).</summary>
    private static string FieldText(string[] lines, int start, int next, int from) =>
        next == start + 1 ? lines[start][from..] : string.Join('\n', lines, start, next - start)[from..];

    /// <summary>
    /// A row stored by <see cref="StoreLogSweep"/> brought to this build's rules (#3915, #3944). Earlier rows carry the entry as
    /// the server wrote it, a failed statement's literals included, and a message that is the text rather than its grouping
    /// key. This normalizes the sample's SQL and re-keys the message, computed from the stored SAMPLE (its first line carries
    /// the message the row was grouped on). Idempotent, except that a sample the <see cref="MaxSampleLength"/> cap cut inside a
    /// normalized token, or inside a syntax error's token (#4006), re-reads with that statement withheld and is written back
    /// once. Four shapes keep no text: a slow-statement row whose first line names no statement, a row whose sample opens on a
    /// tab-led line, a row whose first line opens no severity this reader knows, and a row of any other class whose sample is a
    /// line of statement logging.
    /// </summary>
    public static (string? Message, string? Sample) MaskStoredEvent(string eventClass, string? message, string? sample)
    {
        if (sample is null)
        {
            return (message is null ? null : Cap(GroupingKeyOf(message), MaxMessageLength), null);
        }

        /* Releases before #3920 opened an entry on ANY line holding a field token, a statement's tab-led
           continuation included (`\t-- ERROR:  noted`), so a stored row can be a fragment of another entry's SQL
           (#3944's review). Where a lexer would start reading it is unknowable, so it keeps no text. */
        if (sample.StartsWith('\t'))
        {
            return (null, null);
        }

        /* Releases before #3944 also let a Contains rule claim a line of statement logging (Match), so a row of
           another class can hold a logged statement as written. Its message is SQL that only the slow-statement
           class normalizes, and under any other class it would have been routine, which keeps no text. */
        var firstLine = sample.Split('\n', 2)[0];
        var primary = FindField(firstLine);
        if (eventClass != SlowStatementClass
            && eventClass != SlowPlanClass
            && primary.Kind == FieldKind.Primary
            && IsStatementLog(primary.Name, firstLine[primary.MessageStart..]))
        {
            return (null, null);
        }

        /* Releases before #3996's review opened an entry at the first severity token this reader knows anywhere in
           the line, so under a translated lc_messages a stored row can open inside a statement's literal
           (`SENTENCIA:  INSERT ... 'ERROR:  ...'`), its message the literal's tail. Its first line opens no field
           now, and it keeps no text. */
        if (primary.Kind != FieldKind.Primary)
        {
            return (null, null);
        }

        /* A sample of one line that the cap cut (#4006): its message's end is missing, and a catalogue that writes a
           syntax error's token first names its form only after the token, so what the cap left names none. */
        var cut = sample.Length >= MaxSampleLength && !sample.Contains('\n');
        var lineMessage = PrimaryMessageOf(sample) ?? message ?? firstLine;
        var (maskedClass, retained, key, maskedSample) = MaskRetained(eventClass, lineMessage, sample, cut);
        /* A legacy slow_statement row whose sample is a plan head comes back as another class: empty it, as before
           plans were kept, rather than relabel it in place. */
        if (!retained || !string.Equals(maskedClass, eventClass, StringComparison.Ordinal))
        {
            return (null, null);
        }

        /* A slow statement's stored key is already the lexer's, except on a row the first #3899 build wrote, whose
           message is the raw duration line: kept, so a sample the cap cut inside a token, which re-reads as
           withheld, cannot fold every such statement into one withheld key. */
        if (eventClass == SlowStatementClass && message is not null && !message.StartsWith("duration: ", StringComparison.Ordinal))
        {
            key = message;
        }

        /* A cancel stored before #8822 was keyed on the message alone, and one row held every relation's cancels. It stays
           as it is, so the pass that brings stored rows up rewrites nothing and two rows never meet under one key. */
        if (eventClass == AutovacuumCancelClass && message is not null)
        {
            key = message;
        }

        return (Cap(key, MaxMessageLength), Cap(maskedSample, MaxSampleLength));
    }
}
