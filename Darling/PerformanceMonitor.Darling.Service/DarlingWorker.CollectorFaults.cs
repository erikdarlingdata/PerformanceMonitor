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
using System.Diagnostics;
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.Versioning;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using ServerClock = PerformanceMonitor.Analysis.Baselines.ServerClock;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingWorker
{
    /// <summary>
    /// Where the missing extension has to be created, named when we know it (#2638).
    /// </summary>
    private static string WhereToCreateIt(string? connectedDatabase, bool perDatabase = false)
        => perDatabase
            ? "in each database this collector reads (CREATE EXTENSION ...)"
              + (string.IsNullOrWhiteSpace(connectedDatabase) ? ". " : $"; it failed in database '{connectedDatabase}'. ")
              + "An extension installed in one database is invisible from another. "
            : string.IsNullOrWhiteSpace(connectedDatabase)
                ? "in the connected database (CREATE EXTENSION ...). "
                : $"in database '{connectedDatabase}', which is the one this collector connects to: an "
                  + "extension installed in a DIFFERENT database on the same cluster is invisible from here, "
                  + $"so run CREATE EXTENSION in '{connectedDatabase}'. ";

    /// <summary>
    /// Whether <paramref name="collectorName"/> reads every database rather than the one the server entry connects to, so a
    /// fault sentence says "each database" and names the one that failed. An unknown collector is not per-database.
    /// </summary>
    private static bool RunsPerPostgresDatabase(string collectorName)
        => CollectorCatalog.Find(collectorName)?.RunsPerDatabase(
            new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql }) == true;

    /// <summary>The start of the words PostgreSQL's file read refuses a relative path outside the data directory with
    /// (genfile.c), for a role without pg_read_server_files: "path must be in or below the data directory" on PostgreSQL 16,
    /// "path must be in or below the current directory" on PostgreSQL 13, both measured. A target can run either.</summary>
    internal const string TargetLogRelativePathRefusalPrefix = "path must be in or below the ";

    /// <summary>
    /// The self-hosted log readers (#3239, #3601). Aurora and RDS dispatch to the log-API ingestors, so a PostgresException under
    /// any of these names comes from the pg_read_file route. Used by the 42501 grant-pair sentence (#3239) and the 58P01
    /// missing-file sentence (#3410), so it names the route, not either fault.
    /// </summary>
    private static bool ReadsServerLogWithPgReadFile(string collectorName)
        => collectorName is "pg_deadlocks" or "pg_plan_capture" or "pg_log_events";

    /// <summary>
    /// Where the pg_read_file grants have to be issued, when known (#3239). Function ACLs are per-database catalogs, like
    /// <see cref="WhereToCreateIt"/> for extensions, and grants issued in the wrong database fail exactly like no grant.
    /// </summary>
    private static string WhereToGrantIt(string? connectedDatabase)
        => string.IsNullOrWhiteSpace(connectedDatabase)
            ? "in the database this collector connects to."
            : $"in database '{connectedDatabase}', the one this collector connects to: issued in a "
              + "DIFFERENT database on the same cluster, they change nothing here.";

    /// <summary>
    /// The extensions <paramref name="collectorName"/> declares it needs (<see cref="ICollectorSchemaInfo.RequiredPgExtensions"/>,
    /// #3191), for #3240's classification. Empty for an unknown collector, so it stays on the generic missing-object arm.
    /// </summary>
    private static IReadOnlyList<PgExtensionDependency> RequiredExtensionsOf(string collectorName) =>
        CollectorCatalog.Find(collectorName)?.RequiredPgExtensions ?? Array.Empty<PgExtensionDependency>();

    /// <summary>The names in <see cref="ManagedPostgresExtensions.UnofferedOn"/> that <paramref name="collectorName"/> declares it reads, or an empty list.</summary>
    private static List<string> ExtensionsNotOfferedOf(string collectorName, string engineKind, bool isAwsRds) =>
        ManagedPostgresExtensions.UnofferedBy(CollectorCatalog.Find(collectorName), engineKind, isAwsRds);

    /// <summary>
    /// #13195: the step Google needs before CREATE EXTENSION, or empty. These three load at server start through a database flag of their
    /// own, because <c>shared_preload_libraries</c> cannot be set there. The other extensions need no flag.
    /// </summary>
    private static string GoogleFlagStep(string engineKind, IReadOnlyList<PgExtensionDependency> required)
    {
        var flags = required
            .Where(r => r.ExtensionName is "pg_wait_sampling" or "pg_qualstats" or "pg_cron")
            .Select(r => MonitoredEngineKind.GoogleExtensionFlag(engineKind, r.ExtensionName))
            .ToList();
        return flags.Count == 0
            ? string.Empty
            : $"first set the database flag {string.Join(" and ", flags)} to on in {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which restarts the server; then ";
    }

    private static string ManagedExtensionNotOfferedExplanation(PostgresException ex, List<string> names, string engine) =>
        $"{ex.MessageText} (SQLSTATE {ex.SqlState}): this target runs {engine}, which does not offer the {string.Join(", ", names)} "
        + $"extension{(names.Count == 1 ? string.Empty : "s")} this collector reads. There is no setup step: CREATE EXTENSION answers that the extension is not available, "
        + "and no GRANT changes it. This is a permanent engine capability gap, not a collection outage: enabling the collector cannot change it.";

    /// <summary>
    /// #12298: the sentence for a missing extension Azure does offer, in the order Azure needs: the <c>azure.extensions</c> server
    /// parameter, then <c>shared_preload_libraries</c> for a module that loads at start (a restart), then CREATE EXTENSION. The
    /// collector's declaration decides the preload step, so the fault text is never parsed.
    /// </summary>
    private static string AzureExtensionMissingExplanation(
        PostgresException ex, IReadOnlyList<PgExtensionDependency> required, string? connectedDatabase, bool perDatabase)
    {
        var names = string.Join(", ", required.Select(r => r.ExtensionName));
        var noun = required.Count == 1 ? "extension" : "extensions";
        var preload = required.Any(r => r.InstallKind == PgExtensionInstallKind.SharedPreloadLibraries)
            ? $"Second, {names} loads at server start, so also add it to the shared_preload_libraries parameter in the same place, which takes a server restart. "
            : string.Empty;

        return $"{ex.MessageText} (SQLSTATE {ex.SqlState}): the {names} {noun} this collector reads is not installed on this Azure Database for PostgreSQL target. "
            + "This is NOT a missing grant, and no GRANT will change it. "
            + $"First, add {names} to the azure.extensions parameter, in the server parameters, or on HorizonDB in the parameter group attached to the cluster (Azure refuses CREATE EXTENSION for a name that is not on it, "
            + "answering that the extension is not allow-listed). "
            + preload
            + (preload.Length == 0 ? "Then " : "Then, after that, ")
            + "run CREATE EXTENSION "
            + string.Join("; CREATE EXTENSION ", required.Select(r => r.ExtensionName)) + " "
            + WhereToCreateIt(connectedDatabase, perDatabase)
            + "Recorded as a named non-fatal skip rather than an error so it does not fill the log every cycle; the collector retries every cycle.";
    }

    /// <summary>
    /// The sentence an <c>EXTENSION_MISSING</c> row carries (#3240): the raw error, the declared extension, the exact
    /// <c>CREATE EXTENSION</c> and where to run it (#2638: an extension in another database of the cluster is invisible here),
    /// and the <c>shared_preload_libraries</c> restart when declared. Ends on the generic arm's retry promise.
    /// </summary>
    private static string ExtensionMissingExplanation(
        PostgresException ex, IReadOnlyList<PgExtensionDependency> required, string? connectedDatabase, bool perDatabase = false,
        string? googleEngineKind = null)
    {
        var names = string.Join(", ", required.Select(r => r.ExtensionName));
        var create = string.Join("; ", required.Select(r => $"CREATE EXTENSION {r.ExtensionName}"));
        var noun = required.Count == 1 ? "extension" : "extensions";

        /* #12103: pg_cron is created in ONE database, the one cron.database_name names, and CREATE EXTENSION is refused anywhere else, so "in each database
           this collector reads" would send an operator to run a statement that cannot work. The collector reads every database and only that one can answer. */
        var where = required.Any(r => string.Equals(r.ExtensionName, "pg_cron", StringComparison.Ordinal))
            ? $"run {create} in the one database that cron.database_name names (SHOW cron.database_name; pg_cron keeps its tables there and refuses the statement in any other database). "
              + "This collector reads every database and the one that has pg_cron created answers. "
            : perDatabase
            ? $"run {create} in each database this collector reads (extensions are per-database)"
              + (string.IsNullOrWhiteSpace(connectedDatabase) ? ". " : $"; it failed in database '{connectedDatabase}'. ")
            : string.IsNullOrWhiteSpace(connectedDatabase)
                ? $"run {create} in the connected database (extensions are per-database). "
                : $"run {create} in database '{connectedDatabase}', which is the one this collector connects "
                  + "to: an extension installed in a DIFFERENT database on the same cluster is invisible "
                  + "from here. ";

        var preload = googleEngineKind is null && required.Any(r => r.InstallKind == PgExtensionInstallKind.SharedPreloadLibraries)
            ? $"The module also has to be in shared_preload_libraries first, which takes a server restart "
              + "(a parameter-group change plus a reboot on Aurora/RDS) and leaves it inert until then "
              + "whatever else is installed. "
            : string.Empty;

        return $"{ex.MessageText} (SQLSTATE {ex.SqlState}): the {names} {noun} this collector reads is "
            + "not installed on this target. This is NOT a missing grant, and no GRANT will change it: "
            + (googleEngineKind is null ? string.Empty : GoogleFlagStep(googleEngineKind, required))
            + where
            + preload
            + "Recorded as a named non-fatal skip rather than an error so it does not fill the log every "
            + "cycle; the collector retries every cycle and starts collecting on the first one after the "
            + $"{noun} exists.";
    }

    /// <summary>#13230: the sentence for an extension that is created while its library is not loaded: how to load it on this platform.</summary>
    private static string ExtensionNotLoadedExplanation(
        PostgresException ex, IReadOnlyList<PgExtensionDependency> required, string engineKind)
    {
        var preloaded = required.Where(r => r.InstallKind == PgExtensionInstallKind.SharedPreloadLibraries).Select(r => r.ExtensionName).ToList();
        var names = string.Join(", ", preloaded);
        var load = MonitoredEngineKind.IsGooglePostgres(engineKind)
            ? $"set the database flag {string.Join(" and ", preloaded.Select(n => MonitoredEngineKind.GoogleExtensionFlag(engineKind, n)))} to on in {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which restarts the server. "
            : $"add {names} to shared_preload_libraries ("
              + (MonitoredEngineKind.IsAzurePostgres(engineKind)
                  ? "in the server parameters, or on HorizonDB in the parameter group attached to the cluster"
                  : "in postgresql.conf, or in the parameter group on Aurora/RDS")
              + ") and restart the server. ";

        return $"{ex.MessageText}, so it records nothing. This is NOT a missing grant, and CREATE EXTENSION is already done. To load it, "
            + load
            + "A read replica needs the setting on the replica itself. "
            + "Recorded as a named non-fatal skip; the collector retries every cycle and starts collecting after the restart.";
    }

    /// <summary>
    /// The object a 42P01 / 42883 names, as its bare last segment (#3818): <c>relation "public.pg_stat_statements_info" does not
    /// exist</c> yields <c>pg_stat_statements_info</c>. Null when the message has neither shape (a non-English <c>lc_messages</c>).
    /// The relation and function fields Npgsql exposes are not consulted: PostgreSQL fills them for constraint and datatype
    /// errors, not for an unresolved name.
    /// </summary>
    internal static string? MissingObjectNamedBy(PostgresException ex)
    {
        var text = ex.MessageText ?? string.Empty;

        var relation = System.Text.RegularExpressions.Regex.Match(
            text, "^relation \"(?<name>[^\"]+)\" does not exist", System.Text.RegularExpressions.RegexOptions.CultureInvariant);
        var function = System.Text.RegularExpressions.Regex.Match(
            text, "^function (?<name>[^\\s(]+)\\(", System.Text.RegularExpressions.RegexOptions.CultureInvariant);

        var qualified = relation.Success ? relation.Groups["name"].Value
            : function.Success ? function.Groups["name"].Value
            : null;

        if (qualified is null)
        {
            return null;
        }

        var lastDot = qualified.LastIndexOf('.');
        return lastDot >= 0 ? qualified[(lastDot + 1)..] : qualified;
    }

    /// <summary>
    /// The declared companion (<see cref="PgExtensionDependency.Companions"/>) a missing-object fault names, with its extension,
    /// or null when the fault names the base object, an undeclared object, or nothing readable (#3818). Ordinal on the bare name.
    /// </summary>
    internal static (PgExtensionDependency Extension, PgExtensionCompanionObject Companion)? MissingCompanionOf(
        PostgresException ex, IReadOnlyList<PgExtensionDependency> required)
    {
        var missing = MissingObjectNamedBy(ex);
        if (missing is null)
        {
            return null;
        }

        foreach (var extension in required)
        {
            foreach (var companion in extension.Companions)
            {
                if (string.Equals(companion.ObjectName, missing, StringComparison.Ordinal))
                {
                    return (extension, companion);
                }
            }
        }

        return null;
    }

    /// <summary>
    /// The sentence for a missing COMPANION object (#3818), by the extension's observed state (#3830). A resolved base
    /// object does not prove the extension exists: Aurora's <c>aurora_stat_statements()</c> belongs to none.
    /// </summary>
    /// <param name="extensionRow">The connect-time <c>pg_extension</c> row. <c>default</c> gives the fallback sentence.</param>
    /// <param name="isAurora">With <c>AuroraNativeAlternative</c>, decides what an absent extension costs.</param>
    private static string CompanionMissingExplanation(
        PostgresException ex,
        PgExtensionDependency extension,
        PgExtensionCompanionObject companion,
        string? connectedDatabase,
        PgExtensionRowObservation extensionRow,
        bool isAurora)
    {
        var where = string.IsNullOrWhiteSpace(connectedDatabase)
            ? "in the connected database"
            : $"in database '{connectedDatabase}'";

        var head = $"{ex.MessageText} (SQLSTATE {ex.SqlState}): the missing object is {companion.ObjectName}, "
            + $"which is NOT the {extension.ExtensionName} extension's base object";

        const string tail = "This is "
            + "NOT a missing grant, and no GRANT will change it. Recorded as a non-fatal skip rather than an "
            + "error so it does not fill the log every cycle; the collector retries every cycle.";

        /* The row is only usable if it was read in the database this fault came from: pg_extension is per
           database, and a RunsPerDatabase collector faults in databases the connect-time read never saw. A
           mismatch degrades to "not observed", which is the fallback sentence, never a claim about the
           wrong catalog. */
        var verdict = companion.VerdictFrom(extensionRow.InDatabase(connectedDatabase));

        switch (verdict)
        {
            /* NO ROW. The extension was never created in that database, so there is no version to update:
               ALTER EXTENSION would raise, and CREATE EXTENSION is the only statement that changes
               anything. Whether it is WORTH running is the flavor's question, and the collector answers it
               by declaring what it reads on Aurora instead. */
            case PgExtensionCompanionVerdict.NoRow when isAurora && extension.AuroraNativeAlternative is { } auroraSource:
                return head + $". pg_extension has NO row for {extension.ExtensionName} {where}: the extension "
                    + "was never created there, so it is not present at any version and there is nothing for "
                    + $"ALTER EXTENSION {extension.ExtensionName} UPDATE to update. This target is Aurora, where "
                    + $"this collector's source is {auroraSource} (which needs no extension), so the collector "
                    + $"is not waiting on one: running CREATE EXTENSION {extension.ExtensionName} {where} is "
                    + $"OPTIONAL, and what it buys is {companion.ObjectName} and nothing else. " + tail;

            case PgExtensionCompanionVerdict.NoRow:
                return head + $". pg_extension has NO row for {extension.ExtensionName} {where}: the extension "
                    + "was never created there, so it is not present at any version and there is nothing for "
                    + $"ALTER EXTENSION {extension.ExtensionName} UPDATE to update. The remedy is CREATE EXTENSION "
                    + $"{extension.ExtensionName} {where}"
                    + (extension.InstallKind == PgExtensionInstallKind.SharedPreloadLibraries
                        ? $", and {extension.ExtensionName} has to be in shared_preload_libraries before that "
                          + "does anything: a parameter-group change and a restart. "
                        : ". ")
                    + tail;

            /* BELOW the companion's version: #3818's case, and now stated as a fact read out of the catalog
               rather than as one of two possibilities. */
            case PgExtensionCompanionVerdict.BelowCompanionVersion:
                return head + $". That resolved, so the extension IS installed {where} and this is not the "
                    + "extension missing. pg_extension says it is at catalog version "
                    + $"{extensionRow.ExtensionVersion}, below the {companion.SinceExtensionVersion} whose update "
                    + $"script creates {companion.ObjectName}: an engine upgraded in place or restored keeps the "
                    + "version the extension was created at until someone runs ALTER EXTENSION "
                    + $"{extension.ExtensionName} UPDATE {where}, a statement, with no restart and no "
                    + "shared_preload_libraries change; RDS and Aurora do not run it for you. " + tail;

            /* AT OR ABOVE: the update everything else would have recommended is already done, so recommending
               it again is the wrong-remedy defect in its third form. */
            case PgExtensionCompanionVerdict.AtOrAboveCompanionVersion:
                return head + $". That resolved, so the extension IS installed {where} and this is not the "
                    + "extension missing. pg_extension says it is at catalog version "
                    + $"{extensionRow.ExtensionVersion}, which already carries {companion.ObjectName} "
                    + $"({companion.SinceExtensionVersion} and later), so no ALTER EXTENSION "
                    + $"{extension.ExtensionName} UPDATE is owed and it would change nothing. The object is "
                    + "installed outside the schema the query text names (a relocatable extension lives in "
                    + "whatever schema it was created in; check pg_extension.extnamespace), or the error text "
                    + "above names a reason of its own. " + tail;

            /* NOTHING OBSERVED — or a version string nothing can rank. The two-possibilities sentence, which
               is everything the fault alone supports. */
            default:
                return head + ". That resolved, so the "
                    + $"extension IS installed {where} and this is not the extension missing. {companion.ObjectName} "
                    + $"is created by the extension's {companion.SinceExtensionVersion} update script, so either the "
                    + $"extension is present at a catalog version below {companion.SinceExtensionVersion} (an engine "
                    + "upgraded in place or restored keeps the version the extension was created at until someone "
                    + $"runs ALTER EXTENSION {extension.ExtensionName} UPDATE {where}, a statement, with no restart "
                    + "and no shared_preload_libraries change; RDS and Aurora do not run it for you) or the object "
                    + "is installed outside the schema the query text names (a relocatable extension lives in whatever "
                    + "schema it was created in; check pg_extension.extversion and extnamespace). " + tail;
        }
    }

    /// <summary>
    /// #4046: the general handler's call for a log-tail fault: the sentence or null, then drops stale verdicts
    /// (#4251). Sentence first, since it reads the verdict the drop removes. Nothing allocates on the null path for a
    /// non-<see cref="PostgresException"/>: this handler also takes OutOfMemoryException.
    /// </summary>
    internal static string? LogTailGeneralFault(Exception ex, string collectorName, ServerRuntime runtime)
    {
        var explanation = LogTailUndecodableByteExplanation(ex, collectorName, runtime);
        DarlingCollectorRunner.ForgetStaleReadBinaryFileVerdict(collectorName, ex, runtime);
        DarlingCollectorRunner.ForgetStaleFileSettingsVerdict(collectorName, ex, runtime);
        return explanation;
    }

    /// <summary>
    /// #4046: the sentence for a log-tail read refused over one undecodable byte, or null. <c>pg_read_file()</c> returns
    /// text, so a bad byte planted by a failed login fails the whole tail read. UTF8 or SQL_ASCII can use the
    /// pg_read_binary_file grant. Other encodings cannot (#4062).
    /// <para>ERROR, not PERMISSIONS (#4051): anyone who can attempt a login can plant it, so it must count as an error.
    /// Null for a proven STORE write (#3111). Allocates nothing on the null path (OOM landing pad).</para>
    /// </summary>
    internal static string? LogTailUndecodableByteExplanation(Exception ex, string collectorName, ServerRuntime runtime)
    {
        if (ex is not PostgresException { SqlState: "22021" or "22P05" } pg
            || !ReadsServerLogWithPgReadFile(collectorName)
            || CollectorFaultCopyPhase.IsProvenStoreWrite(ex))
        {
            return null;
        }

        /* #4735 item 1: every 22021 that reaches this handler has already been retried with the read start moved forward
           by 1, 2 and 3 bytes (DarlingCollectorRunner.RunWithSplitCharacterRetryAsync), either in this cycle or in the
           cycle that first met it, after which each cycle makes one read until a read succeeds. The sentence says what
           the attempts were and does not blame a planted byte alone. A 22P05 is a conversion fault, not a start offset. */
        var splitCharacter = pg.SqlState == PgServerLogTail.EncodingRefusalSqlState
            ? "A read with no saved position starts 4 MB before the end of the log, and that start can fall inside a "
              + "multi-byte character, which PostgreSQL refuses the same way. The collector retried the read from 1, 2 and 3 "
              + "bytes later and every attempt was refused. Until a read succeeds it reads once per cycle and does not retry. "
              + "Once a read succeeds, every later read resumes from the start of a full line, so a split character clears "
              + "by itself. "
            : string.Empty;

        const string Planted = " A client can plant such a byte with nothing more than a failed login. The role or "
            + "database name that the client sends lands unescaped in the FATAL message.";

        if (pg.SqlState == "22P05" || PgReadBinaryFileCapability.IsCachedAsUnsupportedEncoding(runtime.StorageName))
        {
            return $"{pg.MessageText} (SQLSTATE {pg.SqlState}). " + splitCharacter
                + "The log tail that this cycle read contains a byte "
                + "that this database's encoding cannot pass to this collector, so PostgreSQL refused the whole read."
                + Planted
                + " Granting pg_read_binary_file does not help on this database. The binary route decodes the log in "
                + "the database's own server_encoding, but this collector does not map this database's encoding "
                + "(EUC_TW, EUC_JIS_2004, LATIN6, LATIN8, LATIN10, MULE_INTERNAL, or one this runtime cannot resolve). "
                + "The read fails until the line with the byte leaves the 4 MB tail window.";
        }

        return $"{pg.MessageText} (SQLSTATE {pg.SqlState}). " + splitCharacter
            + "The log tail that this cycle read contains a byte that "
            + "is not valid UTF-8, so PostgreSQL refused the whole read. pg_read_file() returns text, and PostgreSQL "
            + "checks text before this collector sees a row, even when only one byte in the 4 MB window is bad."
            + Planted
            + " Grant EXECUTE ON FUNCTION pg_read_binary_file(text, bigint, bigint) to the monitoring role "
            + WhereToGrantIt(CollectorFaultDatabase.For(ex, runtime.ConnectedDatabase))
            + " From the next cycle, this collector reads the same bytes as bytea, which PostgreSQL does not check. "
            + "An invalid byte then shows as U+FFFD instead of stopping the read.";
    }

    /// <summary>
    /// Maps a PostgreSQL fault to a collection_log status and operator sentence. PERMISSIONS is the non-fatal bucket for
    /// faults whose missing thing the code cannot name. A declared extension gets <c>EXTENSION_MISSING</c> (#3240), a
    /// missing log file names the path (#3410), and ERROR means the general handler.
    /// </summary>
    /// <param name="extensionRow">#3830: the observed <c>pg_extension</c> row. <c>default</c> means no answer.</param>
    /// <param name="isAurora">#3830: decides what an ABSENT extension costs a collector with an Aurora alternative.</param>
    /// <param name="isAzurePostgres">#12298: a missing extension is one Azure lacks or needs <c>azure.extensions</c>.</param>
    /// <param name="isAwsRds">#12298: an RDS host, which like Aurora does not offer the same extensions.</param>
    /// <param name="isCloudSqlPostgres">#13195: a missing extension is one Google lacks or needs a database flag first.</param>
    /// <param name="isAlloyDb">#13195: the same, with AlloyDB's flag names.</param>
    internal static (string Status, string Explanation) PostgresFaultOutcome(
        PostgresException ex,
        string collectorName,
        string? connectedDatabase = null,
        PgExtensionRowObservation extensionRow = default,
        bool isAurora = false,
        bool isAzurePostgres = false,
        bool isAwsRds = false,
        bool isCloudSqlPostgres = false,
        bool isAlloyDb = false)
    {
        var fault = PostgresTargetProvider.Instance.Classify(
            ex, CollectorCatalog.YieldsOnLockTimeout(collectorName));
        var engineKind = MonitoredEngineKind.For(CollectorTargetEngine.PostgreSql, isAurora, isAzurePostgres, isCloudSqlPostgres, isAlloyDb);

        return fault switch
        {
            /* #3239: the self-hosted log readers are the exception to the general sentence below, which
               says pg_monitor covers every collector and would send an operator in a circle. Reading the
               log with pg_read_file needs an explicit EXECUTE grant, because the function's ACL is
               postgres=X/postgres and pg_monitor does not carry it. That grant alone reads any file under
               the data directory or under an absolute log_directory, so the pg_read_server_files role, which
               widens the login to every file the server's OS user can read, is not asked for (#9723).
               EXECUTE grants live in each database's own catalog, so they only count in the database this
               collector connects to. The one refusal no EXECUTE grant answers is a relative log_directory
               that leads out of the data directory (genfile.c's "path must be in or below the data
               directory"), and it gets its own arm. */
            CollectorTargetFault.Permissions when ReadsServerLogWithPgReadFile(collectorName)
                && ex.MessageText.Contains(TargetLogRelativePathRefusalPrefix, StringComparison.Ordinal) => ("PERMISSIONS",
                $"{ex.MessageText} (SQLSTATE {ex.SqlState}): this collector reads the server log under "
                + "log_directory, and on this server log_directory is a relative path that leads out of the "
                + "data directory. PostgreSQL reads a file there only for a role that holds "
                + "pg_read_server_files, whatever EXECUTE grants the login has. Set log_directory to an "
                + "absolute path, which the EXECUTE grants on pg_read_file(text, bigint, bigint) and "
                + "pg_read_binary_file(text, bigint, bigint) read, or grant pg_read_server_files to the "
                + "monitoring login, knowing that it reads every file the server's OS user can."),
            CollectorTargetFault.Permissions when ReadsServerLogWithPgReadFile(collectorName) => ("PERMISSIONS",
                $"{ex.MessageText} (SQLSTATE {ex.SqlState}): this collector reads the server log with "
                + "pg_read_file(), which pg_monitor does NOT cover. The monitoring login needs, on top of "
                + "pg_monitor, an explicit GRANT EXECUTE ON FUNCTION pg_read_file(text, bigint, bigint), "
                + "because the function's ACL is postgres=X/postgres. pg_read_server_files is not needed "
                + "while log_directory is absolute or inside the data directory: EXECUTE alone reads any "
                + "file there. "
                + "EXECUTE grants live in each database's own catalog, so issue them "
                + WhereToGrantIt(connectedDatabase)
                + " While issuing that grant, also GRANT EXECUTE ON FUNCTION pg_read_binary_file(text, "
                + "bigint, bigint) to the same role: a byte that is not valid UTF-8 makes "
                + "pg_read_file() fail the whole tail read, pg_read_binary_file() does not, and the "
                + "collector switches to it on its own once it is granted."),

            /* #12100: system_stats grants its functions to its own role, monitor_system_stats, and pg_monitor does not carry it, so the generic sentence below would send an operator in a circle. */
            CollectorTargetFault.Permissions when string.Equals(collectorName, "pg_host_stats", StringComparison.Ordinal) => ("PERMISSIONS",
                $"{ex.MessageText} (SQLSTATE {ex.SqlState}): the system_stats extension is installed, but the monitoring login may not run its functions. "
                + "pg_monitor does NOT cover them: the extension grants them to its own role. Run, as a superuser, GRANT monitor_system_stats TO <the monitoring login>; "
                + "the next run uses it."),

            /* #13217: the policies are named with the grants, because a login with the grants alone reads no other login's job. */
            CollectorTargetFault.Permissions when string.Equals(collectorName, PgCronJobRunsCollector.Instance.Name, StringComparison.Ordinal) => ("PERMISSIONS",
                $"{ex.MessageText} (SQLSTATE {ex.SqlState}): the monitoring login cannot read the pg_cron tables, and pg_monitor does NOT cover them. "
                + "Run in the database that has pg_cron, as the owner of its tables or a superuser: "
                + $"{PgCronJobRunsCollector.GrantStatements} {PgCronJobRunsCollector.PolicyStatements} "
                + "Without the two policies the login sees only the jobs it scheduled itself."),

            CollectorTargetFault.Permissions => ("PERMISSIONS",
                $"{ex.MessageText} (SQLSTATE {ex.SqlState}): the monitoring login lacks a grant this "
                + "source needs. pg_monitor covers every collector here; check that it is granted."),

            /* #3410, the half #3414 left open: 58P01 and 42501 were told apart in the classifier —
               Permissions versus Unclassified — and nowhere the operator looks. Both rendered as a failed
               collector, so the natural first move was the grant chase, which is right for 42501 and a
               dead end here: no GRANT changes a missing file. Scoped to the two log readers because for
               them a missing file is a nameable state of the source — the path was built from the server's
               own answers moments earlier — while a 58P01 anywhere else is genuinely unexpected and must
               stay loud, which the default arm below still is. Keyed on Unclassified deliberately: the
               classifier LEAVES 58P01 there so every other collector keeps the loud default, and this arm
               is the exception being made, not a reclassification. */
            CollectorTargetFault.Unclassified when ReadsServerLogWithPgReadFile(collectorName) && ex.SqlState == "58P01" =>
                ("PERMISSIONS",
                    $"{ex.MessageText} (SQLSTATE {ex.SqlState}). The server named the exact file it could "
                    + "not OPEN, and that path is the fact to act on: 58P01 is a missing FILE, not a missing "
                    + "grant, and no GRANT changes it (a denial is 42501 and gets different advice). The "
                    + "path is built from the server's own answers, current_setting('log_directory') joined "
                    + "to a name pg_ls_logdir() returned in the same statement, and it resolves on the "
                    + "MONITORED server's filesystem, not the monitoring host's. A one-off is a file removed "
                    + "between the listing and the read and heals on the next cycle; one that repeats every "
                    + "cycle means the directory log_directory names no longer holds what the listing said, "
                    + "which is worth a look at that server's setting and what actually sits behind it. A "
                    + "server whose logging_collector is off does not land here: that is detected first "
                    + "and recorded as its own named state."),

            /* #4046 part 1c: a 22021 on a log-tail reader has no arm here on purpose. It keeps ERROR, and the
               general handler records it with LogTailUndecodableByteExplanation's sentence instead. */

            /* #3240: a missing source object on a collector that DECLARES its extension dependency
               (ICollectorSchemaInfo.RequiredPgExtensions, #3191) is not ambiguous — the absent thing is
               that extension, installing it is the remedy, and no grant changes anything. Recorded under
               its own status so Collection Health bands it EXTENSION_MISSING rather than NO_PERMISSIONS
               with a pg_monitor hint, and the sentence names the extension instead of describing the
               error's shape. Undeclared sources keep the arm below: a version-gated relation, or an
               extension-owned object nothing declares, still presents as 42P01/42883, and for those the
               generic sentence is the honest one. */
            /* #3818, the exception to #3240's inference, checked FIRST because it is the narrower claim: when the
               object the server could not find is a COMPANION the collector declared beside its base object,
               the extension is present - the base object resolved before the companion was looked up - and
               "not installed" would be false. The remedy is ALTER EXTENSION ... UPDATE, not CREATE EXTENSION,
               and the status is the general non-fatal-degradation bucket rather than EXTENSION_MISSING,
               because that status word says the extension is missing and every health surface reads it as an
               optional module left uninstalled - a legitimate resting state. A previously productive collector
               dark on a version-gated companion is not resting. The text is where the truth goes, as it is on
               the generic arm below. */
            CollectorTargetFault.ObjectMissing when MissingCompanionOf(ex, RequiredExtensionsOf(collectorName)) is { } found =>
                (CollectorRuntimePrecondition.DegradedStatus,
                    CompanionMissingExplanation(
                        ex, found.Extension, found.Companion, connectedDatabase, extensionRow, isAurora)),

            /* #12298: an extension the managed service does not offer has no setup step, so it is a permanent gap and not EXTENSION_MISSING
               (the status every health surface reads as an optional module left uninstalled). Matched on the collector's declared extension, never on
               the error text, because lc_messages is not always English. */
            CollectorTargetFault.ObjectMissing when ExtensionsNotOfferedOf(collectorName, engineKind, isAwsRds) is { Count: > 0 } notOffered => (CollectorRuntimePrecondition.DegradedStatus,
                    ManagedExtensionNotOfferedExplanation(ex, notOffered, engineKind == MonitoredEngineKind.Postgres ? "Amazon RDS for PostgreSQL" : MonitoredEngineKind.DescribeEngineKind(engineKind))),

            CollectorTargetFault.ObjectMissing when DarlingCollectorRunner.IsExtensionNotLoaded(ex) =>
                (CollectorRuntimePrecondition.ExtensionMissingStatus,
                    ExtensionNotLoadedExplanation(ex, RequiredExtensionsOf(collectorName), engineKind)),

            /* #12298: an extension Azure does offer but the server has not allow-listed: azure.extensions comes first, because CREATE EXTENSION is
               refused until the name is on it. */
            CollectorTargetFault.ObjectMissing when isAzurePostgres && RequiredExtensionsOf(collectorName) is { Count: > 0 } azureRequired =>
                (CollectorRuntimePrecondition.ExtensionMissingStatus,
                    AzureExtensionMissingExplanation(ex, azureRequired, connectedDatabase, RunsPerPostgresDatabase(collectorName))),

            CollectorTargetFault.ObjectMissing when RequiredExtensionsOf(collectorName) is { Count: > 0 } required =>
                (CollectorRuntimePrecondition.ExtensionMissingStatus,
                    ExtensionMissingExplanation(ex, required, connectedDatabase, RunsPerPostgresDatabase(collectorName),
                        MonitoredEngineKind.IsGooglePostgres(engineKind) ? engineKind : null)),

            /* 42P01 / 42883: the relation or function is not there. Overwhelmingly an extension that was
               never created in the connected database rather than anything to do with privileges. */
            /* #2638: the database is NAMED. Extensions are per-database, and on a real fleet one was
               installed in a different database on the same cluster from the one this collector connects
               to — so an operator who checked the obvious database found it already there and concluded
               the collector was broken. "Create it somewhere" is not an instruction; naming the database
               makes it one. Threaded from ServerRuntime.ConnectedDatabase; when that is unknown the
               sentence degrades to what it always said rather than inventing a name. */
            CollectorTargetFault.ObjectMissing => ("PERMISSIONS",
                $"{ex.MessageText} (SQLSTATE {ex.SqlState}): the source object does not exist on this "
                + "target. This is NOT a missing grant: it is normally an extension that was never created "
                + WhereToCreateIt(connectedDatabase, RunsPerPostgresDatabase(collectorName))
                + "The collector will keep degrading until it is. Recorded as a non-fatal skip rather than "
                + "an error so it does not fill the log every cycle."),

            /* #12281: on Aurora pg_statement_stats reads aurora_stat_statements(false), which raises P0002 ("pg_stat_statements is not
               enabled") when the module is not in shared_preload_libraries. A stock target answers the same state with 55000, which the
               FeatureDisabled arm below records as a quiet PERMISSIONS skip, so Aurora gets the same status instead of a raw ERROR every
               cycle. P0002 is plpgsql's generic no_data_found, so this matches only the one collector whose Aurora statement read can raise
               it, on an Aurora target, by SQLSTATE and never by message text (lc_messages is not always English). The same code from
               any other collector, or from a non-Aurora read, stays ERROR. */
            CollectorTargetFault.Unclassified when isAurora
                && string.Equals(ex.SqlState, PostgresErrorCodes.NoDataFound, StringComparison.Ordinal)
                && string.Equals(collectorName, "pg_statement_stats", StringComparison.Ordinal) => ("PERMISSIONS",
                $"{ex.MessageText} (SQLSTATE {ex.SqlState}): Aurora's per-statement read refuses to answer because pg_stat_statements is "
                + "not loaded on this cluster. NOT a missing grant. Add pg_stat_statements to shared_preload_libraries in the cluster parameter "
                + "group (a static parameter: reboot the writer and each reader instance for it to apply), then run CREATE EXTENSION "
                + "pg_stat_statements in the database this collector connects to if it is not created there. Recorded as a non-fatal skip because "
                + "it will not change until the parameter group does; the collector retries every cycle."),

            /* 0A000 / 55000 / 55006: the server will not do this, permanently or by configuration —
               pg_stat_wal on Aurora, or an optimized-reads cache that is switched off. */
            CollectorTargetFault.FeatureDisabled => ("PERMISSIONS",
                $"{ex.MessageText} (SQLSTATE {ex.SqlState}): this source is unsupported or disabled on "
                + "this server. NOT a missing grant. Aurora does not implement some community sources at "
                + "all, and others are gated by a parameter group. Recorded as a non-fatal skip because it "
                + "will not change until the platform or the parameter group does."),

            CollectorTargetFault.LockTimeoutYield => ("YIELDED",
                $"Lock-timeout yield (SQLSTATE {ex.SqlState}): the collector's lock-timeout guard fired "
                + "rather than waiting in a blocking chain. One sweep skipped; evidence of lock contention "
                + "on the monitored server, not a monitoring failure."),

            /* Everything else belongs to the general handler, which logs ERROR and (for
               ConnectionFatal) forces the reprobe. A command timeout no longer arrives here as raw
               transport text — see PostgresTimeoutExplanation and the arm that calls it — but it
               still lands on ERROR, because a deadline that collected nothing IS a collection
               failure and must stay inside the error counts that feed collector health. */
            _ => ("ERROR", ex.Message),
        };
    }

    /// <summary>
    /// The sentence for a PostgreSQL command timeout (#2997), which arrives as an <c>NpgsqlException</c> with no
    /// SQLSTATE. Status stays ERROR: PERMISSIONS would drop it from error counts and self-alerts.
    /// <para><paramref name="origin"/> says which machine's deadline fired: 57014 covers several, so only the message
    /// text splits them. Unrecognised wording is <see cref="PostgresCancelSource.Unproven"/>.</para>
    /// </summary>
    internal static string PostgresTimeoutExplanation(
        string collectorName, string? connectedDatabase, long elapsedMs, CollectorFaultCancelOrigin origin)
    {
        var where = string.IsNullOrWhiteSpace(connectedDatabase)
            ? "the connected database"
            : $"database '{connectedDatabase}'";

        /* Invariant culture on the grouping separator: this string is read by operators and compared
           across rows, and a machine-dependent thousands separator makes two identical durations look
           like different ones. */
        var elapsed = elapsedMs.ToString("N0", CultureInfo.InvariantCulture);

        return origin.Source switch
        {
            PostgresCancelSource.TargetStatementTimeout =>
                $"{collectorName} on {where} was CANCELLED BY THE SERVER after {elapsed} ms (SQLSTATE "
                + $"{CollectorFaultCancelOrigin.QueryCanceled}): the target's own statement_timeout "
                + "expired, so the deadline that fired is on the monitored server, not here. Nothing was "
                + "collected this cycle: this is NOT 'there was nothing to collect'.",

            /* "its command timeout", never the name of a knob. This arm fires for EVERY PostgreSQL
               collector classified as CommandTimeout, and only two of them set
               CommandTimeoutSecondsOverride at all - the rest fall back to
               DarlingCollectorRunner.CommandTimeoutSeconds. Naming the override would therefore be
               false for most collectors that can reach here, and would send an operator looking for a
               setting that collector does not have. The MEASURED elapsed time above says what the
               deadline actually was, which is the more useful number anyway: it is what applied,
               rather than what was configured somewhere.

               The no-SQLSTATE clause is why this sentence belongs to this arm alone and is not the
               fall-through for everything that is not the server's statement_timeout: it describes the
               shape Npgsql produces when its own deadline fires and it never reaches the server's error
               response. A cancel that DID arrive as SQLSTATE 57014 would be contradicted by its own
               explanation. */
            PostgresCancelSource.OurCommandDeadline =>
                $"{collectorName} on {where} hit its CLIENT-SIDE command deadline after {elapsed} ms: "
                + "its command timeout expired and Npgsql cancelled the read mid-stream, which is why the "
                + "transport reports 'Exception while reading from stream' with no SQLSTATE. The statement "
                + "was still running when it was cut off, so the work asked for does not fit the deadline; "
                + "raising the deadline is the wrong half of that and shrinking the work is the right one. "
                + "Nothing was collected this cycle: this is NOT 'there was nothing to collect'.",

            /* The honest arm, and the one this method exists to be able to reach. A 57014 whose wording is
               not the statement_timeout one was cancelled by SOMETHING, and the code names neither the
               machine nor the knob; the wording is quoted rather than interpreted, because a human reading
               a translated or reworded message can place it and this code cannot. It rules the target's
               statement_timeout OUT, which is the actionable half - the alternative on offer is a
               confident sentence about whichever machine the coin landed on.

               The code is DESCRIBED as PostgreSQL's behaviour, never attributed to this fault, and that
               distinction is load-bearing. Unproven is reachable for a fault carrying no SQLSTATE at all -
               CollectorFaultCancelOrigin.For is total on purpose, so that it does not rest on the arm's
               filter - and a sentence reading "(SQLSTATE 57014)" would then assert a code the fault never
               carried. Resting the SENTENCE on the filter instead of the classifier would be this same
               defect one layer up: a confident claim true only because of something a caller elsewhere
               happens to do. The two arms above assert nothing beyond the CommandTimeout classification
               this whole method is handed, which is the caller's to guarantee for all three. */
            _ => $"{collectorName} on {where} was CANCELLED after {elapsed} ms, and this fault does not "
                 + "say WHOSE deadline fired. PostgreSQL raises SQLSTATE "
                 + $"{CollectorFaultCancelOrigin.QueryCanceled} for the target's own statement_timeout, "
                 + "for a pg_cancel_backend() aimed at the backend, and for the client CancelRequest this "
                 + "service's own command deadline sends: one code, three producers, and only the wording "
                 + $"tells them apart. The server said {QuotedCancelWording(origin.ServerText)}, which is "
                 + "not its statement_timeout wording, so do not change statement_timeout on the target "
                 + "on the strength of this row. Nothing was collected this cycle: this is NOT 'there was "
                 + "nothing to collect'.",
        };
    }

    /// <summary>
    /// The server's own cancel wording, quoted, or a phrase when the error carried none, so "the server said nothing" is not
    /// shown as "the server said ''".
    /// </summary>
    private static string QuotedCancelWording(string? serverText)
        => string.IsNullOrWhiteSpace(serverText) ? "nothing at all" : $"'{serverText}'";

    /// <summary>
    /// True when a SqlException is a permission denial, the expected failure when the VIEW SERVER STATE-only monitoring login
    /// re-executes a query that touches user objects. Matches the known error numbers or a "permission was denied" /
    /// "does not have permission" message.
    /// </summary>
    private static bool IsPermissionError(SqlException ex)
    {
        foreach (SqlError error in ex.Errors)
        {
            if (error.Number is 229 or 230 or 262 or 297 or 300 or 301 or 916 or 33044)
            {
                return true;
            }

            if (error.Message.Contains("permission was denied", StringComparison.OrdinalIgnoreCase)
                || error.Message.Contains("does not have permission", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// This body's peer high-water mark for the collection_log write (#2864), or null before any non-budgeted collector has run.
    /// NULL, not the in-memory -1 sentinel, so no reader has to know to filter a magic number.
    /// </summary>
    private static int? PeerMaxOrNull(ServerLoopState server) =>
        server.SweepPeerMaxMs >= 0 ? server.SweepPeerMaxMs : null;
}
