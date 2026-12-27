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
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// pg_cron job outcomes (#12103), the twin of SQL Agent job history.
///
/// <para>A job row (<c>run_id</c> NULL) is the job as <c>cron.job</c> lists it. The list is stored as a whole snapshot only
/// when it changed or the newest is <see cref="JobHeartbeat"/> old (#12116), and the list at a moment is the newest
/// snapshot at or before it. The host adds a marker row (job_id and run_id NULL), so an empty list is stored too.
/// A run row is the outcome of one finished run.</para>
///
/// <para><c>cron.job.command</c> is never read: it can hold literals, and statement text is kept only behind the log
/// collectors' redaction. The return message is cut to its first line and truncated, because DETAIL and CONTEXT lines can
/// hold data values.</para>
///
/// <para>The high-water mark is <c>end_time</c>, not <c>runid</c>: a long run has a lower <c>runid</c> than a short one that
/// ends after it starts, so a <c>runid</c> mark would skip it. A run that never ends is not read.</para>
///
/// <para>pg_cron lives only in <c>cron.database_name</c> (<see cref="SingleDatabaseSetting"/>), so the host sweeps only
/// that database. With no value the first listed database is swept and answers as a missing extension.</para>
///
/// <para><c>pg_monitor</c> does not cover the <c>cron</c> schema. A refused read is 42501, recorded as PERMISSIONS, and the
/// read names the grants.</para>
///
/// <para>pg_cron's row security shows a login only its own jobs, so a run that may miss others records
/// <see cref="JobsHiddenMeasurement"/> (#13217).</para>
/// </summary>
public sealed class PgCronJobRunsCollector : PostgresCollectorDefinitionBase<PgCronJobRunsCollector.Row>
{
    public static PgCronJobRunsCollector Instance { get; } = new();

    private PgCronJobRunsCollector()
    {
    }

    /// <summary>The longest return message kept, in characters, after it is cut to its first line.</summary>
    public const int ReturnMessageMaxChars = 200;

    /// <summary>The most finished runs one collection reads. A backlog older than this is read on the following runs, oldest first.</summary>
    public const int MaxRunsPerCollection = 1000;

    /// <summary>#12116: how old the newest stored job snapshot may get before the collector stores the job list again whether or not it changed.</summary>
    public static readonly TimeSpan JobHeartbeat = TimeSpan.FromHours(1);

    /// <summary>How far back the first collection of a server reads, and a collection whose high-water mark could not be read.</summary>
    public static readonly TimeSpan FirstCollectionWindow = TimeSpan.FromHours(24);

    /// <summary>The grants the read needs. <c>pg_monitor</c> does not cover the <c>cron</c> schema.</summary>
    public const string GrantStatements =
        "GRANT USAGE ON SCHEMA cron TO <the monitoring login>; GRANT SELECT ON cron.job, cron.job_run_details TO <the monitoring login>;";

    /// <summary>The policies that show the monitoring login every job and run, past pg_cron's own <c>username = CURRENT_USER</c> policy.</summary>
    public const string PolicyStatements =
        "CREATE POLICY monitoring_read_jobs ON cron.job FOR SELECT TO <the monitoring login> USING (true); "
        + "CREATE POLICY monitoring_read_runs ON cron.job_run_details FOR SELECT TO <the monitoring login> USING (true);";

    /// <summary>1 on a run whose login may not see every job or run. Readers match it in the run's <c>collection_log</c> row.</summary>
    public const string JobsHiddenMeasurement = "cron_jobs_may_be_hidden";

    /// <summary>What the run, the tool, the web page and the Viewer say when <see cref="JobsHiddenMeasurement"/> is recorded.</summary>
    public const string JobsHiddenNote =
        "Jobs of other logins may be hidden: row security on the pg_cron tables shows a login only the jobs it scheduled itself. "
        + "To show every job, run these in the database that has pg_cron, as the owner of its tables or a superuser: " + PolicyStatements;

    /// <summary><see cref="JobsHiddenNote"/> for a range that ended in the past: the policies can be there today, so no step is named (#13447).</summary>
    public const string JobsHiddenThenNote =
        "Jobs of other logins may have been hidden in this range: row security on the pg_cron tables showed the monitoring login only the jobs it scheduled itself.";

    /* The version gates come from upstream's extension scripts (github.com/citusdata/pg_cron): pg_cron--1.0--1.1.sql adds cron.job.active,
       and pg_cron--1.2--1.3.sql creates cron.job_run_details and adds cron.job.jobname in the same script. */

    /// <summary>The pg_cron version that added <c>cron.job_run_details</c> (pg_cron--1.2--1.3.sql).</summary>
    internal static readonly Version RunDetailsVersion = new(1, 3);

    /// <summary>The pg_cron version that added <c>jobname</c> to <c>cron.job</c> (pg_cron--1.2--1.3.sql).</summary>
    internal static readonly Version NamedJobsVersion = new(1, 3);

    /// <summary>The pg_cron version that added <c>active</c> to <c>cron.job</c> (pg_cron--1.0--1.1.sql).</summary>
    internal static readonly Version ActiveJobsVersion = new(1, 1);

    /// <param name="DatabaseName">The database pg_cron is created in (<c>cron.database_name</c>).</param>
    /// <param name="JobDatabase">The database the job runs in (<c>cron.job.database</c>).</param>
    /// <param name="RunId">NULL on a job row.</param>
    /// <param name="Status"><c>succeeded</c> or <c>failed</c> on a run row, NULL on a job row.</param>
    /// <param name="ReturnMessage">The first line of pg_cron's return message, at most <see cref="ReturnMessageMaxChars"/> characters.</param>
    public readonly record struct Row(
        string? DatabaseName,
        long? JobId,
        string? JobName,
        string? Schedule,
        string? JobDatabase,
        string? JobUsername,
        bool? Active,
        long? RunId,
        string? Status,
        string? ReturnMessage,
        DateTime? StartTime,
        DateTime? EndTime);

    /* {name} and {active} are the cron.job columns jobname (1.3) and active (1.1) added, typed NULL below that. The run branch is absent below 1.3, where
       cron.job_run_details does not exist. $since is the high-water mark as a timestamp without time zone, UTC, the store's own convention. The run
       branch joins cron.job with a LEFT JOIN so a run of a job that was unscheduled since keeps its outcome with NULL job columns.
       Timestamps are AT TIME ZONE 'UTC' for the same reason pg_replication_slots does it: a bare timestamptz reads back in the session zone. */
    private const string JobBranch = @"
SELECT
    current_database()::text                  AS database_name,
    j.jobid::bigint                           AS job_id,
    {name}                                    AS job_name,
    j.schedule::text                          AS schedule,
    j.database::text                          AS job_database,
    j.username::text                          AS job_username,
    {active}                                  AS active,
    NULL::bigint                              AS run_id,
    NULL::text                                AS status,
    NULL::text                                AS return_message,
    NULL::timestamp                           AS start_time,
    NULL::timestamp                           AS end_time
FROM cron.job AS j";

    private const string RunBranch = @"
UNION ALL
(
    SELECT
        current_database()::text                                                      AS database_name,
        d.jobid::bigint                                                               AS job_id,
        {jname}                                                                       AS job_name,
        j.schedule::text                                                              AS schedule,
        j.database::text                                                              AS job_database,
        j.username::text                                                              AS job_username,
        {jactive}                                                                     AS active,
        d.runid::bigint                                                               AS run_id,
        d.status::text                                                                AS status,
        left(split_part(d.return_message, chr(10), 1), " + "{max}" + @")             AS return_message,
        d.start_time AT TIME ZONE 'UTC'                                               AS start_time,
        d.end_time AT TIME ZONE 'UTC'                                                 AS end_time
    FROM
    (
        SELECT d0.jobid, d0.runid, d0.status, d0.return_message, d0.start_time, d0.end_time,
               rank() OVER (ORDER BY d0.end_time) AS end_rank
        FROM cron.job_run_details AS d0
        WHERE d0.end_time IS NOT NULL
        AND   d0.status IN ('succeeded', 'failed')
        AND   (d0.end_time AT TIME ZONE 'UTC') > @since
    ) AS d
    LEFT JOIN cron.job AS j
      ON j.jobid = d.jobid
    WHERE d.end_rank <= " + "{cap}" + @"
    ORDER BY d.end_time, d.runid
)";

    /* One row with neither a job id nor a run id when a table's row security applies and no USING (true) policy covers this login.
       row_security_active stays true under such a policy, so it does not decide alone. */
    private const string HiddenBranch = @"
UNION ALL
SELECT
    NULL::text, NULL::bigint, NULL::text, NULL::text, NULL::text, NULL::text, NULL::boolean,
    NULL::bigint, NULL::text, NULL::text, NULL::timestamp, NULL::timestamp
WHERE ";

    private const string HiddenTest = @"
(
    row_security_active('{table}')
    AND NOT EXISTS
    (
        SELECT 1
        FROM pg_catalog.pg_policy AS p
        WHERE p.polrelid = '{table}'::regclass
        AND   p.polpermissive
        AND   p.polcmd IN ('r', '*')
        AND   pg_get_expr(p.polqual, p.polrelid) = 'true'
        AND   (p.polroles = '{0}'::oid[]
               OR EXISTS (SELECT 1 FROM unnest(p.polroles) AS r(role_oid) WHERE pg_has_role(current_user, r.role_oid, 'USAGE')))
    )
)";

    /* #12103: the cut is on end time, not on a row count. The host keeps one timestamp mark and reads strictly past it, so a run tied on end_time with the
       last run of a full page, but beyond the cap, would be skipped by the next read. rank() gives every run of a tie the rank of the first of them, so a tie
       that starts inside the cap is read whole (the page then holds a few more rows than the cap), and the mark moves past a time that is read completely.
       (end_time, runid) as a mark would say the same thing, and the store holds no second mark column to keep it in. */
    internal static string BuildQueryText(Version? extensionVersion, int maxRuns = MaxRunsPerCollection)
    {
        /* An extension version the host could not read is treated as current: the collector only reaches this point in a database where pg_cron is
           created, and a version string that does not parse is a build newer than this code knows. */
        var hasNames = extensionVersion is null || extensionVersion >= NamedJobsVersion;
        var hasActive = extensionVersion is null || extensionVersion >= ActiveJobsVersion;
        var hasRuns = extensionVersion is null || extensionVersion >= RunDetailsVersion;

        var text = JobBranch
            .Replace("{name}", hasNames ? "j.jobname::text" : "NULL::text", StringComparison.Ordinal)
            .Replace("{active}", hasActive ? "j.active" : "NULL::boolean", StringComparison.Ordinal);

        if (hasRuns)
        {
            text += RunBranch
                .Replace("{jname}", hasNames ? "j.jobname::text" : "NULL::text", StringComparison.Ordinal)
                .Replace("{jactive}", hasActive ? "j.active" : "NULL::boolean", StringComparison.Ordinal)
                .Replace("{max}", ReturnMessageMaxChars.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal)
                .Replace("{cap}", maxRuns.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal);
        }

        text += HiddenBranch + HiddenTest.Replace("{table}", "cron.job", StringComparison.Ordinal);
        if (hasRuns)
        {
            text += "\nOR " + HiddenTest.Replace("{table}", "cron.job_run_details", StringComparison.Ordinal);
        }

        return text;
    }

    public override string Name => "pg_cron_job_runs";

    public override string TargetTable => "pg_cron_job_runs";

    /// <summary>A plain table on every store: five-minute rows with a time index, and a hypertable would move the refresh grid for no gain.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite has no PostgreSQL targets.</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>The high-water mark: the newest stored end time. Job rows carry NULL here and do not move it.</summary>
    public override string? WatermarkColumn => "end_time";

    /// <summary>
    /// Every PostgreSQL primary, Aurora and RDS included: they ship pg_cron. A target without it records the missing-extension outcome.
    /// pg_cron runs no job on a replica, whose copy of the run table would report each failed run again (#13234).
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsInRecovery;

    /// <summary>Per database, because the read has to be sent in the one database that has pg_cron created. See the type header.</summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

    /// <summary>The database pg_cron is created in. The host sweeps it alone.</summary>
    public override string? SingleDatabaseSetting => "cron.database_name";

    /// <summary>Preloaded (<c>shared_preload_libraries</c>, which is what makes it run jobs) and created in <c>cron.database_name</c> only.</summary>
    public override IReadOnlyList<PgExtensionDependency> RequiredPgExtensions { get; } = new[]
    {
        new PgExtensionDependency("pg_cron", PgExtensionInstallKind.SharedPreloadLibraries),
    };

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        Version? version = null;
        if (context.PgExtensionVersion("pg_cron") is { } text)
        {
            /* "1.6" parses, "1.6.2" parses, and a version with a suffix does not: it then reads as current, which is the newest shape. */
            _ = Version.TryParse(text, out version);
        }

        var since = context.Watermark ?? DateTime.UtcNow - FirstCollectionWindow;
        return new CollectorQuery(
            BuildQueryText(version),
            new[] { new CollectorParameter("@since", since, CollectorParameterType.DateTime2) });
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("job_id", CollectorColumnType.BigInt),
        new CollectorColumn("job_name", CollectorColumnType.Varchar),
        new CollectorColumn("schedule", CollectorColumnType.Varchar),
        new CollectorColumn("job_database", CollectorColumnType.Varchar),
        new CollectorColumn("job_username", CollectorColumnType.Varchar),
        new CollectorColumn("active", CollectorColumnType.Boolean),
        new CollectorColumn("run_id", CollectorColumnType.BigInt),
        new CollectorColumn("status", CollectorColumnType.Varchar),
        new CollectorColumn("return_message", CollectorColumnType.Varchar),
        new CollectorColumn("start_time", CollectorColumnType.Timestamp),
        new CollectorColumn("end_time", CollectorColumnType.Timestamp),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.IsDBNull(1) && reader.IsDBNull(7))
            {
                context.Measure(JobsHiddenMeasurement, 1);
                continue;
            }

            rows.Add(new Row(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                JobId: reader.IsDBNull(1) ? null : reader.GetInt64(1),
                JobName: reader.IsDBNull(2) ? null : reader.GetString(2),
                Schedule: reader.IsDBNull(3) ? null : reader.GetString(3),
                JobDatabase: reader.IsDBNull(4) ? null : reader.GetString(4),
                JobUsername: reader.IsDBNull(5) ? null : reader.GetString(5),
                Active: reader.IsDBNull(6) ? null : reader.GetBoolean(6),
                RunId: reader.IsDBNull(7) ? null : reader.GetInt64(7),
                Status: reader.IsDBNull(8) ? null : reader.GetString(8),
                ReturnMessage: reader.IsDBNull(9) ? null : reader.GetString(9),
                StartTime: reader.IsDBNull(10) ? null : reader.GetDateTime(10),
                EndTime: reader.IsDBNull(11) ? null : reader.GetDateTime(11)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.DatabaseName)
            .Value(row.JobId)
            .Value(row.JobName)
            .Value(row.Schedule)
            .Value(row.JobDatabase)
            .Value(row.JobUsername)
            .Value(row.Active)
            .Value(row.RunId)
            .Value(row.Status)
            .Value(row.ReturnMessage)
            .Value(row.StartTime)
            .Value(row.EndTime);
    }
}
