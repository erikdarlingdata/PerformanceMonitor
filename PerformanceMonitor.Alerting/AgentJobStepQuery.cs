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
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The msdb job and step a session's <c>program_name</c> names (#3497), parsed once so resolver and card agree.
/// </summary>
/// <param name="JobId">msdb's <c>sysjobs.job_id</c>. See <see cref="AgentJobStepQuery.TryParseProgramName"/> for the
/// byte order.</param>
/// <param name="StepId">The 1-based step number from the program name's <c>Step n</c> suffix.</param>
public readonly record struct AgentJobStepKey(Guid JobId, int StepId);

/// <summary>
/// The name half: one msdb lookup's answer for an <see cref="AgentJobStepKey"/>. <see cref="StepName"/> is null when
/// <c>sysjobsteps</c> has no row for the step id (deleted or renumbered), and the card then names the job and step number.
/// </summary>
public sealed record AgentJobStepNames(string JobName, string? StepName);

/// <summary>
/// The Long-Running Query card's Agent-job annotation (#3497): the <c>program_name</c> parse and the live msdb name
/// lookup. It annotates and never gates, re-tiers or filters an alert.
///
/// <para>Not a collected read, like <see cref="FailedJobsQuery"/>: hosts run <see cref="BuildSql"/> at fire time.
/// Every failure (no SELECT on msdb job tables, transient fault, deleted job) gives an empty map, and the card shows
/// the raw job-id marker.</para>
/// </summary>
public static class AgentJobStepQuery
{
    /// <summary>
    /// The machine-emitted prefix of a T-SQL job step's session (<c>sys.dm_exec_sessions.program_name</c>). Matched with
    /// <see cref="StringComparison.Ordinal"/> because SQL Agent emits exactly this casing. The CDC filter in
    /// <c>QuerySnapshotsCollector</c> matches the same prefix server-side (<c>LIKE N'SQLAgent - TSQL JobStep (Job 0x%'</c>).
    /// </summary>
    public const string ProgramNamePrefix = "SQLAgent - TSQL JobStep (Job 0x";

    /// <summary>binary(16) rendered as hex — always 32 characters in the program name.</summary>
    private const int JobIdHexLength = 32;

    private const string StepSeparator = " : Step ";

    /// <summary>
    /// Parses <c>SQLAgent - TSQL JobStep (Job 0x&lt;hex&gt; : Step &lt;n&gt;)</c>. False for anything else.
    ///
    /// <para>The hex is <c>job_id</c> CONVERTed to <c>binary(16)</c>, the layout <see cref="Guid(byte[])"/> reads, so no
    /// byte swapping. <c>new Guid(hex)</c> builds a wrong guid that silently matches no job.
    /// <c>AgentJobStepQueryTests</c> pins the round trip.</para>
    /// </summary>
    public static bool TryParseProgramName(string? programName, out AgentJobStepKey key)
    {
        key = default;
        if (programName is null || !programName.StartsWith(ProgramNamePrefix, StringComparison.Ordinal))
        {
            return false;
        }

        int hexStart = ProgramNamePrefix.Length;
        int separatorIndex = programName.IndexOf(StepSeparator, hexStart, StringComparison.Ordinal);
        if (separatorIndex - hexStart != JobIdHexLength) /* -1 (absent) also fails: negative ≠ 32 */
        {
            return false;
        }

        byte[] jobIdBytes;
        try
        {
            jobIdBytes = Convert.FromHexString(programName.AsSpan(hexStart, JobIdHexLength));
        }
        catch (FormatException)
        {
            return false;
        }

        /* The step number runs from the separator to the closing paren, which must be the LAST
           character — a strict tail parse, so trailing garbage fails rather than half-matching. */
        int stepStart = separatorIndex + StepSeparator.Length;
        if (programName.Length < stepStart + 2 || programName[^1] != ')')
        {
            return false;
        }

        var stepSpan = programName.AsSpan(stepStart, programName.Length - stepStart - 1);
        if (!int.TryParse(stepSpan, NumberStyles.None, CultureInfo.InvariantCulture, out int stepId))
        {
            return false;
        }

        key = new AgentJobStepKey(new Guid(jobIdBytes), stepId);
        return true;
    }

    /// <summary>
    /// The job id spelled the way <c>program_name</c> spells it (uppercase hex of the binary(16) layout), the raw marker of the
    /// unresolved annotation. Round-trips <see cref="TryParseProgramName"/>.
    /// </summary>
    public static string ToProgramNameHex(Guid jobId) => Convert.ToHexString(jobId.ToByteArray());

    /// <summary>Parameter name for pair <paramref name="index"/>'s job id — hosts bind it as
    /// <c>uniqueidentifier</c>, so the engine's own type system does the compare (no string joins).</summary>
    public static string JobIdParameter(int index) => "@job_id" + index.ToString(CultureInfo.InvariantCulture);

    /// <summary>Parameter name for pair <paramref name="index"/>'s step id (int).</summary>
    public static string StepIdParameter(int index) => "@step_id" + index.ToString(CultureInfo.InvariantCulture);

    /// <summary>
    /// One round trip for every (job, step) pair a firing card needs. The display cap bounds <paramref name="pairCount"/> at 3.
    /// INNER JOIN on <c>sysjobs</c>: a job deleted since capture returns no row, so the card stays unresolved. LEFT JOIN on
    /// <c>sysjobsteps</c>: a missing or renumbered step still names the job.
    /// </summary>
    public static string BuildSql(int pairCount)
    {
        if (pairCount < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(pairCount), pairCount, "At least one (job, step) pair is required.");
        }

        var pairs = new StringBuilder();
        for (int i = 0; i < pairCount; i++)
        {
            if (i > 0)
            {
                pairs.Append(", ");
            }

            pairs.Append('(').Append(JobIdParameter(i)).Append(", ").Append(StepIdParameter(i)).Append(')');
        }

        return @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    job_id = CONVERT(varchar(36), j.job_id),
    step_id = k.step_id,
    job_name = j.name,
    step_name = js.step_name
FROM (VALUES " + pairs + @") AS k (job_id, step_id)
JOIN msdb.dbo.sysjobs AS j
  ON j.job_id = k.job_id
LEFT JOIN msdb.dbo.sysjobsteps AS js
  ON  js.job_id = k.job_id
  AND js.step_id = k.step_id
OPTION(RECOMPILE);";
    }

    /// <summary>
    /// Maps <see cref="BuildSql"/>'s rows (job_id, step_id, job_name, step_name, in that ordinal order) into the card's lookup.
    /// A pair with no entry renders as unresolved.
    /// </summary>
    public static async Task<Dictionary<AgentJobStepKey, AgentJobStepNames>> ReadAsync(
        DbDataReader reader, CancellationToken cancellationToken)
    {
        var names = new Dictionary<AgentJobStepKey, AgentJobStepNames>();

        while (await reader.ReadAsync(cancellationToken))
        {
            var key = new AgentJobStepKey(
                Guid.Parse(reader.GetString(0)),
                Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture));
            names[key] = new AgentJobStepNames(
                reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3));
        }

        return names;
    }
}
