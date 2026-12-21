/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// One prior persisted occurrence of a diagnostic chain, as the finding stores return it for <see cref="RecurrenceLabeler"/>,
/// collapsed to one row per (chain, root key, local hour bucket) because the engine re-persists the same story every cycle
/// (<see cref="FindingOccurrences"/>). <see cref="LocalBucket"/> is the persisted <c>analysis_time</c> shifted onto the target's
/// clock and truncated to the hour, so its Hour, DayOfWeek and Date are the slot. Its Kind is Unspecified on purpose: it is not
/// UTC. <see cref="StoryText"/> is carried only for <c>RUNNING_JOBS</c>-rooted rows and is null otherwise, since a prior week's
/// job name survives only in the frozen job card (<see cref="Fact.ObjectName"/> is not a finding-row column).
/// <see cref="ChainFiredHours"/> (#7450) is the distinct hours of the read window the chain has a saved row in and
/// <see cref="ChainSpanHours"/> the hours from its first to its last saved row, both ends counted. Both are the same for every
/// row of one chain, and 0 when the store did not say.
/// </summary>
public sealed record PriorOccurrence(string StoryPathHash, string RootFactKey, DateTime LocalBucket, string? StoryText, int ChainFiredHours = 0, int ChainSpanHours = 0);

/// <summary>
/// What one finding-store read of the prior weeks returns to <see cref="RecurrenceLabeler.Label"/>.
/// <see cref="UtcOffsetMinutes"/> is the target's offset from <c>server_properties.utc_offset_minutes</c>, or null when the store
/// has none (the on-load collector has not run, or a PostgreSQL target). Null means every
/// <see cref="PriorOccurrence.LocalBucket"/> is UTC, and the labeler says so in its sentence.
/// <para><see cref="ReferenceLocal"/> is the pass's reference instant on the target's clock, from the same
/// <c>LocalClockWindow</c> that shifted every LocalBucket (#4737), so both sit on one offset. Kind Unspecified. The labeler does
/// no offset arithmetic of its own.</para>
/// </summary>
public sealed record PriorOccurrenceRead(int? UtcOffsetMinutes, DateTime ReferenceLocal, IReadOnlyList<PriorOccurrence> Occurrences)
{
    /// <summary>The read that labels nothing: no offset, no rows. What a store returns when it could not read.</summary>
    public static PriorOccurrenceRead Empty { get; } = new(null, default, Array.Empty<PriorOccurrence>());
}

/// <summary>
/// The recurrence label a finding carries, read back off its frozen story text by <see cref="RecurrenceLabeler.TryReadLabel"/>
/// so the MCP <c>get_analysis_findings</c> twins can publish it as fields. <see cref="RecurrenceWeeks"/> is the
/// consecutive-week count the sentence states (null when not labelled recurring). <see cref="MaintenanceWindowMoved"/> is
/// whether the moved-window sentence is present.
/// </summary>
public sealed record RecurrenceLabel(int? RecurrenceWeeks, bool MaintenanceWindowMoved)
{
    /// <summary>True when the recurring-at-this-hour sentence is present — the flag the ruling names.</summary>
    public bool RecurringAtThisHour => RecurrenceWeeks is not null;
}

/// <summary>
/// Labels, and only labels, the stories of one analysis pass whose diagnostic chain keeps a weekly schedule (#3653 item 3).
/// Two labels, each one sentence appended to the story's frozen advice plus a few metadata keys. Neither touches
/// <see cref="AnalysisStory.Severity"/>: a weekly problem is still a problem, so the label is not a discount (#3538 A9 proposed
/// scoring and was ruled out). A test pins a labelled story's Severity byte-identical to the unlabelled one.
///
/// <para><b>Recurring at this hour.</b> The chain is <see cref="AnalysisStory.StoryPathHash"/>. The slot is the hour x weekday
/// of the pass's reference instant (the window's end) on the target's clock: UTC plus <c>server_properties.utc_offset_minutes</c>
/// when the store carries it, else UTC with the sentence saying so. Where the target reports a zone id (SQL Server 2022 and
/// later, Azure SQL) each row is shifted by the offset in force at its own <c>analysis_time</c> (#4737), else the one reported
/// offset applies to every row. "Fired in week W's slot" is at least one persisted row for the chain whose shifted
/// <c>analysis_time</c> falls in that slot W weeks back. The store collapses per-cycle duplication
/// (<see cref="FindingOccurrences"/>). The label needs <see cref="MinimumConsecutiveWeeks"/> consecutive weeks counting this
/// one, and a gap resets the run. The read spans <see cref="LookbackDays"/>, so the stated count tops out at four: a floor,
/// not a measurement.</para>
///
/// <para><b>Maintenance window moved.</b> A weekly Agent job that slides (Thursday 02:00 last week, Tuesday 03:00 this week)
/// defeats the recurrence label by construction. When this pass carries the fired job by name (#3632, #3709, #3693), and last
/// week's persisted <c>RUNNING_JOBS</c>-rooted card names the same job in a different slot and not in this one, every story this
/// pass ties to the job (its path carries <c>RUNNING_JOBS</c>, or its frozen text carries <see cref="JobLinkMarker"/>) gets one
/// sentence naming the job and both slots. Last week only: a job that moved twice is two moves, each said in its own week. The
/// prior name is read off the frozen job card (<see cref="TryReadJobName"/>) because the finding row has no object-name
/// column, so a row with no job name labels nothing.</para>
///
/// <para><b>Where it runs.</b> After <c>FactAdvice.PopulateStoryText</c>, <c>InferenceEngine.ClusterIntoIncidents</c> /
/// <c>IncidentId.StampClusters</c> and <c>AnomalyIncidentReconciler.Reconcile</c>, and before the finding store copies
/// StoryText onto the persisted finding, so every card, email and MCP read renders the sentence (read back with
/// <see cref="FactAdvice.TryReadStoryText"/>, re-frozen with <see cref="FactAdvice.SerializeForStoryText"/>). It is its own step
/// because it needs a store read the story pipeline lacks, the prior weeks, one statement per pass
/// (<c>PgFindingStore.GetPriorOccurrencesAsync</c> / Lite <c>FindingStore.GetPriorOccurrencesAsync</c>). The class is pure over
/// the result. A store that could not read returns <see cref="PriorOccurrenceRead.Empty"/> and the pass labels nothing.</para>
///
/// <para>Metadata rides on <see cref="AnalysisStory.RootFactMetadata"/> as a copy of the dictionary, because the engine hands
/// the story the root fact's own dictionary by reference. Only the sentence is persisted, and the MCP twins recover the flag
/// with <see cref="TryReadLabel"/>.</para>
/// </summary>
public static class RecurrenceLabeler
{
    /// <summary>
    /// How far back the store reads, in days: three weeks, so the oldest slot examined is three weeks ago and the stated count can
    /// reach four. A findings retention shorter than this (<c>AnalysisRetentionDefaults.FindingsRetentionDays</c>) truncates the count.
    /// </summary>
    public const int LookbackDays = 21;

    /// <summary>
    /// Consecutive weeks (counting this pass) before a chain is labelled recurring: three, the number the
    /// issue proposed and the ruling kept. Two is a coincidence; three same-slot weeks in a row is a schedule.
    /// </summary>
    public const int MinimumConsecutiveWeeks = 3;

    /// <summary>
    /// The largest share of its own span a chain may fire in and still be called recurring at one hour (#7450). A chain that fired in
    /// more of the hours between its first and last saved row fires nearly all the time, so its same-slot weeks say nothing about a
    /// schedule. The span is the chain's own because the store keeps no record of a pass that saved nothing. One half is a judgment:
    /// any value from about 0.1 to 0.9 separates the cases seen so far.
    /// </summary>
    public const double MaximumFiredHourShare = 0.5;

    /// <summary>The long-running-job fact key — the maintenance edges' destination (#3632) and the moved-window arm's subject.</summary>
    public const string JobKey = "RUNNING_JOBS";

    /// <summary>
    /// The leading text of the sentence that ties a card to the fired job, written by <c>FactAdvice.LinkedJobClause</c> and
    /// <c>AnomalyIncidentReconciler.JobSentenceMarker</c> (#3709). A story whose frozen Investigation carries it is linked to the job
    /// even when its path is not (another story consumed the job first). Restated here so this file depends on no other constant, and
    /// a test pins the two spellings equal.
    /// </summary>
    public const string JobLinkMarker = "RUNNING_JOBS fired in the same window";

    /// <summary>Every recurring sentence starts with this — the ruling's own words — so the append is idempotent and a reader can find it without pinning the prose.</summary>
    public const string RecurringMarker = "Recurring at this hour:";

    /// <summary>Every moved-window sentence starts with this, for the same two reasons as <see cref="RecurringMarker"/>.</summary>
    public const string MovedWindowMarker = "Maintenance window moved:";

    /// <summary>Metadata key: 1 when the story is labelled recurring. Doubles-only dictionary, so a flag is 1, never true.</summary>
    public const string RecurringMetadataKey = "recurring_at_this_hour";

    /// <summary>Metadata key: the consecutive-week count the sentence states (this pass included).</summary>
    public const string RecurrenceWeeksMetadataKey = "recurrence_weeks";

    /// <summary>Metadata key: the slot's hour (0–23) on the clock the sentence names.</summary>
    public const string RecurrenceHourMetadataKey = "recurrence_local_hour";

    /// <summary>Metadata key: the slot's weekday, 0 = Sunday … 6 = Saturday — <c>EXTRACT(DOW)</c>'s and <see cref="System.DayOfWeek"/>'s shared convention.</summary>
    public const string RecurrenceDayOfWeekMetadataKey = "recurrence_local_dow";

    /// <summary>Metadata key: 1 when the story carries the moved-window sentence.</summary>
    public const string MovedWindowMetadataKey = "maintenance_window_moved";

    /// <summary>Metadata key: the hour the job's earliest slot fell in LAST week.</summary>
    public const string MovedFromHourMetadataKey = "maintenance_window_last_week_hour";

    /// <summary>Metadata key: the weekday (0 = Sunday) the job's earliest slot fell on LAST week.</summary>
    public const string MovedFromDayOfWeekMetadataKey = "maintenance_window_last_week_dow";

    /// <summary>
    /// The lower bound of the store read for a pass anchored at <paramref name="referenceUtc"/>: the lookback plus one hour of
    /// slack, because the slot three weeks ago starts up to an hour before <c>referenceUtc - 21 days</c>. The store applies the
    /// hour x weekday filter, so the slack admits no wrong-slot row. The upper bound is the reference itself: earlier passes inside
    /// the same hour are the same week's slot, which the labeler ignores.
    /// </summary>
    public static DateTime ReadLowerBoundUtc(DateTime referenceUtc) =>
        referenceUtc.AddDays(-LookbackDays).AddHours(-1);

    /// <summary>
    /// Labels this pass's <paramref name="stories"/> from the prior weeks the store read. Mutates only
    /// <see cref="AnalysisStory.StoryText"/> and <see cref="AnalysisStory.RootFactMetadata"/> (replaced with a copy) on the stories it
    /// labels, never <see cref="AnalysisStory.Severity"/>. Absolution stories and stories at severity 0 are skipped because the
    /// stores drop them before they become findings. <paramref name="facts"/> is the run's full scored fact list, read only for the
    /// fired <c>RUNNING_JOBS</c> fact's <see cref="Fact.ObjectName"/> (the #3709 predicate: base severity above zero), and null
    /// skips only the moved-window arm. The reference instant (<c>AnalysisContext.TimeRangeEnd</c>) arrives on the target's clock as
    /// <see cref="PriorOccurrenceRead.ReferenceLocal"/>. A null or empty <paramref name="prior"/> labels nothing.
    /// </summary>
    public static void Label(
        IReadOnlyList<AnalysisStory> stories,
        IReadOnlyList<Fact>? facts,
        PriorOccurrenceRead? prior)
    {
        if (stories is null || stories.Count == 0 || prior is null || prior.Occurrences is null || prior.Occurrences.Count == 0)
            return;

        var offsetKnown = prior.UtcOffsetMinutes.HasValue;
        var referenceBucket = TruncateToHour(prior.ReferenceLocal);

        // The prior weeks, indexed two ways off one read: by chain -> the weeks-ago it fired in THIS slot
        // (the recurrence arm), and the job-rooted rows with their slot and the name their frozen card
        // carries (the moved-window arm). Week 0 — earlier passes today, in this hour or another — is
        // dropped here: it is this week, not a prior one, on either arm.
        var sameSlotWeeksByChain = new Dictionary<string, HashSet<int>>(StringComparer.Ordinal);
        var firedHoursByChain = new Dictionary<string, (int Fired, int Span)>(StringComparer.Ordinal);
        var priorJobRows = new List<(int WeeksAgo, DateTime Bucket, string? JobName)>();

        foreach (var occurrence in prior.Occurrences)
        {
            if (occurrence is null)
                continue;

            var weeksAgo = WeeksAgo(referenceBucket.Date, occurrence.LocalBucket.Date);
            if (weeksAgo < 1)
                continue;

            if (SameSlot(occurrence.LocalBucket, referenceBucket) && !string.IsNullOrEmpty(occurrence.StoryPathHash))
            {
                if (!sameSlotWeeksByChain.TryGetValue(occurrence.StoryPathHash, out var weeks))
                    sameSlotWeeksByChain[occurrence.StoryPathHash] = weeks = new HashSet<int>();
                weeks.Add(weeksAgo);
                firedHoursByChain[occurrence.StoryPathHash] = (occurrence.ChainFiredHours, occurrence.ChainSpanHours);
            }

            if (string.Equals(occurrence.RootFactKey, JobKey, StringComparison.Ordinal))
                priorJobRows.Add((weeksAgo, occurrence.LocalBucket, TryReadJobName(occurrence.StoryText)));
        }

        // This pass's fired job, by name — the same fact and the same predicate the #3709 fold reads. Null
        // (no facts, no fact, a quiet job, or a store whose job_name was NULL) means the moved-window arm has
        // no name to compare last week's against, and says nothing rather than guessing.
        var jobFact = facts?.FirstOrDefault(f => f is not null && string.Equals(f.Key, JobKey, StringComparison.Ordinal) && f.BaseSeverity > 0);
        var jobName = string.IsNullOrEmpty(jobFact?.ObjectName) ? null : jobFact!.ObjectName;

        // Last week's slots for this job, by name. "Moved" needs at least one and none in this pass's slot (the same slot is
        // recurring, which the arm above covers). Rows on two or more non-adjacent dates are not one weekly slot (#4737): a nightly
        // job has a row every night, and naming its oldest hour would say a job moved that never did.
        List<DateTime>? lastWeekSlotsForJob = null;
        if (jobName is not null)
        {
            lastWeekSlotsForJob = priorJobRows
                .Where(r => r.WeeksAgo == 1 && r.JobName is not null && string.Equals(r.JobName, jobName, StringComparison.OrdinalIgnoreCase))
                .Select(r => r.Bucket)
                .ToList();
            if (lastWeekSlotsForJob.Count == 0 || lastWeekSlotsForJob.Any(b => SameSlot(b, referenceBucket)) || SpansSeparateDates(lastWeekSlotsForJob))
                lastWeekSlotsForJob = null;
        }

        // Fact key -> whether its collector source reads a standing state, read once per pass. A story ROOTED in a
        // standing state (#6132 settings, #7416 free space) is the same story at every hour, so "recurring at this
        // hour" says nothing true about it: the hour the pass happens to run in is not part of what it found. The
        // root decides, not the whole chain: DB_CONFIG -> LCK_M_S is the setting's story with a wait at the end.
        var standingByKey = BuildStandingByKey(facts);

        foreach (var story in stories)
        {
            if (story is null || story.IsAbsolution || story.Severity <= 0)
                continue;

            if (!string.IsNullOrEmpty(story.StoryPathHash)
                && !IsConfigRoot(story.RootFactKey)
                && !IsRootedInStandingState(story, standingByKey)
                && !FiresMostOfTheTime(firedHoursByChain.GetValueOrDefault(story.StoryPathHash))
                && sameSlotWeeksByChain.TryGetValue(story.StoryPathHash, out var weeks))
            {
                // Consecutive from this week backwards: this pass is week 0 and counts; each prior week counts
                // only while the one before it did. {1,2} -> 3; {1} -> 2; {1,3} -> 2 (the gap at 2 ends the run).
                var consecutive = 1;
                while (weeks.Contains(consecutive))
                    consecutive++;

                if (consecutive >= MinimumConsecutiveWeeks)
                    ApplyRecurring(story, consecutive, referenceBucket, offsetKnown);
            }

            if (lastWeekSlotsForJob is not null && CarriesTheJob(story))
                ApplyMovedWindow(story, jobName!, lastWeekSlotsForJob.Min(), referenceBucket, offsetKnown);
        }
    }

    /// <summary>
    /// A chain rooted in a configuration fact (#7450): <c>DB_CONFIG</c> and the other config advisory roots, and any
    /// <c>CONFIG_PG_*</c> key. A setting holds its value at every hour, so it cannot keep a schedule.
    /// </summary>
    private static bool IsConfigRoot(string? rootFactKey) =>
        !string.IsNullOrEmpty(rootFactKey)
        && (InferenceEngine.IsConfigAdvisoryRoot(rootFactKey)
            || rootFactKey.StartsWith("CONFIG_PG_", StringComparison.Ordinal));

    /// <summary>
    /// True when the chain fired in more than <see cref="MaximumFiredHourShare"/> of the hours from its first saved row in the read
    /// window to its last (#7450). Either count unknown (0) says nothing.
    /// </summary>
    private static bool FiresMostOfTheTime((int Fired, int Span) hours) =>
        hours.Fired > 0
        && hours.Span > 0
        && hours.Fired > hours.Span * MaximumFiredHourShare;

    /// <summary>
    /// Key -> "this fact reads a standing state" for every fact of the pass (#6132, #7416). A key whose facts
    /// disagree counts as standing only when every one of them is.
    /// </summary>
    private static Dictionary<string, bool> BuildStandingByKey(IReadOnlyList<Fact>? facts)
    {
        var map = new Dictionary<string, bool>(StringComparer.Ordinal);
        if (facts is null)
            return map;

        foreach (var fact in facts)
        {
            if (fact is null || string.IsNullOrEmpty(fact.Key))
                continue;

            var isStanding = FactKinds.IsStandingStateSource(fact.Source);
            map[fact.Key] = map.TryGetValue(fact.Key, out var seen) ? seen && isStanding : isStanding;
        }

        return map;
    }

    /// <summary>
    /// True when the story's root fact is a standing state: a setting or free-space level (<see cref="FactKinds.IsStandingStateSource"/>),
    /// or a key the engine roots as a standing advisory at any severity (<see cref="InferenceEngine.IsConfigAdvisoryRoot"/>: missing
    /// index, plan warning, plan-cache bloat). Such a story has no time series to recur. A root with no fact in the pass and no
    /// advisory key cannot be classified and stays eligible.
    /// </summary>
    private static bool IsRootedInStandingState(AnalysisStory story, Dictionary<string, bool> standingByKey)
    {
        var root = story.Path is { Count: > 0 } ? story.Path[0] : story.RootFactKey;
        if (string.IsNullOrEmpty(root))
            return false;

        return (standingByKey.TryGetValue(root, out var isStanding) && isStanding)
            || FactKinds.IsStandingStateKey(root);
    }

    /// <summary>
    /// Reads the recurrence label back off a finding's frozen story text, for read surfaces that hold only the persisted row. Null
    /// for empty, legacy (non-JSON) or unlabelled text. The weeks count is parsed from this class's own marker and fixed phrasing
    /// (<c>for N consecutive weeks.</c>).
    /// </summary>
    public static RecurrenceLabel? TryReadLabel(string? storyText)
    {
        var advice = FactAdvice.TryReadStoryText(storyText);
        if (advice is null)
            return null;

        var investigation = advice.Investigation ?? string.Empty;
        int? weeks = null;
        var recurring = RecurringWeeksPattern.Match(investigation);
        if (recurring.Success && int.TryParse(recurring.Groups[1].Value, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed))
            weeks = parsed;

        var moved = investigation.Contains(MovedWindowMarker, StringComparison.Ordinal);
        if (weeks is null && !moved)
            return null;

        return new RecurrenceLabel(weeks, moved);
    }

    /// <summary>
    /// The job name a frozen <c>RUNNING_JOBS</c> card carries, or null. <c>FactAdvice.ComposeRunningJobs</c> (#3693) opens the
    /// headline with <c>Agent job `name`</c> when the collector named the fact, and the backticked token is read off the headline
    /// because it is the most stable of the three fields. A card with no name returns null and matches nothing. A test pins this
    /// reader against the composer's live output.
    /// </summary>
    public static string? TryReadJobName(string? storyText)
    {
        var advice = FactAdvice.TryReadStoryText(storyText);
        if (advice is null || string.IsNullOrEmpty(advice.Headline))
            return null;

        var match = JobNamePattern.Match(advice.Headline);
        return match.Success && match.Groups[1].Value.Length > 0 ? match.Groups[1].Value : null;
    }

    /// <summary>
    /// Whole weeks between two calendar days, nearest: 7 days is 1, 14 is 2, and a job row four to ten days back is "last week" (a
    /// weekly job that slid a day or two is still the weekly job). Rows in the same hour x weekday slot differ by a multiple of seven
    /// days, so the rounding matters only to the moved-window arm. Days 0 to 3 round to 0, which both arms drop as this week.
    /// </summary>
    internal static int WeeksAgo(DateTime referenceDate, DateTime occurrenceDate) =>
        (int)Math.Round((referenceDate.Date - occurrenceDate.Date).TotalDays / 7.0, MidpointRounding.AwayFromZero);

    private static bool SameSlot(DateTime a, DateTime b) =>
        a.Hour == b.Hour && a.DayOfWeek == b.DayOfWeek;

    /// <summary>
    /// Whether the buckets cover two or more calendar dates that are not adjacent (#4737). A run that crosses midnight covers two
    /// adjacent dates and is one run. A job with a row on every night, or on two separate days, is not a single weekly slot that
    /// could have slid.
    /// </summary>
    private static bool SpansSeparateDates(List<DateTime> buckets) =>
        (buckets.Max(b => b.Date) - buckets.Min(b => b.Date)).TotalDays > 1;

    /// <summary>The slot's start on the target's wall clock — Kind-Unspecified, like the store's buckets: it is not a UTC instant.</summary>
    private static DateTime TruncateToHour(DateTime value) =>
        new(value.Year, value.Month, value.Day, value.Hour, 0, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// A story this pass ties to the fired job: its path consumed <c>RUNNING_JOBS</c> (the job-rooted story, or a symptom story that
    /// reached it through a #3632 edge), or its frozen Investigation carries the job link (<see cref="JobLinkMarker"/>).
    /// </summary>
    private static bool CarriesTheJob(AnalysisStory story)
    {
        if (story.Path is { Count: > 0 } && story.Path.Contains(JobKey))
            return true;
        if (string.Equals(story.RootFactKey, JobKey, StringComparison.Ordinal))
            return true;
        var advice = FactAdvice.TryReadStoryText(story.StoryText);
        return advice is not null && advice.Investigation.Contains(JobLinkMarker, StringComparison.Ordinal);
    }

    private static void ApplyRecurring(AnalysisStory story, int weeks, DateTime slot, bool offsetKnown)
    {
        var advice = FactAdvice.TryReadStoryText(story.StoryText);
        if (advice is null || advice.Investigation.Contains(RecurringMarker, StringComparison.Ordinal))
            return; // legacy/empty text is not this class's format to guess at; an existing sentence is not repeated

        // Fixed phrasing on purpose: TryReadLabel parses "for N consecutive weeks." back out of it.
        var sentence =
            $" {RecurringMarker} this chain has fired in this hour×weekday slot: {Slot(slot, offsetKnown)}, for {weeks.ToString(CultureInfo.InvariantCulture)} consecutive weeks. " +
            "The severity above is unchanged (a weekly problem is still a problem); the label says the cause keeps a schedule, so look at what runs in this slot (a job, a report, a batch), before treating this as a new incident.";

        story.StoryText = FactAdvice.SerializeForStoryText(advice with { Investigation = advice.Investigation + sentence });

        var metadata = CopyMetadata(story);
        metadata[RecurringMetadataKey] = 1;
        metadata[RecurrenceWeeksMetadataKey] = weeks;
        metadata[RecurrenceHourMetadataKey] = slot.Hour;
        metadata[RecurrenceDayOfWeekMetadataKey] = (int)slot.DayOfWeek;
        story.RootFactMetadata = metadata;
    }

    private static void ApplyMovedWindow(AnalysisStory story, string jobName, DateTime lastWeekSlot, DateTime thisWeekSlot, bool offsetKnown)
    {
        var advice = FactAdvice.TryReadStoryText(story.StoryText);
        if (advice is null || advice.Investigation.Contains(MovedWindowMarker, StringComparison.Ordinal))
            return;

        var clock = offsetKnown ? "server local time" : "UTC: the store carries no UTC offset for this server";
        var sentence =
            $" {MovedWindowMarker} Agent job `{jobName}` ran at {HourAndDay(lastWeekSlot)} last week, {HourAndDay(thisWeekSlot)} this week ({clock}; hour buckets, the job's earliest hour last week). " +
            "The same weekly job in a different slot is why a symptom that \"went away\" at the old hour has appeared at this one: it moved with the job. The severity above is unchanged; check the job's schedule before treating either hour as a new incident.";

        story.StoryText = FactAdvice.SerializeForStoryText(advice with { Investigation = advice.Investigation + sentence });

        var metadata = CopyMetadata(story);
        metadata[MovedWindowMetadataKey] = 1;
        metadata[MovedFromHourMetadataKey] = lastWeekSlot.Hour;
        metadata[MovedFromDayOfWeekMetadataKey] = (int)lastWeekSlot.DayOfWeek;
        story.RootFactMetadata = metadata;
    }

    /// <summary>A copy, never the engine's dictionary: <see cref="AnalysisStory.RootFactMetadata"/> is the root fact's own <see cref="Fact.Metadata"/> by reference.</summary>
    private static Dictionary<string, double> CopyMetadata(AnalysisStory story) =>
        story.RootFactMetadata is null
            ? new Dictionary<string, double>(StringComparer.Ordinal)
            : new Dictionary<string, double>(story.RootFactMetadata, StringComparer.Ordinal);

    private static string Slot(DateTime slot, bool offsetKnown) =>
        offsetKnown
            ? $"{HourAndDay(slot)}, server local time"
            : $"{HourAndDay(slot)} UTC (the store carries no UTC offset for this server, so the slot is keyed on UTC)";

    /// <summary>"14:00 Tuesday" — invariant culture, so the sentence and its reader agree on every host.</summary>
    private static string HourAndDay(DateTime slot) =>
        $"{slot.Hour.ToString("00", CultureInfo.InvariantCulture)}:00 {CultureInfo.InvariantCulture.DateTimeFormat.GetDayName(slot.DayOfWeek)}";

    private static readonly Regex RecurringWeeksPattern = new(
        Regex.Escape(RecurringMarker) + @".*? for (\d+) consecutive weeks\.",
        RegexOptions.Compiled | RegexOptions.Singleline);

    private static readonly Regex JobNamePattern = new(
        @"^Agent job `([^`]+)`",
        RegexOptions.Compiled);
}
