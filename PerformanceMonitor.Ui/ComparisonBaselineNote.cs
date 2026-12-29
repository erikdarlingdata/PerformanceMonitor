/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>
/// What the Compare grids (Top Queries, Top Procedures, Query Store) say about a baseline that is empty or held only in part, and about a period that was not watched as a whole. A row without
/// a baseline is NEW only when the baseline was watched (#13988) and, when no row has one, is still stored (#13253).
/// </summary>
public static class ComparisonBaselineNote
{
    /// <summary>Added to the "Comparing against baseline" banner when no run collected anything in the baseline period.</summary>
    public const string NoBaselineData = " - no data was collected in that period, so there is nothing to compare against";

    /// <summary>#13021: what a comparison grid says with no row in either period, when the current window was watched.</summary>
    public const string NoRowsInEither = "No rows in this window or in the baseline period.";

    /// <summary>
    /// #13021: shows <paramref name="text"/> over an empty comparison grid, or hides it when null. The strip above writes its own
    /// sentence into <paramref name="stripMessage"/>, in the same cell and at any time, so that one is not drawn while this one stands
    /// or while the grid has rows (<paramref name="hasRows"/>). Over rows, <paramref name="stripNote"/> above the grid carries it instead,
    /// when it <see cref="StripSentenceStands"/> over <paramref name="rangeHasRows"/>.
    /// </summary>
    public static void ShowEmpty(System.Windows.Controls.TextBlock message, System.Windows.Controls.TextBlock stripMessage,
        System.Windows.Controls.Border stripNote, string? text, bool hasRows, bool rangeHasRows = false)
    {
        message.Text = text ?? "";
        message.Visibility = text is null ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible;
        stripMessage.Opacity = text is null && !hasRows ? 1 : 0;
        if (!hasRows)
        {
            stripNote.Visibility = System.Windows.Visibility.Collapsed;
            return;
        }

        /* A binding, because the strip can write its sentence after the rows are bound. */
        stripNote.SetBinding(System.Windows.UIElement.VisibilityProperty, new System.Windows.Data.Binding(nameof(stripMessage.Text))
        {
            Source = stripMessage,
            Converter = new StripNoteVisibility(rangeHasRows),
        });
    }

    /// <summary>#13313: the same rule for the plain grid, whose cell the strip's sentence is drawn in: over rows only a failed strip read shows.
    /// Call it after <see cref="ShowEmpty"/>.</summary>
    public static void HideStripSentenceOverRows(System.Windows.Controls.TextBlock stripMessage, System.Windows.Controls.ItemsControl grid)
    {
        var opacity = new System.Windows.Data.MultiBinding { Converter = new StripMessageOpacity() };
        opacity.Bindings.Add(new System.Windows.Data.Binding(nameof(stripMessage.Text)) { Source = stripMessage });
        opacity.Bindings.Add(new System.Windows.Data.Binding(nameof(grid.HasItems)) { Source = grid });
        stripMessage.SetBinding(System.Windows.UIElement.OpacityProperty, opacity);
    }

    private sealed class StripMessageOpacity : System.Windows.Data.IMultiValueConverter
    {
        public object Convert(object[] values, Type targetType, object parameter, System.Globalization.CultureInfo culture) =>
            StripSentenceStands(values[0] as string, values[1] is true) ? 1.0 : 0.0;

        public object[] ConvertBack(object value, Type[] targetTypes, object parameter, System.Globalization.CultureInfo culture) => throw new NotSupportedException();
    }

    /// <summary>What a strip says when its read failed.</summary>
    public const string StripNotLoaded = "The time-range chart did not load.";

    /// <summary>
    /// #13313: whether the strip's sentence may stand above a comparison grid with rows. The strip can be empty while the grid reads rows from
    /// the hourly history, so with a row in the current range only a failed strip read is still true.
    /// </summary>
    public static bool StripSentenceStands(string? sentence, bool rangeHasRows) => !rangeHasRows || sentence == StripNotLoaded;

    /// <summary>#13313: whether any row of the comparison ran in the current range. The others ran only in the baseline.</summary>
    public static bool RangeHasRows(IEnumerable<ComparisonItemBase> items) => items.Any(i => i.ExecutionCount > 0);

    private sealed class StripNoteVisibility(bool rangeHasRows) : System.Windows.Data.IValueConverter
    {
        public object Convert(object value, Type targetType, object parameter, System.Globalization.CultureInfo culture) =>
            StripSentenceStands(value as string, rangeHasRows) ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;

        public object ConvertBack(object value, Type targetType, object parameter, System.Globalization.CultureInfo culture) => throw new NotSupportedException();
    }

    /// <summary>#13313: the words for the collector behind a comparison grid, for the banner's sentences.</summary>
    public static string SpokenCollector(string collectorName) => ComparisonWatch.SpokenCollector(collectorName);

    /// <summary>True when no item has any baseline executions (an empty list included).</summary>
    public static bool HasNoBaselineData(IEnumerable<ComparisonItemBase> items) =>
        !items.Any(i => i.BaselineExecutionCount > 0);

    /// <summary>#13253: added when an hourly rollup without reads answered a window, so the dashes have a reason.</summary>
    public const string NoReads = " - reads are not known, because part or all of the hourly history read here has none";

    /// <summary>
    /// #13253: the banner text as the rows are bound. No row is NEW or GONE until <see cref="NoteCurrent"/> has the verdict on each period
    /// (#13522, #13988). With no baseline row at all, <see cref="NoteEmpty"/> has the one on the baseline.
    /// #13665: with <paramref name="readsQueryStore"/> the row's own database can have stopped too.
    /// </summary>
    public static string Bind(string bannerText, IReadOnlyCollection<ComparisonItemBase> items, bool readsQueryStore = false)
    {
        foreach (var item in items)
        {
            item.DatabaseBaselineUnknown = readsQueryStore;
        }

        SetCurrentUnknown(items, true);
        SetBaselineUnknown(items, true);
        return items.Any(i => i.AvgReads is null || i.BaselineAvgReads is null) ? bannerText + NoReads : bannerText;
    }

    /// <summary>
    /// #13522: the banner note for a period that was not watched as a whole, or null. Rows without executions in the current range are GONE only when it was.
    /// #13988: <paramref name="baseline"/> does the same for NEW, with the held part of the baseline as its range. It is null when no row has a baseline,
    /// because <see cref="NoteEmpty"/> answers for that one, and for a caller that did not judge the baseline.
    /// Exec Delta follows <see cref="ComparisonWatch"/>. <paramref name="range"/> is the range that <paramref name="verdict"/> judged.
    /// #13665: on the Query Store grid <paramref name="stores"/> does the same for the rows of each database whose Query Store stopped, in either period.
    /// </summary>
    public static string? NoteCurrent(IReadOnlyCollection<ComparisonItemBase> items, WatchVerdict verdict, string collectorName, (DateTime From, DateTime To) range,
        ComparedQueryStores? stores = null, Func<DateTime, string>? format = null, (WatchVerdict Verdict, (DateTime From, DateTime To) Range)? baseline = null)
    {
        var baselineClear = baseline is not { Verdict.IsAllClear: false };
        var hasBaseline = !HasNoBaselineData(items);
        if (hasBaseline)
        {
            SetBaselineUnknown(items, !baselineClear);
        }

        var now = StopsByDatabase(stores?.Current);
        var before = StopsByDatabase(stores?.Baseline);
        var unread = stores is not null && (stores.Current is null || stores.Baseline is null);
        foreach (var item in items)
        {
            item.CurrentUnknown = !verdict.IsAllClear || stores is { Current: null } || now.ContainsKey(item.DatabaseName);
            item.DatabaseBaselineUnknown = stores is { Baseline: null } || before.ContainsKey(item.DatabaseName);
        }

        if (items.Count == 0 || (verdict.IsAllClear && baselineClear && !unread && now.Count == 0 && before.Count == 0))
        {
            return null;
        }

        var watch = ComparisonWatch.Of(verdict, collectorName, range);
        var watchBefore = baseline is { } judged ? ComparisonWatch.Of(judged.Verdict, collectorName, judged.Range) : new ComparisonWatch(ComparedExecutions.Whole);
        var blank = watch.Executions == ComparedExecutions.Blank || watchBefore.Executions == ComparedExecutions.Blank;
        var perHour = watch.Hours is not null || watchBefore.Hours is not null;
        bool Blanks(Dictionary<string, QueryStoreStop> stops, ComparisonItemBase item) => stops.TryGetValue(item.DatabaseName, out var stop) && !stop.CountsCompare;
        foreach (var item in items)
        {
            item.ExecutionsUnknown = blank || Blanks(now, item) || Blanks(before, item);
        }

        foreach (var item in items.Where(i => i.ExecutionCount > 0))
        {
            if (watchBefore.Hours is { } hours && baseline?.Verdict.ToUtc is { } watchedTo)
            {
                item.EndBaselineAt(watchedTo, hours);
            }

            item.ExecutionsUnknown |= perHour && (item.WindowHours <= 0 || item.BaselineWindowHours <= 0);
            item.WindowHours = Math.Min(item.WindowHours, watch.Hours ?? item.WindowHours);
        }

        var shown = items.Select(i => i.DatabaseName).ToHashSet(StringComparer.Ordinal);
        List<string> said = [];
        if (!verdict.IsAllClear)
        {
            said.Add($"current range: {verdict.Sentence}");
        }

        if (!baselineClear)
        {
            said.Add($"{(said.Count == 0 ? "baseline" : "Baseline")} period: {baseline!.Value.Verdict.Sentence}");
        }

        if (unread)
        {
            said.Add("Whether each Query Store was writing could not be read.");
        }

        said.AddRange(StoppedSentences(now, "the current range", shown, format));
        said.AddRange(StoppedSentences(before, "the baseline period", shown, format));
        if (items.Any(i => i.ExecutionCount == 0 && i.BaselineExecutionCount > 0 && i.CurrentUnknown))
        {
            said.Add("A query without executions in the current range is not known to be gone, so its changes are blank.");
        }

        if (items.Any(i => i.ExecutionCount > 0 && i.BaselineExecutionCount == 0 && (i.DatabaseBaselineUnknown || (hasBaseline && i.BaselineUnknown))))
        {
            said.Add("A query without executions in the baseline period is not known to be new.");
        }

        said.AddRange(ExecutionSentences(items, [watch, watchBefore], now, before));
        return said.Count == 0 ? null : " - " + string.Join(" ", said);
    }

    private static Dictionary<string, QueryStoreStop> StopsByDatabase(IReadOnlyList<QueryStoreStop>? stops) =>
        (stops ?? []).ToDictionary(s => s.DatabaseName, StringComparer.Ordinal);

    /// <summary>#13665: what Exec Delta compares, over the rows with executions in both periods.</summary>
    private static IEnumerable<string> ExecutionSentences(
        IEnumerable<ComparisonItemBase> items, ComparisonWatch[] watches, Dictionary<string, QueryStoreStop> now, Dictionary<string, QueryStoreStop> before)
    {
        var both = items.Where(i => i.ExecutionCount > 0 && i.BaselineExecutionCount > 0).ToList();
        var compared = both.Where(i => !i.ExecutionsUnknown).ToList();
        if (both.Count == 0)
        {
            yield break;
        }

        if (compared.Count == 0)
        {
            yield return "Exec Delta is blank.";
            yield break;
        }

        if (both.Any(i => i.ExecutionsUnknown && (now.ContainsKey(i.DatabaseName) || before.ContainsKey(i.DatabaseName))))
        {
            yield return "Exec Delta is blank for a database whose Query Store stored nothing for more than a tenth of a period.";
        }

        if (watches.Any(w => w.Hours is not null))
        {
            yield return "Exec Delta compares executions per hour.";
        }

        var nowStored = !compared.Any(i => now.ContainsKey(i.DatabaseName));
        var beforeStored = !compared.Any(i => before.ContainsKey(i.DatabaseName));
        if (watches.Any(w => w.Executions == ComparedExecutions.Counts))
        {
            yield return "Exec Delta does not allow for the part that was not watched.";
        }

        if (!nowStored || !beforeStored)
        {
            yield return "Exec Delta does not allow for the part of "
                + (beforeStored ? "the current range" : nowStored ? "the baseline period" : "the current range and of the baseline period") + " that was not stored.";
        }
    }

    /// <summary>The most databases a banner names for one period.</summary>
    private const int MaxNamed = 3;

    /// <summary>#13665: a sentence for each stopped database that has a row, up to <see cref="MaxNamed"/>, and one for how many more there are, in the
    /// words of the web's Compare (<c>stoppedNote</c> in top-compare.js).</summary>
    private static IEnumerable<string> StoppedSentences(Dictionary<string, QueryStoreStop> stops, string period, HashSet<string> shown, Func<DateTime, string>? format)
    {
        var all = stops.Values.Where(s => shown.Contains(s.DatabaseName)).OrderBy(s => s.DatabaseName, StringComparer.OrdinalIgnoreCase).ToList();
        foreach (var stop in all.Take(MaxNamed))
        {
            yield return $"In {period}, the Query Store of {stop.DatabaseName} {When(stop, format ?? (time => time.ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture)))}";
        }

        if (all.Count > MaxNamed)
        {
            var more = all.Count - MaxNamed;
            yield return $"{more} more {(more == 1 ? "database" : "databases")} stored nothing for a part of {period}.";
        }
    }

    private static string When(QueryStoreStop stop, Func<DateTime, string> format) => stop switch
    {
        /* More than one state: the time belongs to the first, so none is named. */
        { State: null, Times: > 1 } => $"stored nothing {stop.Times} times"
            + (stop.From is { } first ? $", first from {format(first)}" : "") + (stop.Until is { } last ? $", last to {format(last)}" : "") + ".",
        { State: null, From: { } from, Until: { } until } => $"stored nothing from {format(from)} to {format(until)}.",
        { State: null, From: { } from } => $"stored nothing from {format(from)} on.",
        { State: null, Until: { } until } => $"stored nothing until {format(until)}.",
        { State: null } => "stored nothing all the time.",
        { Times: > 1 } => $"was {stop.State} {stop.Times} times"
            + (stop.From is { } first ? $", first from {format(first)}" : "") + (stop.Until is { } last ? $", last to {format(last)}" : "") + ", and stored nothing then.",
        { From: { } from, Until: { } until } => $"was {stop.State} from {format(from)} to {format(until)}, so it stored nothing in that time.",
        { From: { } from } => $"was {stop.State} from {format(from)} on, so it stored nothing from then on.",
        { Until: { } until } => $"was {stop.State} until {format(until)}, so it stored nothing before then.",
        _ => $"was {stop.State} all the time, so it stored nothing.",
    };

    private static void SetCurrentUnknown(IEnumerable<ComparisonItemBase> items, bool unknown)
    {
        foreach (var item in items)
        {
            item.CurrentUnknown = unknown;
        }
    }

    /// <summary>#13253: the banner note for a baseline with no rows. Marks the rows NEW when <see cref="NewStands"/>.</summary>
    public static string NoteEmpty(IReadOnlyCollection<ComparisonItemBase> items, WatchVerdict verdict, string? heldFrom = null, string? storedFrom = null)
    {
        SetBaselineUnknown(items, !NewStands(verdict, heldFrom));
        return EmptyBaseline(verdict, heldFrom, storedFrom);
    }

    /// <summary><see cref="NoteEmpty(IReadOnlyCollection{ComparisonItemBase}, WatchVerdict, string?, string?)"/> for a baseline whose source
    /// starts at <paramref name="dataStart"/>: inside the baseline (<see cref="HeldFrom"/>) or after it (<see cref="StoredFrom"/>).</summary>
    public static string NoteEmpty(IReadOnlyCollection<ComparisonItemBase> items, WatchVerdict verdict, (DateTime From, DateTime To) baseline,
        DateTime? dataStart, Func<DateTime?, DateTime, bool> isTruncated, Func<DateTime, string> format) =>
        NoteEmpty(items, verdict,
            HeldFrom(true, baseline, dataStart, isTruncated) is { } heldFrom ? format(heldFrom) : null,
            StoredFrom(verdict, baseline, dataStart) is { } storedFrom ? format(storedFrom) : null);

    /// <summary>#13313: where the stored rows start, for a baseline that ended before them. Null for any other baseline, or when the start is
    /// not known.</summary>
    public static DateTime? StoredFrom(WatchVerdict verdict, (DateTime From, DateTime To) baseline, DateTime? dataStart) =>
        verdict.Kind == WatchKind.NotHeld && dataStart >= baseline.To ? dataStart : null;

    /// <summary>#13253: for a baseline with no rows, whether the whole of it was watched and is still stored.</summary>
    public static bool NewStands(WatchVerdict verdict, string? heldFrom) => verdict.IsAllClear && heldFrom is null;

    /// <summary>
    /// #13253: why the baseline has no rows. <paramref name="heldFrom"/> is where the stored rows start inside the baseline, when only a
    /// part of it is held and <paramref name="verdict"/> comes from the runs alone. <paramref name="storedFrom"/> is where they start after a
    /// baseline that is wholly gone (<see cref="StoredFrom"/>).
    /// </summary>
    public static string EmptyBaseline(WatchVerdict verdict, string? heldFrom, string? storedFrom = null) => verdict.Kind switch
    {
        WatchKind.AllClear when heldFrom is not null =>
            $" - baseline data starts at {heldFrom} and has no rows for this comparison, so there is nothing to compare against",
        WatchKind.AllClear => " - that period was watched and has no rows for this comparison, so there is nothing to compare against",
        WatchKind.NotWatched or WatchKind.EveryRunFailed => $"{NoBaselineData}. Baseline period: {verdict.Sentence}",
        _ => $" - this comparison has no baseline rows, so there is nothing to compare against. Baseline period: {verdict.Sentence}"
            + (storedFrom is null ? "" : $" Stored rows start at {storedFrom}."),
    };

    private static void SetBaselineUnknown(IEnumerable<ComparisonItemBase> items, bool unknown)
    {
        foreach (var item in items)
        {
            item.BaselineUnknown = unknown;
        }
    }

    /// <summary>
    /// #13201: where the held part of the baseline starts, or null when the baseline is held in full or has no rows (<see cref="NoteEmpty"/>
    /// says that, so <paramref name="hasBaselineRows"/> is false). <paramref name="dataStart"/> is the start of the source the comparison read, <paramref name="isTruncated"/> the app's
    /// own rule for a start that is late enough to report.
    /// </summary>
    public static DateTime? HeldFrom(bool hasBaselineRows, (DateTime From, DateTime To) baseline, DateTime? dataStart,
        Func<DateTime?, DateTime, bool> isTruncated) =>
        hasBaselineRows && dataStart is { } start && start < baseline.To && isTruncated(start, baseline.From) ? start : null;

    /// <summary>#13201: the text for a baseline held from <paramref name="heldFrom"/> on, added to the banner.</summary>
    public static string PartlyHeld(string heldFrom, bool comparesExecutions = true) =>
        $" - baseline data starts at {heldFrom}, so the baseline figures and NEW cover only the part after it"
            + (comparesExecutions ? ", and Exec Delta compares executions per hour" : "");

    /// <summary>
    /// #13201: for a baseline held in part (<see cref="HeldFrom"/>), stamps the held length on the rows, so Exec Delta divides by the
    /// hours that have data, and answers the text for the banner. Null, with the rows as they are, for any other baseline.
    /// #13437: with <paramref name="wholeIntervals"/> the start is that of the first counted interval, so the length is exact and is stamped also when
    /// the part before it is too short to report. The answer is then "": nothing to add, and the grid has to draw the rows again.
    /// </summary>
    public static string? StampHeldPart(IReadOnlyCollection<ComparisonItemBase> items, (DateTime From, DateTime To) current,
        (DateTime From, DateTime To) baseline, DateTime? dataStart, Func<DateTime?, DateTime, bool> isTruncated, Func<DateTime, string> format, bool wholeIntervals = false)
    {
        if (HeldFrom(!HasNoBaselineData(items), baseline, dataStart, isTruncated) is not { } heldFrom)
        {
            if (wholeIntervals && dataStart > baseline.From && dataStart < baseline.To)
            {
                ComparisonItemBase.StampHeldFrom(items, current, baseline, dataStart.Value);
                return "";
            }

            return null;
        }

        ComparisonItemBase.StampHeldFrom(items, current, baseline, heldFrom);
        return PartlyHeld(format(heldFrom), !items.Any(i => i.ExecutionsUnknown) || items.Any(i => i.ExecutionCount > 0 && i.BaselineExecutionCount > 0 && !i.ExecutionsUnknown));
    }
}
