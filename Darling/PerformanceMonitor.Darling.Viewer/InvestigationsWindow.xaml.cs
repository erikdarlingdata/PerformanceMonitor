/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Investigations window (#5632): the Level 1 requests an agent route opened, with brief, alerts, report, journal and a Close with a
/// reason, brief notes, and the environment profile per fleet, server or tag. Every write is awaited and the list reloaded.
/// <para>Each command checks its input first (the static <c>...Error</c> methods, which the STA tests call through the window). A read-only
/// seat (<c>postgres.connectAs = "viewer"</c>) sees no write controls.</para>
/// </summary>
public partial class InvestigationsWindow : Window
{
    /// <summary>The status line a read-only seat shows in place of the write controls.</summary>
    internal const string ReadOnlyMessage =
        "Read-only connection. Nothing can be changed here. " +
        ViewerReadOnlyException.HowToConnectAsAdmin;

    private readonly ViewerDataService _dataService;
    private readonly ObservableCollection<InvestigationRequestViewRow> _requests = new();
    private readonly ObservableCollection<InvestigationNoteViewRow> _notes = new();
    private readonly ObservableCollection<FeedbackReportItem> _feedbackReports = new();
    private IReadOnlyList<InvestigationProfileViewRow> _profiles = Array.Empty<InvestigationProfileViewRow>();
    private readonly string _login;
    private readonly PerformanceMonitor.Ui.ScopedLoadGenerations _loads = new();

    /// <summary>The request whose detail is on screen; null while another one is read.</summary>
    private InvestigationRequestViewRow? _shownRequest;

    /// <summary>The request whose detail is being read; null when no read is out.</summary>
    private InvestigationRequestViewRow? _loadingRequest;

    /// <summary>The detail read. Tests replace it to choose which read ends last.</summary>
    internal Func<Guid, Task<InvestigationRequestDetail>> ReadDetail { get; set; }

    /// <summary>The write that closes a request. Tests replace it to see which request it closes.</summary>
    internal Func<Guid, string, Task<bool>> CloseRequest { get; set; }

    /// <summary>The write that records feedback (request, verdict, corrected verdict, missed step, comment). Tests replace it.</summary>
    internal Func<Guid, string, string?, string?, string?, Task<InvestigationFeedbackResult>> RecordFeedback { get; set; }

    /// <summary>False on a read-only seat; set once at construction.</summary>
    public bool IsEditable { get; }

    public InvestigationsWindow(ViewerDataService dataService)
        : this(dataService, dataService?.IsReadOnly ?? false, Environment.UserName)
    {
        Loaded += async (_, _) => await LoadAllAsync();
    }

    /// <summary>The seam the STA tests use: the seat's role and the login are given, and nothing is read on load.</summary>
    internal InvestigationsWindow(ViewerDataService dataService, bool readOnly, string login)
    {
        InitializeComponent();
        AskUnsavedProfile = () => MessageBox.Show(this,
            "There are unsaved changes to the environment profile. Yes saves them, No discards them, and Cancel keeps editing.",
            "Save changes?", MessageBoxButton.YesNoCancel, MessageBoxImage.Warning);
        _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));
        ReadDetail = id => _dataService.GetInvestigationRequestDetailAsync(id);
        _login = login;
        CloseRequest = (id, reason) => _dataService.CloseInvestigationRequestAsync(id, _login, reason);
        RecordFeedback = (id, verdict, corrected, missed, comment) =>
            _dataService.RecordInvestigationFeedbackAsync(id, verdict, corrected, missed, comment, _login);
        IsEditable = !readOnly;
        RequestsGrid.ItemsSource = _requests;
        NotesGrid.ItemsSource = _notes;
        AgentChangesView.Initialize(_dataService, readOnly, login);
        AgentChangesView.Status += ShowStatus;
        AgentIdentitiesView.Initialize(_dataService);
        AgentIdentitiesView.Status += ShowStatus;
        ServerActionsView.Initialize(_dataService, readOnly, login);
        ServerActionsView.Status += ShowStatus;
        FeedbackReportsGrid.ItemsSource = _feedbackReports;
        ShowCountOverLimit(CloseReasonBox, CloseReasonLimitText, ViewerDataService.InvestigationCloseReasonMaxLength);
        ShowCountOverLimit(FeedbackMissedBox, FeedbackMissedLimitText, InvestigationFeedbackRules.MaxTextChars);
        ShowCountOverLimit(FeedbackCommentBox, FeedbackCommentLimitText, InvestigationFeedbackRules.MaxTextChars);
        ShowCountOverLimit(NoteTextBox, NoteLimitText, ViewerDataService.InvestigationNoteMaxLength);
        ShowCountOverLimit(ProfileTextBox, ProfileLimitText, ViewerDataService.InvestigationProfileMaxLength);
        PracticePanel.Initialize(_dataService, login, readOnly);
        SetScopes(null);

        if (readOnly)
        {
            GiveFeedbackPanel.Visibility = Visibility.Collapsed;
            CloseRequestPanel.Visibility = Visibility.Collapsed;
            DecideNotePanel.Visibility = Visibility.Collapsed;
            WriteNotePanel.Visibility = Visibility.Collapsed;
            SaveProfilePanel.Visibility = Visibility.Collapsed;
            ProfileTextBox.IsReadOnly = true;
            StatusText.Text = ReadOnlyMessage;
        }
    }

    /// <summary>One choice of a scope picker: the fleet (both ids null), one server or one tag.</summary>
    internal sealed record ScopeChoice(string Label, int? ServerId, int? TagId);

    /// <summary>The state filter's value: null for All.</summary>
    internal string? SelectedStateFilter =>
        RequestStateFilter.SelectedItem is ComboBoxItem { Tag: string state } ? state : null;

    /// <summary>The sentence that refuses text over its limit, naming the box, or null (#12974).</summary>
    private static string? OverLimit(string label, string? text, int max) =>
        text is { } t && t.Length > max
            ? string.Create(CultureInfo.InvariantCulture, $"{label} has {t.Length} characters and the limit is {max}.")
            : null;

    /// <summary>Shows the count beside a box while its text is over the limit. A MaxLength would cut pasted text silently (#12974).</summary>
    private static void ShowCountOverLimit(TextBox box, TextBlock count, int max) =>
        box.TextChanged += (_, _) => count.Text = box.Text.Length > max
            ? string.Create(CultureInfo.InvariantCulture, $"{box.Text.Length} of {max} characters")
            : "";

    /// <summary>Why Close cannot run, or null when it can.</summary>
    internal static string? CloseError(InvestigationRequestViewRow? selected, string? reason)
    {
        if (selected is null)
        {
            return "Select a request to close.";
        }

        if (!selected.IsClosable)
        {
            return "This request is " + selected.State + " already; only an open, claimed or reported request can be closed.";
        }

        return OverLimit("Reason", reason, ViewerDataService.InvestigationCloseReasonMaxLength)
            ?? ViewerDataService.ValidateInvestigationCloseReason(reason);
    }

    /// <summary>Why Approve or Reject cannot run, or null when it can.</summary>
    internal static string? DecideError(InvestigationNoteViewRow? selected, bool approve) =>
        selected is null ? "Select a note to approve or reject."
        : selected.State == "expired" ? (approve ? "This note has expired, so it can only be rejected." : null)
        : !selected.IsPending ? "This note is " + selected.State + " already; only a pending note can be approved or rejected."
        : null;

    /// <summary>Why Write Note cannot run, or null when it can; <paramref name="days"/> is the parsed lifetime.</summary>
    internal static string? WriteNoteError(string? noteText, string? daysText, out int days)
    {
        if (!int.TryParse(daysText?.Trim(), NumberStyles.None, CultureInfo.CurrentCulture, out days))
        {
            days = 0;
            return string.Create(CultureInfo.InvariantCulture,
                $"Keep for days must be a whole number from 1 to {ViewerDataService.InvestigationNoteMaxDays}.");
        }

        return OverLimit("Note", noteText, ViewerDataService.InvestigationNoteMaxLength)
            ?? ViewerDataService.ValidateInvestigationNote(noteText, days);
    }

    /// <summary>One reported request in the feedback tab's list.</summary>
    internal sealed record FeedbackReportItem(InvestigationFeedbackListRow Row)
    {
        /// <summary>The instant the Reported column is formatted from, and sorts by (not its text).</summary>
        public DateTime ReportedAtUtc => Row.ReportedAtUtc;

        public string ReportedDisplay => ViewerTimeHelper.FormatFleetWide(Row.ReportedAtUtc, "yyyy-MM-dd HH:mm");

        public string FeedbackSummary => Row.Feedback.Count == 0 ? "none"
            : string.Create(CultureInfo.InvariantCulture, $"{Row.Feedback.Count}, newest: {Row.Feedback[0].Verdict}");
    }

    /// <summary>One feedback record in the feedback tab's "so far" list.</summary>
    internal sealed record FeedbackGivenItem(InvestigationFeedbackRow Row)
    {
        /// <summary>The instant the When column is formatted from, and sorts by (not its text).</summary>
        public DateTime CreatedAtUtc => Row.CreatedAtUtc;

        public string WhenDisplay => ViewerTimeHelper.FormatFleetWide(Row.CreatedAtUtc, "yyyy-MM-dd HH:mm");

        public string CorrectedDisplay => Row.CorrectedVerdict ?? "(report's)";
    }

    /// <summary>The corrected-verdict choice for the box's text: the first item means keep the report's verdict (null).</summary>
    internal static string? CorrectedVerdictOf(string? choice) =>
        choice is { } text && InvestigationFeedbackRules.CorrectedVerdicts.Contains(text, StringComparer.Ordinal) ? text : null;

    /// <summary>Why Save Feedback cannot run, or null when it can; the rules' sentences come from the store's rule set.</summary>
    internal static string? FeedbackError(FeedbackReportItem? selected, string? verdict, string? corrected, string? missedStep, string? comment) =>
        selected is null ? "Select a report to give feedback on."
        : (OverLimit("Step the agent missed", missedStep, InvestigationFeedbackRules.MaxTextChars)
            ?? OverLimit("Comment", comment, InvestigationFeedbackRules.MaxTextChars)) is { } tooLong ? tooLong
        : InvestigationFeedbackRules.Validate(new InvestigationFeedbackSubmission(
            selected.Row.RequestId, verdict ?? "", CorrectedVerdictOf(corrected),
            string.IsNullOrWhiteSpace(missedStep) ? null : missedStep, string.IsNullOrWhiteSpace(comment) ? null : comment,
            "viewer")) is { Count: > 0 } problems ? InvestigationFeedbackRules.RefusalMessage(problems)
        : null;

    /// <summary>Why Save Profile cannot run, or null when it can.</summary>
    internal static string? SaveProfileError(ScopeChoice? scope, string? profileText) =>
        scope is null ? "Choose the fleet, a server or a tag."
        : OverLimit("Profile", profileText, ViewerDataService.InvestigationProfileMaxLength)
            ?? ViewerDataService.ValidateInvestigationProfile(scope.ServerId, scope.TagId, profileText);

    private async Task LoadAllAsync()
    {
        var agentTabs = LoadAgentTabsAsync();
        try
        {
            SetScopes(await _dataService.GetNotificationRouteScopeInputsAsync());
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ShowStatus("Could not read the servers and tags: " + ex.Message);
        }

        await LoadRequestsAsync();
        await LoadFeedbackAsync();
        await PracticePanel.LoadAsync();
        await LoadNotesAsync();
        await LoadProfilesAsync();
        await agentTabs;
    }

    /// <summary>Loads the agent tabs side by side: Agent Changes waits for the service to list the proposals, the other two read the store alone (#14135).</summary>
    internal Task LoadAgentTabsAsync() =>
        Task.WhenAll(AgentChangesView.LoadAsync(), AgentIdentitiesView.LoadAsync(), ServerActionsView.LoadAsync());

    /// <summary>What the counts and the list are taken over, in words, and the settled-verdict rule the counts use (#5913).</summary>
    internal static string FeedbackWindowLabel(int days) =>
        string.Create(CultureInfo.InvariantCulture,
            $"Reported requests opened in the last {days} days.");

    /// <summary>The settled-verdict rule the counts use, shown as the label's tooltip.</summary>
    internal const string FeedbackRuleTooltip =
        "The counts and the list use these requests. The newest feedback that gives a corrected verdict settles a request. A later one that gives none does not displace it.";

    /// <summary>The window the feedback tab reads: the chosen number of days.</summary>
    internal int FeedbackDays =>
        FeedbackWindowBox.SelectedItem is ComboBoxItem { Tag: string tag } && int.TryParse(tag, NumberStyles.None, CultureInfo.InvariantCulture, out var days)
            ? days : 30;

    private async Task LoadFeedbackAsync()
    {
        var gen = _loads.Claim(nameof(LoadFeedbackAsync));
        var days = FeedbackDays;
        try
        {
            var (rows, truncated) = await _dataService.GetInvestigationFeedbackListAsync(days);
            var counts = await _dataService.GetInvestigationFamilyCountsAsync(days);
            if (_loads.Superseded(nameof(LoadFeedbackAsync), gen))
            {
                return;
            }

            var selected = (FeedbackReportsGrid.SelectedItem as FeedbackReportItem)?.Row.RequestId;
            FamilyCountsGrid.ItemsSource = counts;
            _feedbackReports.Clear();
            foreach (var row in rows)
            {
                _feedbackReports.Add(new FeedbackReportItem(row));
            }

            FeedbackWindowText.Text = FeedbackWindowLabel(days);
            FeedbackWindowText.ToolTip = FeedbackRuleTooltip;
            FeedbackTruncatedText.Text = truncated
                ? string.Create(CultureInfo.InvariantCulture, $"Showing the newest {ViewerDataService.InvestigationFeedbackListLimit} reports; the counts above cover all of them.")
                : "";
            FeedbackReportsGrid.SelectedItem = _feedbackReports.FirstOrDefault(r => r.Row.RequestId == selected);
            ShowFeedbackOf(FeedbackReportsGrid.SelectedItem as FeedbackReportItem);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (!_loads.Superseded(nameof(LoadFeedbackAsync), gen))
            {
                ShowStatus("Could not read the report feedback: " + ex.Message);
            }
        }
    }

    internal sealed record FeedbackInput(int Verdict, int Corrected, string Missed, string Comment);

    private static readonly FeedbackInput NoFeedbackInput = new(0, 0, "", "");

    /// <summary>What was changed for each report until it is saved, so it is never saved on another report (#12970).</summary>
    private readonly Dictionary<Guid, FeedbackInput> _feedbackInputs = new();
    private Guid? _feedbackInputFor;

    /// <summary>What the form opens on for the shown report. Boxes that still equal it hold nothing the person typed.</summary>
    private FeedbackInput _feedbackStart = NoFeedbackInput;

    /// <summary>The form's start: this login's own earlier answer, because saving replaces it (#12974), else empty boxes.</summary>
    private FeedbackInput FeedbackStartOf(FeedbackReportItem? item)
    {
        var author = InvestigationFeedbackRules.AuthorFromIdentity(_login);
        return item?.Row.Feedback.FirstOrDefault(f => string.Equals(f.Author, author, StringComparison.OrdinalIgnoreCase)) is { } own
            ? new FeedbackInput(IndexOfChoice(FeedbackVerdictBox, own.Verdict), IndexOfChoice(FeedbackCorrectedBox, own.CorrectedVerdict), own.MissedStep ?? "", own.Comment ?? "")
            : NoFeedbackInput;
    }

    private static int IndexOfChoice(ComboBox box, string? choice) =>
        Math.Max(0, box.Items.OfType<ComboBoxItem>().ToList().FindIndex(i => i.Tag as string == choice));

    private void KeepFeedbackInputPerReport(FeedbackReportItem? next)
    {
        var input = ReadFeedbackInput();
        var changed = input != _feedbackStart;
        var nextId = next?.Row.RequestId;
        _feedbackStart = FeedbackStartOf(next);
        if (nextId == _feedbackInputFor)
        {
            if (!changed)
            {
                ShowFeedbackInput(_feedbackStart);
            }

            return;
        }

        if (_feedbackInputFor is { } left)
        {
            if (changed)
            {
                _feedbackInputs[left] = input;
            }
            else
            {
                _feedbackInputs.Remove(left);
            }

            changed = false;
        }

        /* Feedback typed with no report selected goes to the report chosen next. */
        _feedbackInputFor = nextId;
        ShowFeedbackInput(nextId is { } id && _feedbackInputs.TryGetValue(id, out var kept) ? kept : changed ? input : _feedbackStart);
    }

    internal FeedbackInput ReadFeedbackInput() =>
        new(FeedbackVerdictBox.SelectedIndex, FeedbackCorrectedBox.SelectedIndex, FeedbackMissedBox.Text, FeedbackCommentBox.Text);

    private void ShowFeedbackInput(FeedbackInput input)
    {
        FeedbackVerdictBox.SelectedIndex = input.Verdict;
        FeedbackCorrectedBox.SelectedIndex = input.Corrected;
        FeedbackMissedBox.Text = input.Missed;
        FeedbackCommentBox.Text = input.Comment;
    }

    /// <summary>After a good save: what was sent is no longer an unsaved change, so the form follows the stored answer. Text typed
    /// while the save was out stays.</summary>
    internal void ClearFeedbackInput(Guid requestId, FeedbackInput sent)
    {
        if (_feedbackInputFor == requestId)
        {
            _feedbackStart = sent;
        }
        else if (_feedbackInputs.TryGetValue(requestId, out var kept) && kept == sent)
        {
            _feedbackInputs.Remove(requestId);
        }
    }

    private void ShowFeedbackOf(FeedbackReportItem? item)
    {
        KeepFeedbackInputPerReport(item);
        if (item is null)
        {
            FeedbackReportHeader.Text = "Select a report to see it and the feedback it has.";
            FeedbackReportBox.Text = "";
            FeedbackGivenGrid.ItemsSource = null;
            return;
        }

        var row = item.Row;
        FeedbackReportHeader.Text = row.ServerName + ", " + row.Family + " (" + row.FirstMetric + "): the agent said " + row.ReportVerdict;
        FeedbackReportBox.Text = "By " + row.AgentId + ".\r\nRoot cause: " + row.RootCause
            + (string.IsNullOrWhiteSpace(row.Summary) ? "" : "\r\nSummary: " + row.Summary)
            + (row.Corrections is { Count: > 0 } ? "\r\n" + CorrectionsText(row.Corrections).TrimEnd() : "");
        FeedbackGivenGrid.ItemsSource = row.Feedback.Select(f => new FeedbackGivenItem(f)).ToList();
    }

    internal void SetScopes(ViewerRouteScopeInputs? inputs)
    {
        var fleet = new ScopeChoice("All servers", null, null);
        var servers = inputs?.Servers.OrderBy(s => s.Name, StringComparer.OrdinalIgnoreCase)
            .Select(s => new ScopeChoice("Server: " + s.Name, s.Id, null)).ToList() ?? new List<ScopeChoice>();
        var tags = inputs?.Tags.OrderBy(t => t.Name, StringComparer.OrdinalIgnoreCase)
            .Select(t => new ScopeChoice("Tag: " + t.Name, null, t.Id)).ToList() ?? new List<ScopeChoice>();
        SetScopeList(NoteScopeBox, new[] { fleet }.Concat(servers).ToList());
        var edited = HasUnsavedProfile;
        _movingProfileScope = true;
        try
        {
            SetScopeList(ProfileScopeBox, new[] { fleet }.Concat(servers).Concat(tags).ToList());
        }
        finally
        {
            _movingProfileScope = false;
        }

        if (edited)
        {
            _profileScope = ProfileScopeBox.SelectedItem as ScopeChoice;
        }
        else
        {
            ShowProfileOfScope();
        }
    }

    /// <summary>Fills a scope picker and keeps its choice by id. A chosen scope that is gone leaves nothing chosen, never the
    /// fleet, so text typed for one server is not saved for all of them (#12970).</summary>
    private static void SetScopeList(ComboBox box, List<ScopeChoice> scopes)
    {
        var first = box.ItemsSource is null;
        var chosen = box.SelectedItem as ScopeChoice;
        box.ItemsSource = scopes;
        box.SelectedIndex = first ? 0
            : chosen is null ? -1
            : scopes.FindIndex(s => s.ServerId == chosen.ServerId && s.TagId == chosen.TagId);
    }

    private async Task LoadRequestsAsync()
    {
        var gen = _loads.Claim(nameof(LoadRequestsAsync));
        try
        {
            var rows = await _dataService.GetInvestigationRequestsAsync(SelectedStateFilter);
            if (_loads.Superseded(nameof(LoadRequestsAsync), gen))
            {
                return;
            }

            var selected = (RequestsGrid.SelectedItem as InvestigationRequestViewRow)?.RequestId;
            _requests.Clear();
            foreach (var row in rows)
            {
                _requests.Add(row);
            }

            RequestsGrid.SelectedItem = _requests.FirstOrDefault(r => r.RequestId == selected);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (!_loads.Superseded(nameof(LoadRequestsAsync), gen))
            {
                ShowStatus("Could not read the investigation requests: " + ex.Message);
            }
        }
    }

    private async Task LoadNotesAsync()
    {
        var gen = _loads.Claim(nameof(LoadNotesAsync));
        try
        {
            var rows = await _dataService.GetInvestigationNotesAsync(null);
            if (_loads.Superseded(nameof(LoadNotesAsync), gen))
            {
                return;
            }

            _notes.Clear();
            foreach (var row in rows)
            {
                _notes.Add(row);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (!_loads.Superseded(nameof(LoadNotesAsync), gen))
            {
                ShowStatus("Could not read the notes: " + ex.Message);
            }
        }
    }

    private async Task LoadProfilesAsync()
    {
        try
        {
            _profiles = await _dataService.GetInvestigationProfilesAsync();
            var choices = ProfileScopeBox.ItemsSource?.OfType<ScopeChoice>().ToList() ?? new List<ScopeChoice>();
            ProfilesGrid.ItemsSource = _profiles.Select(p => ProfileListItem.From(p, choices)).ToList();
            EmptyState.Show(ProfilesGrid, _profiles.Count == 0, "No profiles yet.");
            if (!HasUnsavedProfile)
            {
                ShowProfileOfScope();
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ShowStatus("Could not read the environment profiles: " + ex.Message);
        }
    }

    /// <summary>One row of the profile list (#12805).</summary>
    internal sealed record ProfileListItem(int? ServerId, int? TagId, string Scope, string FirstLine, DateTime SavedAtUtc, string By)
    {
        public string SavedDisplay => ViewerTimeHelper.FormatFleetWide(SavedAtUtc, "yyyy-MM-dd HH:mm");

        public static ProfileListItem From(InvestigationProfileViewRow p, IReadOnlyList<ScopeChoice> choices)
        {
            var name = choices.FirstOrDefault(c => c.ServerId == p.ScopeServerId && c.TagId == p.ScopeTagId)?.Label
                ?? (p.ScopeServerId is { } server ? string.Create(CultureInfo.InvariantCulture, $"Server: id {server}")
                    : p.ScopeTagId is { } tag ? string.Create(CultureInfo.InvariantCulture, $"Tag: id {tag}") : "All servers");
            var lines = p.ProfileText.Trim().Split('\n');
            return new ProfileListItem(p.ScopeServerId, p.ScopeTagId, name,
                lines.Length > 1 ? lines[0].TrimEnd() + " ..." : lines[0], p.ModifiedAtUtc, p.ModifiedBy ?? "");
        }
    }

    /// <summary>Picks the row's scope in the editor. The scope box asks about unsaved text.</summary>
    internal void PickProfile(ProfileListItem item)
    {
        var choice = ProfileScopeBox.ItemsSource?.OfType<ScopeChoice>().FirstOrDefault(c => c.ServerId == item.ServerId && c.TagId == item.TagId);
        if (choice is null)
            ShowStatus("That profile's scope is not in the list, so it cannot be edited here.");
        else
            ProfileScopeBox.SelectedItem = choice;
    }

    private void ProfilesGrid_Click(object sender, System.Windows.Input.MouseButtonEventArgs e)
    {
        for (var at = e.OriginalSource as DependencyObject; at is Visual; at = VisualTreeHelper.GetParent(at))
        {
            if (at is DataGridRow { Item: ProfileListItem item })
            {
                PickProfile(item);
                return;
            }
        }
    }

    /// <summary>Asks what to do with an unsaved profile text; a test answers in its place.</summary>
    internal Func<MessageBoxResult> AskUnsavedProfile { get; set; }

    /// <summary>The scope, text and version the profile box was filled from. The version stays with the typed text, so a
    /// save after a refresh is still refused when somebody else saved in between (#12970).</summary>
    private ScopeChoice? _profileScope;
    private string _profileReadText = "";
    private DateTime? _profileReadVersion;
    private bool _movingProfileScope;
    private bool _confirmingProfile;
    private bool _savingProfile;
    private bool _allowClose;

    private bool HasUnsavedProfile => IsEditable && !string.Equals(ProfileTextBox.Text, _profileReadText, StringComparison.Ordinal);

    private InvestigationProfileViewRow? ProfileOf(ScopeChoice? scope) => scope is null ? null
        : _profiles.FirstOrDefault(p => p.ScopeServerId == scope.ServerId && p.ScopeTagId == scope.TagId);

    /// <summary>True when the typed profile text may be replaced: it is saved, or the user saved or discarded it.</summary>
    private async Task<bool> ConfirmLeaveProfileAsync()
    {
        if (_savingProfile || _confirmingProfile)
        {
            return false;
        }

        if (!HasUnsavedProfile)
        {
            return true;
        }

        _confirmingProfile = true;
        try
        {
            var answer = AskUnsavedProfile();
            if (answer == MessageBoxResult.Yes)
            {
                await SaveProfileCommandAsync();
                return !HasUnsavedProfile;
            }

            return answer == MessageBoxResult.No;
        }
        finally
        {
            _confirmingProfile = false;
        }
    }

    private void SelectProfileScope(ScopeChoice? scope)
    {
        _movingProfileScope = true;
        try
        {
            ProfileScopeBox.SelectedItem = scope;
        }
        finally
        {
            _movingProfileScope = false;
        }
    }

    /// <summary>
    /// Holds the close while the profile text is unsaved and asks from a later dispatcher frame, because WPF refuses
    /// <c>Close()</c> inside <c>Closing</c> and the Close button asks to close twice. A window never shown has no typed text.
    /// </summary>
    protected override void OnClosing(System.ComponentModel.CancelEventArgs e)
    {
        base.OnClosing(e);
        if (_allowClose || !IsLoaded || !HasUnsavedProfile)
        {
            return;
        }

        e.Cancel = true;
        if (!_confirmingProfile)
        {
            _ = Dispatcher.InvokeAsync(async () =>
            {
                if (!_allowClose && await ConfirmLeaveProfileAsync())
                {
                    _allowClose = true;
                    Close();
                }
            });
        }
    }

    private void ShowProfileOfScope()
    {
        var scope = ProfileScopeBox.SelectedItem as ScopeChoice;
        var profile = ProfileOf(scope);
        _profileScope = scope;
        _profileReadVersion = profile?.ModifiedAtUtc;
        ProfileTextBox.Text = profile?.ProfileText ?? "";
        _profileReadText = ProfileTextBox.Text;
        ProfileTheirsPanel.Visibility = Visibility.Collapsed;
        ShowProfileModified(profile);
    }

    private void ShowProfileModified(InvestigationProfileViewRow? profile)
    {
        ProfileModifiedText.Text = profile is null ? "No profile yet."
            : "Saved " + ViewerTimeHelper.FormatFleetWide(profile.ModifiedAtUtc, "yyyy-MM-dd HH:mm")
              + (profile.ModifiedBy is { } by ? " by " + by : "");
    }

    private async Task ShowDetailAsync(InvestigationRequestViewRow? row)
    {
        var gen = _loads.Claim(nameof(ShowDetailAsync));
        _shownRequest = null;
        _loadingRequest = row;
        if (row is null)
        {
            DetailHeader.Text = "Select a request to see its brief, alerts, report and journal.";
            ClearDetail("");
            return;
        }

        DetailHeader.Text = row.ServerName + ", " + row.Family + ": " + row.State
            + (row.ClosedReason is { } reason ? " (" + reason + ")" : "")
            + (row.HeldDisplay.Length > 0 ? ". " + row.HeldDisplay : "");
        ClearDetail("Loading this request...");
        try
        {
            var detail = await ReadDetail(row.RequestId);
            if (_loads.Superseded(nameof(ShowDetailAsync), gen))
            {
                return;
            }

            BriefBox.Text = detail.BriefJson ?? "No brief yet: the brief is composed when an agent claims the request.";
            AlertsGrid.ItemsSource = detail.Alerts;
            JournalGrid.ItemsSource = detail.Journal;
            ReportBox.Text = FormatReports(detail.Reports);
            ShowReportLinks(detail.Reports.Count == 0 ? null : detail.Reports[0]);
            _shownRequest = row;
            _loadingRequest = null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (!_loads.Superseded(nameof(ShowDetailAsync), gen))
            {
                _loadingRequest = null;
                var failure = "Could not read the request's detail: " + ex.Message;
                ClearDetail(failure);
                ShowStatus(failure);
            }
        }
    }

    /// <summary>Empties everything under the header, with <paramref name="text"/> where the brief and the report go.</summary>
    private void ClearDetail(string text)
    {
        BriefBox.Text = text;
        ReportBox.Text = text;
        ShowReportLinks(null);
        AlertsGrid.ItemsSource = null;
        JournalGrid.ItemsSource = null;
    }

    /// <summary>Every report, one block each, in the order the read gave them (newest first), as the web page draws them (#12805).</summary>
    internal static string FormatReports(IReadOnlyList<InvestigationReportViewRow> reports) =>
        reports.Count == 0 ? "No report yet." : string.Join(Environment.NewLine + Environment.NewLine, reports.Select(FormatReport));

    /// <summary>The report as the detail pane shows it: verdict, root cause, summary, then the evidence as returned.</summary>
    internal static string FormatReport(InvestigationReportViewRow report)
    {
        var text = new StringBuilder();
        text.Append("Verdict: ").Append(report.Verdict)
            .Append(report.RootCauseFound ? " (root cause found)" : " (root cause not found)")
            .Append(", by ").Append(report.AgentId).Append(" at ")
            .AppendLine(ViewerTimeHelper.FormatFleetWide(report.SubmittedAtUtc, "yyyy-MM-dd HH:mm"));
        text.Append("Root cause: ").AppendLine(report.RootCause);
        if (!string.IsNullOrWhiteSpace(report.Summary))
        {
            text.Append("Summary: ").AppendLine(report.Summary);
        }

        text.Append(CorrectionsText(report.Corrections));
        text.Append(FeedbackText(report.Feedback));
        text.Append("Evidence: ").Append(EvidenceText(report.EvidenceJson));
        var queries = QueriesRun(report.QueriesRunJson);
        if (queries.Count > 0)
        {
            text.AppendLine().Append("Queries run (").Append(queries.Count).Append("):");
            foreach (var query in queries)
            {
                text.AppendLine().Append(query);
            }
        }

        if (report.FamilyOf is { } familyOf)
        {
            text.AppendLine().Append("Family of: ").Append(familyOf);
        }

        return text.ToString();
    }

    /// <summary>The statements the report says it ran; a stored value that is not a JSON array is shown as one, as stored.</summary>
    private static List<string> QueriesRun(string? queriesRunJson)
    {
        if (string.IsNullOrWhiteSpace(queriesRunJson))
        {
            return [];
        }

        try
        {
            if (System.Text.Json.Nodes.JsonNode.Parse(queriesRunJson) is System.Text.Json.Nodes.JsonArray items)
            {
                return items.Select(i => i is System.Text.Json.Nodes.JsonValue v && v.TryGetValue<string>(out var s) ? s : i?.ToJsonString() ?? "")
                    .ToList();
            }
        }
        catch (System.Text.Json.JsonException)
        {
            /* Not JSON: shown as stored. */
        }

        return [queriesRunJson];
    }

    /// <summary>The agent's dated corrections (#10245), one line each, oldest first as the read gave them; empty when there are none.</summary>
    internal static string CorrectionsText(IReadOnlyList<InvestigationReportCorrection>? corrections)
    {
        var text = new StringBuilder();
        foreach (var c in corrections ?? [])
        {
            text.Append("Correction (").Append(ViewerTimeHelper.FormatFleetWide(c.CorrectedAtUtc, "yyyy-MM-dd HH:mm")).Append("): ")
                .AppendLine(c.Text);
        }

        return text.ToString();
    }

    /// <summary>What people said about the report (#14654), newest first as the read gave it, or a line that nobody has reviewed it.</summary>
    private static string FeedbackText(List<InvestigationFeedbackRow> feedback)
    {
        if (feedback.Count == 0)
        {
            return "Feedback: nobody has reviewed this report." + Environment.NewLine;
        }

        var text = new StringBuilder();
        foreach (var f in feedback)
        {
            text.Append("Feedback (").Append(ViewerTimeHelper.FormatFleetWide(f.CreatedAtUtc, "yyyy-MM-dd HH:mm")).Append("): ")
                .Append(f.Author).Append(" said ").Append(f.Verdict);
            if (f.CorrectedVerdict is { } corrected)
            {
                text.Append(", the verdict should be ").Append(corrected);
            }

            text.AppendLine();
            if (!string.IsNullOrWhiteSpace(f.MissedStep))
            {
                text.Append("  Missed step: ").AppendLine(f.MissedStep);
            }

            if (!string.IsNullOrWhiteSpace(f.Comment))
            {
                text.Append("  Comment: ").AppendLine(f.Comment);
            }
        }

        return text.ToString();
    }

    private static readonly System.Text.Json.JsonSerializerOptions EvidenceWriteOptions = new()
    {
        WriteIndented = true,
        Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    /// <summary>
    /// The evidence as the detail pane shows it (#8555). An agent sends <c>key_numbers</c> as a string that is often JSON of
    /// its own, so the stored text shows a second layer of escapes. A string that parses to an object or array is drawn as
    /// that value, one that does not parse stays text. Evidence that is not a JSON array is shown as stored.
    /// </summary>
    internal static string EvidenceText(string? evidenceJson)
    {
        if (string.IsNullOrWhiteSpace(evidenceJson))
        {
            return evidenceJson ?? "";
        }

        try
        {
            if (System.Text.Json.Nodes.JsonNode.Parse(evidenceJson) is not System.Text.Json.Nodes.JsonArray items)
            {
                return evidenceJson;
            }

            foreach (var item in items)
            {
                if (item is System.Text.Json.Nodes.JsonObject obj
                    && obj["key_numbers"] is System.Text.Json.Nodes.JsonValue value
                    && value.TryGetValue<string>(out var typed))
                {
                    try
                    {
                        if (System.Text.Json.Nodes.JsonNode.Parse(typed) is System.Text.Json.Nodes.JsonObject or System.Text.Json.Nodes.JsonArray)
                        {
                            obj["key_numbers"] = System.Text.Json.Nodes.JsonNode.Parse(typed);
                        }
                    }
                    catch (System.Text.Json.JsonException)
                    {
                        /* Not JSON: the string stays as the agent typed it. */
                    }
                }
            }

            return items.ToJsonString(EvidenceWriteOptions);
        }
        catch (System.Text.Json.JsonException)
        {
            return evidenceJson;
        }
    }

    /// <summary>
    /// One report link as the detail pane shows it (#5914): its label, and the URI to open, or null with the reason when
    /// <see cref="InvestigationReportLinks.UrlProblem"/> refuses the URL. The check runs again on render because a row can
    /// reach the store without the submit tool, and a file or UNC link opened on Windows sends the user's credentials to its host.
    /// </summary>
    internal static (string Label, Uri? Target, string? Refused) LinkItem(InvestigationReportLink link)
    {
        var label = link.Kind + (string.IsNullOrEmpty(link.Key) ? "" : " " + link.Key) + ": " + link.Url;
        if (InvestigationReportLinks.UrlProblem(link.Url) is { } problem)
            return (label, null, problem);
        return Uri.TryCreate(link.Url, UriKind.Absolute, out var uri) ? (label, uri, null) : (label, null, "not an absolute URL.");
    }

    /// <summary>The report's links under the report box: a safe one as a hyperlink, a refused one as plain text that says
    /// why. No report, or none with links: the line is hidden.</summary>
    private void ShowReportLinks(InvestigationReportViewRow? report)
    {
        ReportLinks.Inlines.Clear();
        if (report is null || report.Links.Count == 0)
        {
            ReportLinks.Visibility = Visibility.Collapsed;
            return;
        }

        ReportLinks.Inlines.Add(new System.Windows.Documents.Run("Links: "));
        for (var i = 0; i < report.Links.Count; i++)
        {
            if (i > 0)
                ReportLinks.Inlines.Add(new System.Windows.Documents.LineBreak());
            var (label, target, refused) = LinkItem(report.Links[i]);
            if (target is null)
            {
                ReportLinks.Inlines.Add(new System.Windows.Documents.Run(label + " (shown as text: " + refused + ")"));
                continue;
            }

            var hyperlink = new System.Windows.Documents.Hyperlink(new System.Windows.Documents.Run(label)) { NavigateUri = target };
            hyperlink.RequestNavigate += (_, e) =>
            {
                /* Checked once more at the click: only an https URL the rule passes is handed to the shell. */
                if (InvestigationReportLinks.IsSafeUrl(e.Uri.OriginalString))
                    System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo { FileName = e.Uri.AbsoluteUri, UseShellExecute = true });
                e.Handled = true;
            };
            ReportLinks.Inlines.Add(hyperlink);
        }

        ReportLinks.Visibility = Visibility.Visible;
    }

    /// <summary>Close: checks the shown request and the reason, then closes that request and reloads.</summary>
    internal async Task CloseRequestCommandAsync()
    {
        var shown = _shownRequest;
        if (shown is null && RequestsGrid.SelectedItem is not null)
        {
            ShowStatus("Nothing was closed: the detail of the selected request is not shown yet.");
            return;
        }

        if (CloseError(shown, CloseReasonBox.Text) is { } error)
        {
            ShowStatus(error);
            return;
        }

        try
        {
            var closed = await CloseRequest(shown!.RequestId, CloseReasonBox.Text);
            ShowStatus(closed ? "Request closed." : "The request was not closed: it is closed or expired already, or gone.");
            CloseReasonBox.Text = "";
            await LoadRequestsAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ShowStatus("Could not close the request: " + ViewerDataService.InputErrorText(ex));
        }
    }

    /// <summary>
    /// Save Feedback (#5913): checks the selection and values, records the signed-in login's feedback on the report and
    /// reloads. A second save by the same login replaces the first, which the status line says. A read-only seat's refusal
    /// (<see cref="ViewerReadOnlyException"/>) is shown in its own words.
    /// </summary>
    internal async Task SaveFeedbackCommandAsync()
    {
        var selected = FeedbackReportsGrid.SelectedItem as FeedbackReportItem;
        var verdict = (FeedbackVerdictBox.SelectedItem as ComboBoxItem)?.Tag as string;
        var corrected = (FeedbackCorrectedBox.SelectedItem as ComboBoxItem)?.Tag as string;
        if (FeedbackError(selected, verdict, corrected, FeedbackMissedBox.Text, FeedbackCommentBox.Text) is { } error)
        {
            ShowStatus(error);
            return;
        }

        try
        {
            var sent = ReadFeedbackInput();
            var result = await RecordFeedback(
                selected!.Row.RequestId, verdict!, CorrectedVerdictOf(corrected), FeedbackMissedBox.Text, FeedbackCommentBox.Text);
            ShowStatus(result.Outcome switch
            {
                InvestigationFeedbackOutcome.Recorded => "Feedback recorded.",
                InvestigationFeedbackOutcome.Replaced => "Feedback recorded; it replaced your earlier feedback on this report.",
                _ => result.Message ?? "The feedback was not recorded.",
            });
            if (result.Outcome is InvestigationFeedbackOutcome.Recorded or InvestigationFeedbackOutcome.Replaced)
            {
                ClearFeedbackInput(selected.Row.RequestId, sent);
                await LoadFeedbackAsync();
                if ((_loadingRequest ?? _shownRequest) is { } shown && shown.RequestId == selected.Row.RequestId)
                {
                    await ShowDetailAsync(shown);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ShowStatus("Could not record the feedback: " + ViewerDataService.InputErrorText(ex));
        }
    }

    /// <summary>Approve or Reject: checks the selection, then decides the note and reloads.</summary>
    internal async Task DecideNoteCommandAsync(bool approve)
    {
        var selected = NotesGrid.SelectedItem as InvestigationNoteViewRow;
        if (DecideError(selected, approve) is { } error)
        {
            ShowStatus(error);
            return;
        }

        try
        {
            var decided = await _dataService.DecideInvestigationNoteAsync(selected!.NoteId, approve, _login);
            ShowStatus(decided ? (approve ? "Note approved." : "Note rejected.") : "The note was not changed: it was already decided, it expired, or it is gone.");
            await LoadNotesAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ShowStatus("Could not decide the note: " + ViewerDataService.InputErrorText(ex));
        }
    }

    /// <summary>Write Note: checks the text and the lifetime, then writes an approved note and reloads.</summary>
    internal async Task WriteNoteCommandAsync()
    {
        if (WriteNoteError(NoteTextBox.Text, NoteDaysBox.Text, out var days) is { } error)
        {
            ShowStatus(error);
            return;
        }

        if (NoteScopeBox.SelectedItem is not ScopeChoice scope)
        {
            ShowStatus("Choose the fleet or a server in Scope.");
            return;
        }

        try
        {
            await _dataService.WriteInvestigationNoteAsync(scope.ServerId, NoteMetricBox.Text, NoteTextBox.Text, _login, days);
            ShowStatus("Note written.");
            NoteTextBox.Text = "";
            await LoadNotesAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ShowStatus("Could not write the note: " + ViewerDataService.InputErrorText(ex));
        }
    }

    /// <summary>Save Profile: checks the scope and the text, then saves (or, blank, removes) the scope's profile.</summary>
    internal Task SaveProfileCommandAsync() => SaveProfileCommandAsync(again: false);

    private async Task SaveProfileCommandAsync(bool again)
    {
        if (_savingProfile)
        {
            return;
        }

        var scope = ProfileScopeBox.SelectedItem as ScopeChoice;
        if (SaveProfileError(scope, ProfileTextBox.Text) is { } error)
        {
            ShowStatus(error);
            return;
        }

        var sameTextRefused = false;

        /* Text typed or a scope chosen while the write runs would be replaced by its answer. */
        _savingProfile = true;
        ProfileTextBox.IsReadOnly = true;
        ProfileScopeBox.IsEnabled = false;
        try
        {
            /* The version this window showed (#6274): a profile saved by someone else since is refused, not overwritten. */
            await _dataService.SaveInvestigationProfileAsync(scope!.ServerId, scope.TagId, ProfileTextBox.Text, _login, _profileReadVersion);
            _profileReadText = ProfileTextBox.Text;
            ShowStatus(string.IsNullOrWhiteSpace(ProfileTextBox.Text) ? "Profile removed." : "Profile saved.");
            await LoadProfilesAsync();
        }
        catch (PerformanceMonitor.Darling.Storage.InvestigationProfileConflictException)
        {
            sameTextRefused = await ShowProfileConflictAsync(scope!, again);
        }
        catch (ArgumentException ex)
        {
            /* The store's refusal sentence (#6400: a tag that no longer exists), without the parameter name the exception adds. */
            ShowStatus(ViewerDataService.InputErrorText(ex).Split('\n')[0]);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ShowStatus("Could not save the profile: " + ex.Message);
        }
        finally
        {
            _savingProfile = false;
            ProfileTextBox.IsReadOnly = !IsEditable;
            ProfileScopeBox.IsEnabled = true;
        }

        if (sameTextRefused)
        {
            await SaveProfileCommandAsync(again: true);
        }
    }

    /// <summary>A refused save keeps the typed text, shows the saved text under it, and takes the saved version, so the next
    /// save replaces that text on purpose (#12970). True, with nothing shown, when the saved text is the one this window last read
    /// or saved: only the version is newer (the read after this window's own save failed), so the caller saves again, once.</summary>
    private async Task<bool> ShowProfileConflictAsync(ScopeChoice scope, bool again)
    {
        try
        {
            _profiles = await _dataService.GetInvestigationProfilesAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ShowStatus("Somebody else changed this profile first, so your text was not saved, and the saved text could not be read: " + ex.Message);
            return false;
        }

        var saved = ProfileOf(scope);
        _profileReadVersion = saved?.ModifiedAtUtc;
        if (!again && string.Equals(saved?.ProfileText ?? "", _profileReadText.Trim(), StringComparison.Ordinal))
        {
            return true;
        }

        _profileReadText = saved?.ProfileText ?? "";
        ProfileTheirsBox.Text = _profileReadText;
        ProfileTheirsPanel.Visibility = saved is null ? Visibility.Collapsed : Visibility.Visible;
        ShowProfileModified(saved);
        ShowStatus(saved is null
            ? "Somebody else removed this profile first, so your text was not saved. Save Profile again to add it."
            : "Somebody else saved this profile first, so your text was not saved. Their text is under yours. Save Profile again to replace it.");
        return false;
    }

    private void ShowStatus(string message) => StatusText.Text = message;

    private async void RequestStateFilter_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (IsLoaded)
        {
            await LoadRequestsAsync();
        }
    }

    private async void Refresh_Click(object sender, RoutedEventArgs e) => await LoadAllAsync();

    private async void RequestsGrid_SelectionChanged(object sender, SelectionChangedEventArgs e) =>
        await ShowDetailAsync(RequestsGrid.SelectedItem as InvestigationRequestViewRow);

    private void FeedbackReportsGrid_SelectionChanged(object sender, SelectionChangedEventArgs e) =>
        ShowFeedbackOf(FeedbackReportsGrid.SelectedItem as FeedbackReportItem);

    private async void FeedbackWindowBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (IsLoaded)
        {
            await LoadFeedbackAsync();
        }
    }

    private async void SaveFeedback_Click(object sender, RoutedEventArgs e) => await SaveFeedbackCommandAsync();

    private async void ProfileScopeBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_movingProfileScope)
        {
            return;
        }

        if (HasUnsavedProfile)
        {
            var next = ProfileScopeBox.SelectedItem as ScopeChoice;
            SelectProfileScope(_profileScope);
            if (!await ConfirmLeaveProfileAsync())
            {
                return;
            }

            SelectProfileScope(next);
        }

        ShowProfileOfScope();
    }

    private async void CloseRequest_Click(object sender, RoutedEventArgs e) => await CloseRequestCommandAsync();

    private async void ApproveNote_Click(object sender, RoutedEventArgs e) => await DecideNoteCommandAsync(approve: true);

    private async void RejectNote_Click(object sender, RoutedEventArgs e) => await DecideNoteCommandAsync(approve: false);

    private async void WriteNote_Click(object sender, RoutedEventArgs e) => await WriteNoteCommandAsync();

    private async void SaveProfile_Click(object sender, RoutedEventArgs e) => await SaveProfileCommandAsync();

    private void CloseWindow_Click(object sender, RoutedEventArgs e) => Close();
}
