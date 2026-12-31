using System.Windows;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Helpers;

/// <summary>
/// The window-level face of the pending-restore refusal. A window that edits mute rules checks for a pending restore first and shows
/// <see cref="Refuse"/>, and shows <see cref="SaveFailed"/> when a write was not saved.
/// </summary>
internal static class PendingRestoreNotice
{
    /// <summary>True, after telling the user why, when a restore of <paramref name="table"/> is pending.</summary>
    internal static bool Refuse(string table, Window? owner = null)
    {
        if (RefusalText(table, App.ArchiveDirectory) is not { } text) return false;
        if (owner != null) MessageBox.Show(owner, text, "Saved settings restore pending", MessageBoxButton.OK, MessageBoxImage.Warning);
        else MessageBox.Show(text, "Saved settings restore pending", MessageBoxButton.OK, MessageBoxImage.Warning);
        return true;
    }

    private static string? RefusalText(string table, string archiveDirectory)
    {
        try
        {
            PreservedTableRestore.ThrowIfRestorePending(archiveDirectory, table);
            return null;
        }
        catch (PendingRestoreException ex)
        {
            return ex.Message;
        }
    }

    /// <summary>
    /// Runs an open mute rule dialog's write and answers the text the dialog shows, or null when it saved (#12961). A reset can
    /// start while the dialog is open, so the pending restore is checked here, right before the write.
    /// </summary>
    internal static async Task<string?> MuteSaveRefusalAsync(Func<Task<bool>> write, string? archiveDirectory = null) =>
        RefusalText("config_mute_rules", archiveDirectory ?? App.ArchiveDirectory) ?? (await write() ? null : SaveFailedText);

    /// <summary><see cref="MuteSaveRefusalAsync"/> for an edit: a rule that changed since <paramref name="opened"/> is refused too (#14260).</summary>
    internal static async Task<string?> MuteEditRefusalAsync(MuteRuleService service, MuteRule edited, MuteRule opened)
    {
        var result = MuteRuleEditResult.NotSaved;
        var refusal = await MuteSaveRefusalAsync(async () =>
            (result = await service.UpdateRuleAsync(edited, opened)) == MuteRuleEditResult.Saved);
        return result == MuteRuleEditResult.Changed ? MuteRuleChangedText : refusal;
    }

    /// <summary><see cref="MuteSaveRefusalAsync"/> for a new rule: one that repeats a rule in force is refused too (#12952).</summary>
    internal static async Task<string?> MuteAddRefusalAsync(MuteRuleService service, MuteRule rule) =>
        MuteRuleDuplicates.Find(service.GetRules(), rule, DateTime.UtcNow) is null
            ? await MuteSaveRefusalAsync(() => service.AddRuleAsync(rule))
            : MuteRuleDuplicates.Notice;

    internal const string MuteRuleChangedText = "This mute rule changed while it was open. Close this window and open it again.";

    internal const string SaveFailedText = "The mute rule change couldn't be saved, so it wasn't applied. The log has the reason.";

    internal const string MuteMoveFailedText =
        "The server was saved, but not all of its mute rules could follow it to its new id, so those rules don't mute its alerts. " +
        "Delete them and create them again for this server. The log has the reason.";

    /// <summary>Tells the user a mute-rule write the store refused was not applied (the service returned false).</summary>
    internal static void SaveFailed(Window? owner = null) => Show(owner, SaveFailedText, "Mute rule not saved");

    /// <summary>Where the notice goes. A test swaps it, since a MessageBox blocks the thread that opens it.</summary>
    internal static Action<Window?, string, string> Show { get; set; } = (owner, message, title) =>
    {
        if (owner != null) MessageBox.Show(owner, message, title, MessageBoxButton.OK, MessageBoxImage.Warning);
        else MessageBox.Show(message, title, MessageBoxButton.OK, MessageBoxImage.Warning);
    };
}
