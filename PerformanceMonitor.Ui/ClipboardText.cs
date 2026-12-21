/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Guarded clipboard reads and writes for the shared Plan Viewer paste/copy paths. Another process momentarily holding the
/// clipboard (a clipboard manager, Office, a browser, an RDP session) makes <see cref="Clipboard.GetText()"/> and
/// <see cref="Clipboard.SetText(string)"/> throw <see cref="COMException"/> (<c>CLIPBRD_E_CANT_OPEN</c>, 0x800401D0), which
/// is transient and must not take the app down (reads: #2833, writes: #4582). Each call is a short bounded retry that returns
/// failure instead of throwing, and each caller chooses what to do.
/// </summary>
/// <remarks>
/// The worst case is seconds (#4624): each attempt calls into WPF, whose own internal OLE retry loop runs before it throws
/// and takes about 1.1 s. Nothing here can shorten that loop, so the bound is an attempt count plus a <c>Stopwatch</c> budget
/// checked between attempts. The budget only skips an attempt, never cuts one short, so the worst case is the budget plus one
/// attempt. <see cref="TryRead"/> sleeps between attempts. <see cref="TryReadAsync"/> awaits <see cref="Task.Delay(int)"/>
/// so a UI-thread caller keeps its message pump between attempts (#2837), though each attempt still blocks.
/// <see cref="TrySetText"/> sleeps like <see cref="TryRead"/> because every call site is a synchronous handler.
/// </remarks>
public static class ClipboardText
{
    // CLIPBRD_E_CANT_OPEN is transient, but every attempt still pays WPF's own internal OLE retry before it throws (about
    // 1.1 s, #4624). Two attempts about 25 ms apart bound the worst case to roughly 2.3 s.
    private const int MaxAttempts = 2;
    private const int RetryDelayMs = 25;

    // The backstop for a call slower than the ~1.1 s #4624 measured: checked between attempts, never
    // mid-attempt (a WPF call already in flight can't be interrupted), so a first attempt that alone spends
    // the budget is not retried. An attempt that ends just inside the budget is still followed by one more,
    // so the worst case is this budget plus one attempt, not the budget itself.
    private static readonly TimeSpan RetryBudget = TimeSpan.FromSeconds(2.5);

    // The backoff between attempts, swapped out by tests so a pin can assert the delay the product REQUESTS
    // (rather than timing it, which thread-pool starvation makes noise). Default to the real Thread.Sleep /
    // Task.Delay. Same role as ReadOnce / WriteOnce below.
    internal static Action<int> SleepBackoff { get; set; } = Thread.Sleep;
    internal static Func<int, Task> DelayBackoff { get; set; } = static ms => Task.Delay(ms);

    // Shared by every retry loop below: true while there is both an attempt and a time budget left to
    // spend on one more try. Checked between attempts, so a budget already spent skips straight to the
    // failure return instead of starting another ~1.1 s wait.
    private static bool HasRetryBudget(int attempt, Stopwatch stopwatch) =>
        attempt < MaxAttempts && stopwatch.Elapsed < RetryBudget;

    /// <summary>
    /// Synchronously reads the clipboard's text, retrying briefly if it cannot be opened. Returns <c>true</c> with the text
    /// (possibly empty, so callers keep their own "no text" handling), or <c>false</c> with an empty string after the bounded
    /// retries. Only the clipboard-open failure family (<see cref="COMException"/> / <see cref="ExternalException"/>) is
    /// swallowed. Blocks with <see cref="Thread.Sleep(int)"/> between attempts, so a UI-thread caller should use
    /// <see cref="TryReadAsync"/>.
    /// </summary>
    public static bool TryRead(out string text)
    {
        var stopwatch = Stopwatch.StartNew();

        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            if (TryReadOnce(out text))
            {
                return true;
            }

            if (!HasRetryBudget(attempt, stopwatch))
            {
                break;
            }

            SleepBackoff(RetryDelayMs);
        }

        text = string.Empty;
        return false;
    }

    /// <summary>
    /// Async sibling of <see cref="TryRead"/> for UI-thread callers: the same bounded retry, but the backoff awaits
    /// <see cref="Task.Delay(int)"/> so the message pump stays responsive (#2837). <c>Ok = true</c> with the text (possibly
    /// empty) on success, <c>Ok = false</c> with an empty string after the bounded retries. Only the clipboard-open failure family
    /// (<see cref="COMException"/> / <see cref="ExternalException"/>) is swallowed. A first-attempt success completes
    /// synchronously but the retry path yields, so a key handler that suppresses the gesture sets <c>e.Handled</c> BEFORE
    /// awaiting this, or the key finishes routing unsuppressed on retry (#2837).
    /// </summary>
    public static async Task<(bool Ok, string Text)> TryReadAsync()
    {
        var stopwatch = Stopwatch.StartNew();

        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            if (TryReadOnce(out var text))
            {
                return (true, text);
            }

            if (!HasRetryBudget(attempt, stopwatch))
            {
                break;
            }

            // No ConfigureAwait(false): the next attempt calls Clipboard.GetText(), which must run on the
            // STA UI thread, so we deliberately resume on the captured (UI) SynchronizationContext.
            await DelayBackoff(RetryDelayMs);
        }

        return (false, string.Empty);
    }

    // The actual read, swapped out by tests so a pin can force the clipboard-open failure - with a
    // controlled delay standing in for WPF's own ~1.1 s internal retry (#4624) - without a real busy
    // clipboard. Defaults to the real WPF call. Matches WriteOnce's role for TrySetText below.
    internal static Func<string> ReadOnce { get; set; } = Clipboard.GetText;

    /// <summary>
    /// One guarded <see cref="Clipboard.GetText()"/> attempt shared by <see cref="TryRead"/> and <see cref="TryReadAsync"/>:
    /// <c>true</c> with the text, or <c>false</c> with an empty string on the clipboard-open failure family
    /// (<see cref="COMException"/> / <see cref="ExternalException"/>), which the caller retries.
    /// </summary>
    private static bool TryReadOnce(out string text)
    {
        try
        {
            text = ReadOnce();
            return true;
        }
        catch (ExternalException)
        {
            // COMException (the CLIPBRD_E_CANT_OPEN we care about) derives from ExternalException, so this one
            // catch covers both.
            text = string.Empty;
            return false;
        }
    }

    /// <summary>
    /// Writes <paramref name="text"/> to the clipboard, retrying briefly if it cannot be opened (#4582: an unguarded
    /// <see cref="Clipboard.SetText(string)"/> or <see cref="Clipboard.SetDataObject(object, bool)"/> throws when another
    /// process holds the clipboard). Returns <c>true</c> on success, <c>false</c> after the bounded retries. Only the
    /// clipboard-open failure family is swallowed. Blocks with <see cref="Thread.Sleep(int)"/> like <see cref="TryRead"/>,
    /// since every call site is a synchronous handler.
    /// </summary>
    public static bool TrySetText(string text)
    {
        var stopwatch = Stopwatch.StartNew();

        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            if (TrySetTextOnce(text))
            {
                return true;
            }

            if (!HasRetryBudget(attempt, stopwatch))
            {
                break;
            }

            SleepBackoff(RetryDelayMs);
        }

        return false;
    }

    // The actual write, swapped out by tests so a pin can force the clipboard-open failure without a real
    // busy clipboard (COMException/ExternalException isn't something a test can provoke on demand). Defaults
    // to the real WPF call.
    internal static Action<string> WriteOnce { get; set; } = Clipboard.SetText;

    /// <summary>
    /// One guarded write attempt for <see cref="TrySetText"/>: <c>true</c> on success, <c>false</c> on the clipboard-open
    /// failure family (<see cref="COMException"/> / <see cref="ExternalException"/>), which the caller retries.
    /// </summary>
    private static bool TrySetTextOnce(string text)
    {
        try
        {
            WriteOnce(text);
            return true;
        }
        catch (ExternalException)
        {
            return false;
        }
    }

    /// <summary>
    /// Guarded sibling of <see cref="TrySetText"/> for <see cref="Clipboard.SetDataObject(object, bool)"/> call sites: a plain
    /// string via <c>SetDataObject</c> (which avoids WPF's <c>Clipboard.Flush()</c>) and the chart bitmap copy. Same retry and
    /// failure family as <see cref="TrySetText"/>.
    /// </summary>
    public static bool TrySetDataObject(object data, bool copy = false)
    {
        var stopwatch = Stopwatch.StartNew();

        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            if (TrySetDataObjectOnce(data, copy))
            {
                return true;
            }

            if (!HasRetryBudget(attempt, stopwatch))
            {
                break;
            }

            SleepBackoff(RetryDelayMs);
        }

        return false;
    }

    // Swapped out by tests, matching WriteOnce's role for TrySetText.
    internal static Action<object, bool> WriteDataObjectOnce { get; set; } = Clipboard.SetDataObject;

    private static bool TrySetDataObjectOnce(object data, bool copy)
    {
        try
        {
            WriteDataObjectOnce(data, copy);
            return true;
        }
        catch (ExternalException)
        {
            return false;
        }
    }
}
