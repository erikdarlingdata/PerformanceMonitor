/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using System.Windows.Media.Imaging;
using Hardcodet.Wpf.TaskbarNotification;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's system-tray icon + minimize-to-tray behavior, ported from Lite's SystemTrayService and
/// adapted for the headless viewer:
/// <list type="bullet">
/// <item>there is no in-process collector to pause, so the context menu has no collection Pause/Resume item
/// (Lite's) — collection is the separate Darling service's job. It does carry Pause Notifications (#11889), which holds only the
/// tray toasts;</item>
/// <item>minimize-to-tray reads a caller-supplied <c>Func&lt;bool&gt;</c> (the live
/// <see cref="ViewerAppSettings.MinimizeToTray"/> value) instead of Lite's <c>App.MinimizeToTray</c> static;</item>
/// <item>the snoozable toast takes a persist-snooze callback (the viewer writes the mute rule straight to
/// Postgres) instead of Lite's in-process <c>MuteRuleService</c>.</item>
/// </list>
/// The tray icon is created once and lives for the process lifetime; toasts are surfaced by the
/// MainWindow's alert-history poll (there is no in-process alert engine in the viewer).
/// </summary>
public sealed class SystemTrayService : IDisposable
{
    private const string TooltipText = "Performance Monitor Darling Viewer";

    private TaskbarIcon? _trayIcon;
    private readonly Window _mainWindow;
    private readonly Action _restoreWindow;
    private readonly Func<bool> _minimizeToTrayEnabled;
    private bool _disposed;

    /* #11889: the tray's own Pause notifications state, in memory only. The timer fires at the pause's end to put the tip back. */
    private readonly TimeProvider _time;
    private readonly TrayNotificationPause _pause;
    private MenuItem? _resumeNotificationsItem;
    private ITimer? _pauseExpiryTimer;

    /// <param name="mainWindow">The window whose minimize is intercepted and hidden to the tray.</param>
    /// <param name="restoreWindow">
    /// The window's own WPF restore (the viewer's <c>MainWindow.SurfaceWindow</c>, shared with the
    /// single-instance surface path). The tray must restore through WPF's <see cref="Window.Show"/> path,
    /// never a raw Win32 ShowWindow, or a tray-hidden window comes back blank (Lite #1050).
    /// </param>
    /// <param name="minimizeToTrayEnabled">Reads the live Minimize-to-tray setting each time the window minimizes.</param>
    public SystemTrayService(Window mainWindow, Action restoreWindow, Func<bool> minimizeToTrayEnabled, TimeProvider? time = null)
    {
        _mainWindow = mainWindow ?? throw new ArgumentNullException(nameof(mainWindow));
        _restoreWindow = restoreWindow ?? throw new ArgumentNullException(nameof(restoreWindow));
        _minimizeToTrayEnabled = minimizeToTrayEnabled ?? throw new ArgumentNullException(nameof(minimizeToTrayEnabled));
        _time = time ?? TimeProvider.System;
        _pause = new TrayNotificationPause(_time);
        _pause.Changed += OnNotificationPauseChanged;
        ThemeManager.ThemeChanged += OnThemeChanged;
    }

    /// <summary>The pause of tray toasts the tray menu starts and ends (#11889).</summary>
    internal TrayNotificationPause NotificationPause => _pause;

    /// <summary>The tray icon this service built, for tests that read what the shell is given. Null before <see cref="Initialize"/>.</summary>
    internal TaskbarIcon? TrayIcon => _trayIcon;

    /// <summary>
    /// Initializes the system tray icon with its context menu. Safe to call again: it disposes the old icon and
    /// re-subscribes the StateChanged handler exactly once. A theme change does not come through here; it restyles
    /// the icon that exists (<see cref="ApplyTheme"/>).
    /// </summary>
    public void Initialize()
    {
        _trayIcon?.Dispose();

        _trayIcon = new TaskbarIcon();

        /* Load icon */
        try
        {
            var iconUri = new Uri("pack://application:,,,/EDD.ico", UriKind.Absolute);
            _trayIcon.IconSource = new BitmapImage(iconUri);
        }
        catch
        {
            /* Icon loading failed - tray icon will be blank but functional */
        }

        ApplyTheme();

        /* Double-click to show window */
        _trayIcon.TrayMouseDoubleClick += (s, e) => _restoreWindow();

        /* Handle minimize to tray. Unsubscribe first, so a second Initialize does not stack a duplicate
           StateChanged handler on the app-lifetime window. */
        _mainWindow.StateChanged -= MainWindow_StateChanged;
        _mainWindow.StateChanged += MainWindow_StateChanged;
    }

    /// <summary>
    /// Gives the tray icon its tip and builds its context menu for the current theme, on the icon that already exists. A theme
    /// change runs this in place of rebuilding the icon: disposing the icon leaves a toast on screen open, with its close
    /// timer stopped and no icon that can close it, and the next toast opens over it (#8475). The toast itself follows the
    /// theme through <see cref="WindowlessThemeFollower"/>.
    /// </summary>
    private void ApplyTheme()
    {
        if (_trayIcon == null)
        {
            return;
        }

        /* #9992: the icon's tip is the standard one the shell draws, and ToolTipText is all of it. The tray library registers
           the icon as NOTIFYICON_VERSION_4, where the shell hides the standard tip unless NIF_SHOWTIP rides on every
           Shell_NotifyIcon call, and the library sends that flag only while TrayToolTip is null. With the tip hidden,
           Windows 11 leaves the icon's notification-area button without a name for a screen reader to announce or UI
           Automation to find it by. With the flag on, a styled TrayToolTip popup would open beside the shell's own tip.
           So the icon has no TrayToolTip. */
        _trayIcon.ToolTipText = TooltipSentence();

        /* Build context menu: Show Window / Pause Notifications / Exit. The viewer has no in-process collection to pause. */
        var contextMenu = new ContextMenu();

        var showItem = new MenuItem { Header = "_Show Window", Icon = new TextBlock { Text = "📊", Background = Brushes.Transparent } };
        showItem.Click += (s, e) => _restoreWindow();
        contextMenu.Items.Add(showItem);

        /* #11889: Pause notifications holds only tray toasts for a set time. Resume shows only while one is on. */
        var pauseNotificationsItem = new MenuItem { Header = "Pause _Notifications", Icon = new TextBlock { Text = "🔕", Background = Brushes.Transparent } };
        pauseNotificationsItem.Items.Add(PauseChoice("_30 minutes", TimeSpan.FromMinutes(30)));
        pauseNotificationsItem.Items.Add(PauseChoice("_1 hour", TimeSpan.FromHours(1)));
        pauseNotificationsItem.Items.Add(PauseChoice("_4 hours", TimeSpan.FromHours(4)));
        pauseNotificationsItem.Items.Add(PauseChoice("Until the Viewer _restarts", null));
        contextMenu.Items.Add(pauseNotificationsItem);

        _resumeNotificationsItem = new MenuItem { Header = "Resume _Notifications", Icon = new TextBlock { Text = "🔔", Background = Brushes.Transparent } };
        _resumeNotificationsItem.Click += (s, e) => _pause.Resume();
        _resumeNotificationsItem.Visibility = _pause.IsPaused ? Visibility.Visible : Visibility.Collapsed;
        contextMenu.Items.Add(_resumeNotificationsItem);

        contextMenu.Items.Add(new Separator());

        var exitItem = new MenuItem { Header = "E_xit", Icon = new TextBlock { Text = "✕", Background = Brushes.Transparent } };
        exitItem.Click += (s, e) => ExitApplication();
        contextMenu.Items.Add(exitItem);

        _trayIcon.ContextMenu = contextMenu;
    }

    private MenuItem PauseChoice(string header, TimeSpan? duration)
    {
        var item = new MenuItem { Header = header };
        item.Click += (s, e) => _pause.Pause(duration);
        return item;
    }

    /// <summary>The sentence the icon's tip shows and the shell names the icon with. While toasts are paused it says so and until when (#11889).</summary>
    private string TooltipSentence() =>
        _pause.TipNote("the Viewer") is { } note ? $"{TooltipText} ({note})" : TooltipText;

    /// <summary>
    /// #11889: a pause started or ended from the menu. Moves the tip and the Resume item, and arms one timer for the pause's
    /// end so the tip reverts then. A held toast is dropped, never replayed.
    /// </summary>
    private void OnNotificationPauseChanged(object? sender, EventArgs e)
    {
        _pauseExpiryTimer?.Dispose();
        _pauseExpiryTimer = null;

        if (_pause.Remaining is { } remaining)
        {
            _pauseExpiryTimer = _time.CreateTimer(
                _ => _mainWindow.Dispatcher.InvokeAsync(RefreshNotificationPauseWording),
                null, remaining, Timeout.InfiniteTimeSpan);
        }

        RefreshNotificationPauseWording();
    }

    private void RefreshNotificationPauseWording()
    {
        if (_trayIcon == null)
        {
            return;
        }

        _trayIcon.ToolTipText = TooltipSentence();

        if (_resumeNotificationsItem != null)
        {
            _resumeNotificationsItem.Visibility = _pause.IsPaused ? Visibility.Visible : Visibility.Collapsed;
        }
    }

    private void MainWindow_StateChanged(object? sender, EventArgs e)
    {
        if (_mainWindow.WindowState == WindowState.Minimized && _minimizeToTrayEnabled())
        {
            _mainWindow.Hide();
        }
    }

    private static void ExitApplication()
    {
        Application.Current.Shutdown();
    }

    /// <summary>
    /// Shows a plain balloon notification from the system tray icon. No-op if the tray icon hasn't been
    /// initialized.
    /// </summary>
    public void ShowNotification(string title, string message, BalloonIcon icon) =>
        Toast(() => _trayIcon?.ShowBalloonTip(title, message, icon));

    /// <summary>
    /// #11889: the one place every tray toast passes through. While notifications are paused the toast is dropped, and the
    /// alert it came from stays in the alert history either way.
    /// </summary>
    internal void Toast(Action show)
    {
        if (_pause.IsPaused)
        {
            return;
        }

        show();
    }

    /// <summary>
    /// Shows a themed, button-less balloon (the same card chrome as the snoozable condition cards)
    /// for resolved/cleared conditions, so an "all clear" toast no longer renders as a plain, unthemed
    /// Windows balloon. Pass <see cref="ToastSeverity.Success"/> for a green-check "resolved" accent.
    /// No-op if the tray icon hasn't been initialized.
    /// </summary>
    public void ShowStyledNotification(string title, string message, ToastSeverity severity) =>
        Toast(() =>
        {
            if (_trayIcon == null)
            {
                return;
            }

            var trayIcon = _trayIcon;
            var balloon = new StyledBalloon(title, message, severity);
            trayIcon.ShowCustomBalloon(balloon, System.Windows.Controls.Primitives.PopupAnimation.Slide, StyledToastTimeoutMs);
            HoldWhileRead(balloon, trayIcon, StyledToastTimeoutMs);
        });

    /// <summary>
    /// Shows a custom interactive balloon with snooze buttons. The <paramref name="onSnooze"/> callback
    /// persists a temporary mute rule scoped to the alert's server + metric (the viewer writes it straight
    /// to <c>config_mute_rules</c>). No-op if the tray icon hasn't been initialized.
    /// </summary>
    public void ShowSnoozableNotification(
        string title,
        string message,
        BalloonIcon icon,
        Func<TimeSpan, Task> onSnooze) =>
        Toast(() =>
        {
            if (_trayIcon == null)
            {
                return;
            }

            var trayIcon = _trayIcon;
            var balloon = new SnoozeBalloon(title, message, icon, onSnooze, () => trayIcon.CloseBalloon());
            trayIcon.ShowCustomBalloon(balloon, System.Windows.Controls.Primitives.PopupAnimation.Slide, SnoozeToastTimeoutMs);
            HoldWhileRead(balloon, trayIcon, SnoozeToastTimeoutMs);
        });

    /// <summary>How long a plain (cleared or resolved) card stays, and how long a snoozable one stays, without a reader on it.</summary>
    private const int StyledToastTimeoutMs = 10000;
    private const int SnoozeToastTimeoutMs = 15000;

    /// <summary>
    /// #8475: a card stays while the pointer is on it or keyboard focus is inside it, and its timeout runs again from the
    /// moment the reader leaves, so a message long enough to scroll is not closed under the reader. The hold's two actions
    /// act only while this card is the balloon the tray is showing: a card that the next toast has replaced, or that Dismiss
    /// has closed, neither stops the current balloon's timer nor closes it.
    /// </summary>
    private static void HoldWhileRead(FrameworkElement balloon, TaskbarIcon trayIcon, int timeoutMs) =>
        BalloonHoverHold.Attach(
            balloon,
            TimeSpan.FromMilliseconds(timeoutMs),
            holdOpen: () => { if (IsShowing(trayIcon, balloon)) trayIcon.ResetBalloonCloseTimer(); },
            close: () => { if (IsShowing(trayIcon, balloon)) trayIcon.CloseBalloon(); });

    /// <summary>Whether <paramref name="balloon"/> is the custom balloon the tray icon has on screen now.</summary>
    private static bool IsShowing(TaskbarIcon trayIcon, FrameworkElement balloon) =>
        ReferenceEquals(trayIcon.CustomBalloon?.Child, balloon);

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        ThemeManager.ThemeChanged -= OnThemeChanged;
        _mainWindow.StateChanged -= MainWindow_StateChanged;
        _pause.Changed -= OnNotificationPauseChanged;
        _pauseExpiryTimer?.Dispose();
        _pauseExpiryTimer = null;

        if (_trayIcon != null)
        {
            _trayIcon.Visibility = Visibility.Collapsed;
            _trayIcon.Dispose();
            _trayIcon = null;
        }

        _disposed = true;
    }

    private void OnThemeChanged(string _)
    {
        _mainWindow.Dispatcher.InvokeAsync(ApplyTheme);
    }
}
