/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// Shared WPF <see cref="MessageBox"/>-based <see cref="IHandoffPrompts"/>, parameterized by the app's display name.
    /// Runs early in <c>App.OnStartup</c>, before the main window exists, so the MessageBox is ownerless (an off-screen
    /// owner would mis-place it).
    /// </summary>
    public sealed class MessageBoxHandoffPrompts : IHandoffPrompts
    {
        private readonly string _appName;

        public MessageBoxHandoffPrompts(string appName) => _appName = appName;

        public bool ConfirmCloseAndContinue(string oldVersion, string newVersion) =>
            MessageBox.Show(
                $"A previous version ({oldVersion}) of {_appName} is still running.\n\n" +
                $"Close it and continue with version {newVersion}?",
                $"{_appName} — Update",
                MessageBoxButton.YesNo,
                MessageBoxImage.Question) == MessageBoxResult.Yes;

        public bool ConfirmRestartAsAdmin(string oldVersion) =>
            MessageBox.Show(
                $"A previous version ({oldVersion}) of {_appName} is running with administrator " +
                "privileges and can't be closed automatically.\n\n" +
                "Restart as administrator to continue the update?",
                $"{_appName} — Update",
                MessageBoxButton.YesNo,
                MessageBoxImage.Warning) == MessageBoxResult.Yes;

        /// <summary>
        /// #9197: the dialog for a start that failed because the single-instance mutex could not be created or opened
        /// and no other instance is running.
        /// </summary>
        public static void ShowStartFailed(string appName, string reason) =>
            MessageBox.Show(
                $"{appName} could not start: {reason}.\n\n" +
                "No other copy is running. Check that this account may create named objects, then start it again.",
                $"{appName} — Start failed",
                MessageBoxButton.OK,
                MessageBoxImage.Error);

        public void ShowStillStarting(string oldVersion) =>
            MessageBox.Show(
                $"A previous version ({oldVersion}) of {_appName} is still starting, so it can't be closed yet.\n\n" +
                "Wait for it to finish starting, then open this version again. If it does not finish, close it first.",
                $"{_appName} — Update",
                MessageBoxButton.OK,
                MessageBoxImage.Information);

        public void ShowMustCloseElevatedManually(string oldVersion) =>
            MessageBox.Show(
                $"A previous version ({oldVersion}) of {_appName} is running with administrator " +
                "privileges and can't be closed automatically.\n\n" +
                $"Close it from its system tray icon, then reopen {_appName}.",
                $"{_appName} — Update",
                MessageBoxButton.OK,
                MessageBoxImage.Warning);
    }
}
