/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;
using System.Windows.Controls;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// #8222, #10487: makes the themed keyboard focus cue (each theme's <see cref="ResourceKey"/> style, a 1 px accent outline) the
    /// default FocusVisualStyle of every control, so charts, combo boxes, buttons and check boxes draw it instead of the stock dotted box.
    /// WPF shows a focus visual only when focus arrived by keyboard, so a mouse click shows nothing and Tab still shows the cue. Lite and
    /// the Viewer each call <see cref="Install"/> once at startup, after the first theme Apply. A type's metadata can be overridden once
    /// per process, so the first call that finds the style wins and later calls do nothing. The brush inside the style is a
    /// DynamicResource, so the one instance follows a theme switch.
    /// </summary>
    public static class KeyboardFocusCue
    {
        /// <summary>The theme resource key of the focus cue style. Every theme of both apps defines it.</summary>
        public const string ResourceKey = "KeyboardFocusVisualStyle";

        private static bool s_installed;

        /// <summary>Installs the cue found in <paramref name="app"/>'s resources. Does nothing when it is installed already or the
        /// resources hold no such style.</summary>
        public static void Install(Application? app)
        {
            if (s_installed || app?.TryFindResource(ResourceKey) is not Style cue)
            {
                return;
            }

            FrameworkElement.FocusVisualStyleProperty.OverrideMetadata(typeof(Control), new FrameworkPropertyMetadata(cue));
            s_installed = true;
        }
    }
}
