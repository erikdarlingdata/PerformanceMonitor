/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Reflection;
using System.Windows;
using System.Windows.Markup;
using System.Windows.Media;
using System.Windows.Threading;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// Manages the application color theme (Dark, Light, CoolBreeze) by swapping the merged resource dictionary at runtime,
    /// and applies the operator's per-theme color overrides from <c>theme-overrides.json</c> (#3577).
    ///
    /// <para>A theme with no overrides loads the compiled dictionary at <c>pack://application:,,,/Themes/{Theme}Theme.xaml</c>.
    /// A theme with overrides is regenerated: the embedded XAML text has its <c>&lt;Color&gt;</c> declarations rewritten by
    /// <see cref="ThemeXamlRewriter"/> and is parsed with <see cref="XamlReader"/>. Either way one dictionary sits in
    /// <c>Application.Current.Resources.MergedDictionaries</c>.</para>
    ///
    /// <para>Nothing here takes the app down. The file is read before the first window exists, and a missing or unreadable file,
    /// unknown key, bad value or unparseable theme text is reported through <see cref="LogWarning"/> and that Apply falls back
    /// to the compiled dictionary.</para>
    ///
    /// <para>Opt-in per app: an app that never sets <see cref="OverridesFilePath"/> (the deprecated Dashboard, the tests) gets the
    /// compiled dictionary, no file and no watcher.</para>
    /// </summary>
    public static class ThemeManager
    {
        /// <summary>The currently active theme name ("Dark", "Light" or "CoolBreeze").</summary>
        public static string CurrentTheme { get; private set; } = "Dark";

        /// <summary>Returns true when the active theme uses a light background (Light or CoolBreeze).</summary>
        public static bool HasLightBackground => CurrentTheme != "Dark";

        /// <summary>Fired after the theme dictionary has been swapped — on every Apply, including a re-apply
        /// with new color overrides, so a listener that caches theme-derived values recomputes them.</summary>
        public static event Action<string>? ThemeChanged;

        /* ---------------------------------------------------------------------------------------------
           #3577 arm B: per-user color overrides.
           --------------------------------------------------------------------------------------------- */

        /// <summary>
        /// The per-user overrides file (<c>theme-overrides.json</c>), set by each app at startup before its first
        /// <see cref="Apply"/>, under its own settings directory. Null leaves the feature off.
        /// </summary>
        public static string? OverridesFilePath { get; set; }

        /// <summary>Where the loader reports a problem with the file or a theme text. Null discards.</summary>
        public static Action<string>? LogWarning { get; set; }

        /// <summary>Where the loader notes what it did (a regeneration and its cost, a reload from disk). Null discards.</summary>
        public static Action<string>? LogInfo { get; set; }

        /// <summary>
        /// The source of a theme's XAML text by theme name, the input to a regeneration. Defaults to the copy embedded in the
        /// running app's assembly. Replaceable so tests can supply a file or string.
        ///
        /// <para>Swapping the provider empties <see cref="StockPalette"/>'s cache, which is keyed by theme name and holds the
        /// palette read through the previous provider (#3606).</para>
        /// </summary>
        public static Func<string, string?> ThemeXamlTextProvider
        {
            get => s_themeXamlTextProvider;
            set
            {
                s_themeXamlTextProvider = value;
                s_stockPalettes.Clear();
            }
        }

        private static Func<string, string?> s_themeXamlTextProvider = DefaultThemeXamlText;

        /// <summary>The overrides currently loaded from <see cref="OverridesFilePath"/> — what the last Apply used.</summary>
        public static ThemeColorOverrideSet Overrides { get; private set; } = ThemeColorOverrideSet.Empty;

        /// <summary>
        /// How the watcher re-reads the file after an outside edit. Replaceable so a test can make the read fail like a real
        /// disk (<see cref="UnauthorizedAccessException"/>, <see cref="IOException"/>) and prove it logs and does not crash.
        /// </summary>
        public static Func<string, string> OverridesFileReader { get; set; } = File.ReadAllText;

        /// <summary>
        /// How many consecutive <see cref="IOException"/>s the watcher treats as "the editor is still writing" before it
        /// gives up. Each retry is another debounce interval.
        /// </summary>
        public const int MaxReloadRetries = 5;

        private static bool s_overridesLoaded;
        private static FileSystemWatcher? s_watcher;
        private static DispatcherTimer? s_reloadDebounce;
        private static int s_reloadRetries;
        private static readonly Dictionary<string, IReadOnlyDictionary<string, Color>> s_stockPalettes =
            new(StringComparer.Ordinal);

        /// <summary>
        /// Applies the specified theme by replacing the top-level merged resource dictionary.
        /// All DynamicResource bindings in XAML update automatically.
        /// </summary>
        public static void Apply(string theme)
        {
            CurrentTheme = theme;

            var dictionary = BuildDictionary(theme);

            /* #8221: the tabs that got their style from their control, read before the swap and handed the control's new style after it. */
            var tabItems = TabItemStyleRefresh.Capture();

            var dictionaries = Application.Current.Resources.MergedDictionaries;
            dictionaries.Clear();
            dictionaries.Add(dictionary);
            /* #8144: after the color theme, so a theme switch (which clears the list above) keeps the shared text styles. */
            dictionaries.Add(new ResourceDictionary { Source = SharedStylesUri });

            TabItemStyleRefresh.Reapply(tabItems);

            ThemeChanged?.Invoke(theme);
        }

        /// <summary>
        /// Re-reads <see cref="OverridesFilePath"/> and re-applies the current theme. What the Settings
        /// window calls after it writes the file, and what the watcher calls after someone else does.
        /// </summary>
        public static void ReloadOverridesAndApply()
        {
            LoadOverrides();
            Apply(CurrentTheme);
        }

        /// <summary>
        /// Writes <paramref name="colors"/> as <paramref name="theme"/>'s block of the overrides file and re-applies. An empty
        /// set removes the block (Reset to default). False when nothing reached disk (reported through
        /// <see cref="LogWarning"/>), in which case nothing was re-applied.
        /// </summary>
        public static bool SaveOverridesAndApply(string theme, IReadOnlyDictionary<string, Color> colors)
        {
            if (OverridesFilePath is null)
            {
                LogWarning?.Invoke("No overrides file is configured for this app, so the colors were not saved.");
                return false;
            }

            var written = ThemeColorOverrides.SaveTheme(OverridesFilePath, theme, colors, LogWarning);
            if (written is null)
            {
                return false;
            }

            ReloadOverridesAndApply();
            return true;
        }

        /// <summary>
        /// Makes sure the overrides file exists for "Open file", writing a skeleton with an empty block for
        /// <paramref name="theme"/> if not. Returns the path, or null when the feature is off or the file could not be created.
        /// </summary>
        public static string? EnsureOverridesFileExists(string theme)
        {
            if (OverridesFilePath is null)
            {
                return null;
            }

            if (File.Exists(OverridesFilePath))
            {
                return OverridesFilePath;
            }

            try
            {
                var directory = Path.GetDirectoryName(OverridesFilePath);
                if (!string.IsNullOrEmpty(directory))
                {
                    Directory.CreateDirectory(directory);
                }

                /* An empty block for the current theme rather than a bare {} — it shows the shape (theme
                   name, then color keys) to someone opening the file cold, and an empty block applies
                   nothing. The README lists the keys; JSON has no comments to list them here. */
                File.WriteAllText(OverridesFilePath, "{\n  \"" + theme + "\": {\n  }\n}\n");
                LoadOverrides();
                return OverridesFilePath;
            }
            catch (Exception ex)
            {
                LogWarning?.Invoke($"'{OverridesFilePath}' could not be created ({ex.GetType().Name}: {ex.Message}).");
                return null;
            }
        }

        /// <summary>
        /// The theme's stock palette: the twelve exposed colors as the theme file declares them, before any override. Read from
        /// the embedded text, falling back to the compiled dictionary when the text is unavailable.
        /// </summary>
        public static IReadOnlyDictionary<string, Color> StockPalette(string theme)
        {
            var name = NormalizeThemeName(theme);
            if (s_stockPalettes.TryGetValue(name, out var cached))
            {
                return cached;
            }

            var palette = new Dictionary<string, Color>(StringComparer.Ordinal);
            var text = TryGetThemeXamlText(name);
            if (text is not null)
            {
                foreach (var (key, hex) in ThemeXamlRewriter.DeclaredColors(text))
                {
                    if (ThemeColorOverrides.IsExposed(key) && ThemeColorOverrides.TryParseHex(hex, out var color))
                    {
                        palette[key] = color;
                    }
                }
            }

            if (palette.Count < ThemeColorOverrides.ExposedKeys.Count)
            {
                try
                {
                    var compiled = new ResourceDictionary { Source = ThemeUriProvider(name) };
                    foreach (var key in ThemeColorOverrides.ExposedKeys)
                    {
                        if (!palette.ContainsKey(key) && compiled[key] is Color color)
                        {
                            palette[key] = color;
                        }
                    }
                }
                catch (Exception ex)
                {
                    LogWarning?.Invoke($"The {name} theme's stock palette could not be read ({ex.GetType().Name}: {ex.Message}).");
                }
            }

            s_stockPalettes[name] = palette;
            return palette;
        }

        /// <summary>
        /// Watches <see cref="OverridesFilePath"/> and re-applies the current theme when the file is edited outside the app.
        /// Debounced, because an editor's save is several filesystem events. A write that produces the text already loaded
        /// (our own save) is recognised by content and ignored. Call once, from the UI thread, after the first Apply.
        /// </summary>
        public static void WatchOverridesFile()
        {
            if (OverridesFilePath is null || s_watcher is not null)
            {
                return;
            }

            try
            {
                var directory = Path.GetDirectoryName(OverridesFilePath);
                if (string.IsNullOrEmpty(directory))
                {
                    return;
                }

                Directory.CreateDirectory(directory);

                var dispatcher = Application.Current?.Dispatcher ?? Dispatcher.CurrentDispatcher;
                var watcher = new FileSystemWatcher(directory, Path.GetFileName(OverridesFilePath))
                {
                    NotifyFilter = NotifyFilters.LastWrite | NotifyFilters.Size | NotifyFilters.FileName | NotifyFilters.CreationTime,
                };

                FileSystemEventHandler onChange = (_, _) => dispatcher.BeginInvoke(ScheduleReloadFromDisk);
                watcher.Changed += onChange;
                watcher.Created += onChange;
                watcher.Deleted += onChange;
                watcher.Renamed += (_, _) => dispatcher.BeginInvoke(ScheduleReloadFromDisk);
                watcher.EnableRaisingEvents = true;
                s_watcher = watcher;
            }
            catch (Exception ex)
            {
                /* A watcher is a convenience. Without it the file still applies on the next Apply or
                   restart, so a failure to start one is a log line and nothing else. */
                LogWarning?.Invoke($"'{OverridesFilePath}' will not be watched for outside edits ({ex.GetType().Name}: {ex.Message}); " +
                                   "changes made in an editor apply on the next Apply or restart.");
            }
        }

        /// <summary>
        /// The dictionary for <paramref name="theme"/> with the current overrides applied: the compiled one when there are none
        /// or regeneration is not possible, otherwise the regenerated one. Public so tests can build one without
        /// <c>Application.Current</c>.
        /// </summary>
        public static ResourceDictionary BuildDictionary(string theme)
        {
            EnsureOverridesLoaded();

            var name = NormalizeThemeName(theme);
            var overrides = Overrides.For(name);
            if (overrides.Count == 0)
            {
                return new ResourceDictionary { Source = ThemeUriProvider(name) };
            }

            var regenerated = TryBuildRegenerated(name, overrides);
            return regenerated ?? new ResourceDictionary { Source = ThemeUriProvider(name) };
        }

        /// <summary>
        /// The regeneration: theme text, rewritten text, parsed dictionary. Null, with the reason reported, when a step cannot
        /// complete, and the caller falls back to the compiled dictionary. Separate from <see cref="BuildDictionary"/> so a test
        /// can drive it with its own text.
        /// </summary>
        public static ResourceDictionary? TryBuildRegenerated(string theme, IReadOnlyDictionary<string, Color> overrides)
        {
            ArgumentNullException.ThrowIfNull(overrides);

            var text = TryGetThemeXamlText(theme);
            if (text is null)
            {
                LogWarning?.Invoke($"The {theme} theme's XAML text is not embedded in this app, so its {overrides.Count} color " +
                                   "override(s) cannot be applied; the stock theme is used.");
                return null;
            }

            return TryParseRegenerated(theme, text, overrides);
        }

        /// <summary>
        /// The last two steps of the regeneration over caller-supplied text (the tests hand it the theme
        /// files from the source tree). Never throws.
        /// </summary>
        public static ResourceDictionary? TryParseRegenerated(string theme, string themeXaml, IReadOnlyDictionary<string, Color> overrides)
        {
            ArgumentNullException.ThrowIfNull(themeXaml);
            ArgumentNullException.ThrowIfNull(overrides);

            var stopwatch = Stopwatch.StartNew();
            var rewritten = ThemeXamlRewriter.Rewrite(themeXaml, overrides, LogWarning);

            try
            {
                if (XamlReader.Parse(rewritten) is ResourceDictionary dictionary)
                {
                    LogInfo?.Invoke($"{theme} theme regenerated with {overrides.Count} color override(s) in {stopwatch.ElapsedMilliseconds} ms.");
                    return dictionary;
                }

                LogWarning?.Invoke($"The {theme} theme's XAML text did not parse to a ResourceDictionary, so its color overrides " +
                                   "cannot be applied; the stock theme is used.");
                return null;
            }
            catch (Exception ex)
            {
                /* XamlParseException carries a line and position; the message includes them. Everything
                   else (a type that failed to load, a bad value that got past the rewriter) is worth the
                   same sentence: the overrides did not apply, the stock theme did, and here is why. */
                LogWarning?.Invoke($"The {theme} theme could not be regenerated with its color overrides ({ex.GetType().Name}: " +
                                   $"{ex.Message}); the stock theme is used.");
                return null;
            }
        }

        /// <summary>
        /// #8144: the text styles both apps share. It lives in this assembly, so one URI serves Lite and the Viewer.
        /// <see cref="Apply"/> merges it after the color theme.
        /// <para>Built on each read, not in a static initializer: a <c>pack://</c> URI parses only after an <c>Application</c>
        /// registers the pack scheme, and a first touch of this type through a plain member such as
        /// <see cref="OverridesFilePath"/> would throw <see cref="UriFormatException"/> and fail the type (#8170).</para>
        /// </summary>
        public static Uri SharedStylesUri => new("pack://application:,,,/PerformanceMonitor.Ui;component/Themes/SharedStyles.xaml");

        /// <summary>
        /// Where a theme's compiled dictionary is loaded from. The running app's own <c>Themes/</c> folder, which a test host does not
        /// have: a test points it at the app assembly's pack URI to drive <see cref="Apply"/> end to end, then puts <see cref="ThemeUri"/> back.
        /// </summary>
        public static Func<string, Uri> ThemeUriProvider { get; set; } = ThemeUri;

        /// <summary>The compiled dictionary's pack URI for a theme — the pre-#3577 load path.</summary>
        public static Uri ThemeUri(string theme) => theme switch
        {
            "Light"      => new Uri("pack://application:,,,/Themes/LightTheme.xaml"),
            "CoolBreeze" => new Uri("pack://application:,,,/Themes/CoolBreezeTheme.xaml"),
            _            => new Uri("pack://application:,,,/Themes/DarkTheme.xaml")
        };

        /// <summary>
        /// The manifest resource name each app embeds its theme text under
        /// (<c>&lt;EmbeddedResource Include="Themes\*.xaml" LogicalName="Themes/%(Filename).xaml"/&gt;</c>).
        /// </summary>
        public static string ThemeTextResourceName(string theme) => "Themes/" + NormalizeThemeName(theme) + "Theme.xaml";

        /// <summary>The three names the file and the combos use; anything else is Dark, as <see cref="ThemeUri"/> has always treated it.</summary>
        private static string NormalizeThemeName(string theme) =>
            theme is "Light" or "CoolBreeze" ? theme : "Dark";

        private static void EnsureOverridesLoaded()
        {
            if (!s_overridesLoaded)
            {
                LoadOverrides();
            }
        }

        /// <summary>Re-reads the file into <see cref="Overrides"/> without applying. Internal for the reload tests.</summary>
        internal static void LoadOverrides()
        {
            s_overridesLoaded = true;
            Overrides = OverridesFilePath is null
                ? ThemeColorOverrideSet.Empty
                : ThemeColorOverrides.Load(OverridesFilePath, LogWarning);
        }

        private static string? TryGetThemeXamlText(string theme)
        {
            try
            {
                return ThemeXamlTextProvider(theme);
            }
            catch (Exception ex)
            {
                LogWarning?.Invoke($"The {theme} theme's XAML text could not be read ({ex.GetType().Name}: {ex.Message}).");
                return null;
            }
        }

        private static string? DefaultThemeXamlText(string theme)
        {
            var assembly = Application.Current?.GetType().Assembly ?? Assembly.GetEntryAssembly();
            using var stream = assembly?.GetManifestResourceStream(ThemeTextResourceName(theme));
            if (stream is null)
            {
                return null;
            }

            using var reader = new StreamReader(stream);
            return reader.ReadToEnd();
        }

        private static void ScheduleReloadFromDisk()
        {
            if (s_reloadDebounce is null)
            {
                s_reloadDebounce = new DispatcherTimer { Interval = TimeSpan.FromMilliseconds(400) };
                s_reloadDebounce.Tick += (_, _) =>
                {
                    s_reloadDebounce.Stop();

                    /* The last line of defence. A Tick handler runs on the dispatcher with no caller of ours
                       above it, so anything that escapes here is an unhandled exception on the UI thread —
                       an app crash over a file watcher, which the class header promises cannot happen.
                       ReloadFromDiskIfChanged catches its own read failures; this catch is for whatever
                       nobody anticipated in the rest of the path (the fingerprint compare, the re-apply). */
                    try
                    {
                        ReloadFromDiskIfChanged();
                    }
                    catch (Exception ex)
                    {
                        LogWarning?.Invoke($"'{OverridesFilePath}' changed on disk but the {CurrentTheme} theme could not be re-applied " +
                                           $"({ex.GetType().Name}: {ex.Message}); the theme stays as it was.");
                    }
                };
            }

            s_reloadDebounce.Stop();
            s_reloadDebounce.Start();
        }

        /// <summary>What one pass of the watcher's reload did. Returned so a test can see it; the app ignores it.</summary>
        internal enum ReloadOutcome
        {
            /// <summary>No file is configured.</summary>
            NothingToDo,

            /// <summary>The read failed with an <see cref="IOException"/> and another attempt is scheduled.</summary>
            Retrying,

            /// <summary>The read failed and will not be retried; a warning was logged and the theme is unchanged.</summary>
            Failed,

            /// <summary>The file's text is what is already loaded (our own write, or an edit that changed nothing).</summary>
            Unchanged,

            /// <summary>The file changed; the overrides were reloaded and the theme re-applied.</summary>
            Reapplied,
        }

        /// <summary>
        /// Where a theme's compiled dictionary is loaded from. A test host has no <c>Themes/</c> folder, so a test points this at
        /// the app assembly's pack URI to drive <see cref="Apply"/>, then restores <see cref="ThemeUri"/>.
        /// </summary>
        internal static ReloadOutcome ReloadFromDiskIfChanged()
        {
            if (OverridesFilePath is null)
            {
                return ReloadOutcome.NothingToDo;
            }

            string? text = null;
            if (File.Exists(OverridesFilePath))
            {
                try
                {
                    text = OverridesFileReader(OverridesFilePath);
                }
                catch (IOException) when (s_reloadRetries < MaxReloadRetries)
                {
                    /* Mid-write: the editor still holds the file. Try again shortly rather than reporting a
                       file that is about to be fine — but not forever; a file held open for seconds is a
                       different problem, and the next real change will retry anyway. */
                    s_reloadRetries++;
                    ScheduleReloadFromDisk();
                    return ReloadOutcome.Retrying;
                }
                catch (Exception ex)
                {
                    /* Retries exhausted, or a failure that is not a mid-write at all: an ACL that changed
                       under us, an AV scan or a sync client holding the file in a way that surfaces as
                       UnauthorizedAccessException rather than IOException. File.Exists said yes and the read
                       said no, and the read is the one that knows. The watcher is a convenience — the file
                       still applies on the next Apply or restart — so this is a log line and the theme stays
                       exactly as it was. Every other read this class makes catches the same way; the
                       narrower catch this used to be was the one path that could take the app down. */
                    s_reloadRetries = 0;
                    LogWarning?.Invoke($"'{OverridesFilePath}' changed on disk but could not be re-read ({ex.GetType().Name}: {ex.Message}); " +
                                       $"the {CurrentTheme} theme stays as it was. It applies on the next Apply or restart.");
                    return ReloadOutcome.Failed;
                }
            }

            s_reloadRetries = 0;
            if (string.Equals(text, Overrides.SourceText, StringComparison.Ordinal))
            {
                return ReloadOutcome.Unchanged; // our own write, or an edit that changed nothing
            }

            LogInfo?.Invoke($"'{OverridesFilePath}' changed on disk; re-applying the {CurrentTheme} theme.");
            ReloadOverridesAndApply();
            return ReloadOutcome.Reapplied;
        }
    }
}
