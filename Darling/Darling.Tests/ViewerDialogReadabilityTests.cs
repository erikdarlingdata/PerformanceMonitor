using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Documents;
using System.Windows.Media;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13728: the Viewer's dialogs at their own size: no box runs off the edge, no line lies on another, links can be read.</summary>
[Collection("application-theme")]
public sealed class ViewerDialogReadabilityTests
{
    private const string NoStore = "Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x";

    [Fact]
    public void EveryBoxOfAPostgresServersEditForm_StandsInsideTheDialog() => InDialog(
        (servers, profiles) => new AddServerDialog(new ViewerDataService(NoStore), servers, profiles, new MonitoredServerRow
        {
            ServerId = 7,
            Name = "Edited",
            Host = "edited-host",
            Engine = MonitoredServerRow.EnginePostgres,
            Auth = ServerStoreCredential.Sql,
            Username = "monitor",
            AwsRoleArn = "arn:aws:iam::123456789012:role/monitor",
            AwsExternalIdSet = true,
        }, isFavorite: false),
        dialog =>
        {
            Assert.True(dialog.PatroniUrlsBox.IsVisible && dialog.AwsRoleBox.IsVisible && dialog.AwsClearExternalIdBox.IsVisible);
            AssertBoxesInside(dialog);
        });

    [Theory]
    [InlineData(980)]
    [InlineData(780)]
    public void EveryBoxOfManageQueryTags_StandsInsideTheWindow(double width) => InDialog(
        (_, _) => new ManageQueryTagsWindow(new ViewerDataService(NoStore), []) { Width = width },
        window =>
        {
            Assert.True(window.QueryIdBox.IsVisible);
            AssertBoxesInside(window);
        });

    [Fact]
    public void NoTwoLinesOfAddMultipleServers_LieOnEachOther() => InDialog(
        (servers, profiles) => new AddMultipleServersDialog(new ViewerDataService(NoStore), servers, profiles),
        dialog =>
        {
            var content = (FrameworkElement)dialog.Content;
            var lines = ClippedTextProbe.Descendants(content).OfType<TextBlock>()
                .Where(t => t.IsVisible && t.Text.Length > 0)
                .Select(t => (t.Text, Bounds: Shrunk(t.TransformToAncestor(content).TransformBounds(new Rect(t.RenderSize))))).ToList();
            Assert.Contains(lines, l => l.Text == "Servers");
            var overlaps = lines.SelectMany((a, i) => lines.Skip(i + 1).Where(b => a.Bounds.IntersectsWith(b.Bounds)).Select(b => $"'{a.Text}' and '{b.Text}'"));
            Assert.Empty(overlaps);
        });

    [Theory]
    [InlineData("DarkTheme")]
    [InlineData("LightTheme")]
    [InlineData("CoolBreezeTheme")]
    public void TheLinksInAbout_CanBeReadOnTheThemesBackground(string theme) => InDialog((_, _) => new AboutWindow(), window =>
    {
        var background = ((SolidColorBrush)window.Background).Color;
        var links = Links(window).ToList();
        Assert.NotEmpty(links);
        Assert.All(links, link =>
        {
            var ratio = WcagContrast.Ratio(((SolidColorBrush)link.Foreground).Color, background);
            Assert.True(ratio >= WcagContrast.TextMinimum, $"{theme}: a link has a contrast of {WcagContrast.Format(ratio)}");
        });
    }, theme);

    [Theory]
    [InlineData("DarkTheme")]
    [InlineData("LightTheme")]
    [InlineData("CoolBreezeTheme")]
    public void AServerTabsCloseMark_HasTheTabsOwnTextColor(string theme) => InDialog((_, _) =>
    {
        var tabs = new TabControl();
        foreach (var name in new[] { "Overview", "server" })
        {
            var close = new Button { Style = (Style)Application.Current.FindResource("TabCloseButton") };
            tabs.Items.Add(new TabItem { Header = new StackPanel { Orientation = Orientation.Horizontal, Children = { new TextBlock { Text = name }, close } } });
        }
        return new Window { Content = tabs, Width = 400, Height = 200 };
    }, window => Assert.All(((TabControl)window.Content).Items.OfType<TabItem>(), tab =>
        Assert.Equal(((SolidColorBrush)tab.Foreground).Color, ((SolidColorBrush)((StackPanel)tab.Header).Children.OfType<Button>().Single().Foreground).Color)), theme);

    [Fact]
    public void APostgresServersSignIn_IsNotCalledSqlServer()
    {
        static string Shown(string engine) => new ManagedServerListItem(
            new MonitoredServerRow { ServerId = 1, Host = "h", Name = "h", Engine = engine, Auth = ServerStoreCredential.Sql }, isFavorite: false).AuthenticationDisplay;

        Assert.Equal("SQL Server", Shown(MonitoredServerRow.EngineSqlServer));
        Assert.DoesNotContain("SQL Server", Shown(MonitoredServerRow.EnginePostgres));
    }

    /// <summary>A line's box holds a little air above and below its letters, so two boxes may touch.</summary>
    private static Rect Shrunk(Rect r) => new(r.X, r.Y + 1, r.Width, Math.Max(0, r.Height - 2));

    private static void AssertBoxesInside(Window window)
    {
        var content = (FrameworkElement)window.Content;
        var cut = ClippedTextProbe.Descendants(content).OfType<Control>()
            .Where(c => c.IsVisible && c is TextBox or PasswordBox or CheckBox or ComboBox or Button)
            .Where(c => c.TransformToAncestor(content).TransformBounds(new Rect(c.RenderSize)).Right > content.ActualWidth + 0.5)
            .Select(c => $"{c.GetType().Name} {c.Name}{(c as Button)?.Content}");
        Assert.Empty(cut);
    }

    private static IEnumerable<Hyperlink> Links(DependencyObject parent) =>
        LogicalTreeHelper.GetChildren(parent).OfType<DependencyObject>()
            .SelectMany(child => child is Hyperlink link ? [link] : Links(child));

    private static void InDialog<T>(Func<ViewerServerStore, ViewerProfileStore, T> create, Action<T> check, string theme = "DarkTheme")
        where T : Window => StaTestThread.Run(() =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var added = new List<ResourceDictionary>
        {
            new() { Source = new Uri($"pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/{theme}.xaml") },
            new() { Source = new Uri("pack://application:,,,/PerformanceMonitor.Ui;component/Themes/SharedStyles.xaml") },
        };
        added.ForEach(app.Resources.MergedDictionaries.Add);
        var dir = Directory.CreateTempSubdirectory("dialog-readability-").FullName;
        T? window = null;
        try
        {
            var secrets = new NoSecrets();
            var servers = new ViewerServerStore(Path.Combine(dir, "servers.json"), secrets);
            window = create(servers, new ViewerProfileStore(servers, Path.Combine(dir, "profiles.json"), secrets));
            StaTestThread.ShowOffScreen(window);
            ClippedTextProbe.Settle(window);
            check(window);
        }
        finally
        {
            window?.Close();
            added.ForEach(d => app.Resources.MergedDictionaries.Remove(d));
            try { Directory.Delete(dir, recursive: true); } catch (IOException) { /* best-effort */ }
        }
    });

    private sealed class NoSecrets : IViewerServerSecretStore
    {
        public void Save(string id, string username, string password) { }
        public (string Username, string Password)? Find(string id) => null;
        public void Delete(string id) { }
    }
}
