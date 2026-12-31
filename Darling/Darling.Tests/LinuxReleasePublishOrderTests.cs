using System;
using System.Linq;
using System.Text.RegularExpressions;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5804, #14302: a release publishes nothing before every blocking check has passed. darling-linux only packages.
/// darling-linux-publish needs both build jobs and their success before it fills the draft. The <c>:latest</c> image
/// moves only in release-public, which runs once a person has published the release.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class LinuxReleasePublishOrderTests
{
    private static readonly string[] PublishSteps =
    {
        "Upload linux artifact to the release",
        "Build and push container image (ghcr, versioned)",
        "Install cosign",
        "Sign container image (keyless, Sigstore)",
        "Attest every release file (GitHub provenance)",
    };

    private static string Yaml() => RepoFile.ReadRepoFileLf(".github", "workflows", "build.yml");

    private static string JobBlock(string yaml, string key)
    {
        var at = yaml.IndexOf($"\n  {key}:\n", StringComparison.Ordinal);
        Assert.True(at >= 0, $"build.yml has no job `{key}`");

        var rest = yaml[(at + 1)..];
        var next = Regex.Match(rest[(key.Length + 4)..], "\n  [A-Za-z0-9_-]+:\n");
        return next.Success ? "\n" + rest[..(key.Length + 4 + next.Index)] : "\n" + rest;
    }

    [Fact]
    public void TheLinuxBuildJob_PublishesNothing_AndHasOnlyReadAccess()
    {
        var job = JobBlock(Yaml(), "darling-linux");

        foreach (var step in PublishSteps)
        {
            Assert.DoesNotContain($"- name: {step}\n", job, StringComparison.Ordinal);
        }

        Assert.DoesNotContain("gh release upload", job, StringComparison.Ordinal);
        Assert.DoesNotContain("docker push", job, StringComparison.Ordinal);
        Assert.Contains("\n    permissions:\n      contents: read\n\n", job, StringComparison.Ordinal);
        Assert.Contains("name: darling-linux-release", job, StringComparison.Ordinal);
    }

    [Fact]
    public void TheLinuxPublishJob_WaitsForTheWindowsBuildAndTheLinuxBuild()
    {
        var job = JobBlock(Yaml(), "darling-linux-publish");

        Assert.Contains("\n    needs: [build, darling-linux]\n", job, StringComparison.Ordinal);
        Assert.Contains(
            "\n    if: ${{ !cancelled() && github.event_name == 'workflow_dispatch' && needs.build.result == 'success' "
            + "&& needs.darling-linux.result == 'success' }}\n",
            job,
            StringComparison.Ordinal);

        var at = PublishSteps.Select(step => job.IndexOf($"- name: {step}\n", StringComparison.Ordinal)).ToArray();
        Assert.All(at, index => Assert.True(index >= 0, "a Linux publish step is missing from darling-linux-publish"));
        Assert.Equal(at.OrderBy(index => index), at);

        var download = job.IndexOf("- name: Download the linux artifact\n", StringComparison.Ordinal);
        Assert.InRange(download, 0, at[0]);
    }

    [Fact]
    public void NoOtherJob_PublishesTheLinuxRelease()
    {
        var yaml = Yaml();
        var jobsAt = yaml.IndexOf("\njobs:\n", StringComparison.Ordinal);
        Assert.True(jobsAt >= 0, "build.yml has no jobs: block");
        var jobs = Regex.Matches(yaml[jobsAt..], "\n  ([a-z][a-z0-9-]*):\n").Select(m => m.Groups[1].Value).ToArray();
        Assert.Contains("darling-linux-publish", jobs);

        foreach (var key in jobs)
        {
            Assert.Equal(key == "release-public", JobBlock(yaml, key).Contains(":latest\"", StringComparison.Ordinal));
        }

        foreach (var key in jobs.Where(k => k != "darling-linux-publish"))
        {
            Assert.DoesNotContain("PerformanceMonitorDarling-linux-x64-*.tar.gz releases/SHA256SUMS-linux.txt", JobBlock(yaml, key), StringComparison.Ordinal);
            Assert.DoesNotContain("performancemonitor-darling\"\n", JobBlock(yaml, key), StringComparison.Ordinal);
        }
    }

    /// <summary>The build jobs run on a dispatch only, so a step that waits for the release event is skipped with no error.</summary>
    [Theory]
    [InlineData("build")]
    [InlineData("darling-linux")]
    public void ABuildJob_RunsOnADispatch_AndNoStepWaitsForTheReleaseEvent(string key)
    {
        var job = JobBlock(Yaml(), key);

        Assert.Contains("\n    if: github.event_name == 'workflow_dispatch'\n", job, StringComparison.Ordinal);
        Assert.DoesNotMatch(@"github\.event_name\s*[!=]=\s*'release'", job);
        Assert.DoesNotContain("github.event.release", job, StringComparison.Ordinal);
    }
}
