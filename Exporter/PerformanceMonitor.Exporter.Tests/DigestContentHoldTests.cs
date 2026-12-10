using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// The procedure_plan walk visits keys sorted by object, so one digest can sit at keys far apart. These pin when its fetched
/// content is kept (until the last key with that digest) and when it is dropped.
/// </summary>
public class DigestContentHoldTests
{
    private static readonly IReadOnlyList<string> NoHashes = [];

    [Fact]
    public void A_digest_shared_by_several_keys_is_held_until_its_last_key_is_walked()
    {
        // Keys 0..5 by object: digest "shared" is at 0, 3 and 5, with other digests between.
        var hold = new DigestContentHold(["shared", "a", "b", "shared", "c", "shared"]);
        hold.Hold("shared", "<plan/>", NoHashes);

        for (var idx = 0; idx <= 4; idx++)
        {
            hold.Release(idx == 3 ? "shared" : "other", idx);
            Assert.True(hold.TryGet("shared", out var held), $"released too early after key {idx}");
            Assert.Equal("<plan/>", held.Content);
        }

        hold.Release("shared", 5);
        Assert.False(hold.TryGet("shared", out _));
        Assert.Equal(0, hold.Count);
    }

    [Fact]
    public void A_digest_with_one_key_is_released_right_after_that_key()
    {
        var hold = new DigestContentHold(["a", "b", "c"]);
        hold.Hold("a", "<a/>", NoHashes);
        hold.Hold("b", "<b/>", NoHashes);

        hold.Release("a", 0);

        Assert.False(hold.TryGet("a", out _));
        Assert.True(hold.TryGet("b", out _));
        Assert.Equal(1, hold.Count);
    }

    [Fact]
    public void Releasing_a_digest_that_was_never_held_is_harmless()
    {
        var hold = new DigestContentHold(["a"]);

        hold.Release("a", 0);
        hold.Release("unknown", 0);

        Assert.Equal(0, hold.Count);
    }

    [Fact]
    public void Content_held_for_a_shared_digest_is_there_for_every_key_that_starts_a_group_and_gone_after_the_last()
    {
        // Three servers each have the same procedure and the same plan digest; the keys are sorted by server, so the digest is at 0, 1, 2.
        // Content held once is readable at every key and released only after the last one. Whether the walk fetches a shared digest once is
        // not tested here: that is the batch loop in ProcedurePlanExporter, which this class does not run.
        string[] digests = ["same", "same", "same"];
        var hold = new DigestContentHold(digests);

        hold.Hold("same", "<plan/>", NoHashes);

        var groupsWithContent = 0;
        for (var idx = 0; idx < digests.Length; idx++)
        {
            if (hold.TryGet(digests[idx], out _))
            {
                groupsWithContent++;
            }

            hold.Release(digests[idx], idx);
        }

        Assert.Equal(3, groupsWithContent);
        Assert.Equal(0, hold.Count);
    }
}
