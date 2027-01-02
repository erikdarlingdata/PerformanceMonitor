// #4735 item 2: the common pgBadger prefix ('%t [%p]: user=%u,db=%d,app=%a,client=%h ') carries the user and the
// database as user= and db= fields. The stderr prefix parser used to read them only from user@db, so every error
// row under this prefix had a null user and database.
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

public sealed class PgLogEntryAssemblerPgBadgerPrefixTests
{
    private static PgLogEntry Only(string line)
    {
        var entries = PgLogEntryAssembler.Assemble(line + "\n");
        return Assert.Single(entries);
    }

    [Fact]
    public void APgBadgerPrefixYieldsTheUserAndTheDatabase()
    {
        var entry = Only("2026-09-29 10:15:00 UTC [4506]: user=app_rw,db=orders,app=psql,client=10.0.0.5 ERROR:  relation \"nope\" does not exist");

        Assert.Equal("app_rw", entry.UserName);
        Assert.Equal("orders", entry.DatabaseName);
    }

    [Fact]
    public void TheFieldsAreFoundAnywhereInThePrefixAndStopAtACommaOrWhitespace()
    {
        var entry = Only("2026-09-29 10:15:00 UTC [4506]: [3-1] app=psql db=orders user=app_rw client=10.0.0.5 ERROR:  boom");

        Assert.Equal("app_rw", entry.UserName);
        Assert.Equal("orders", entry.DatabaseName);
    }

    [Fact]
    public void AnEmptyValueStaysNull()
    {
        /* A background process renders %u and %d as nothing under this prefix. */
        var background = Only("2026-09-29 10:15:00 UTC [88]: user=,db=,app=,client= ERROR:  boom");
        Assert.Null(background.UserName);
        Assert.Null(background.DatabaseName);

        /* Each field stands alone: an empty database does not blank a user that is there. */
        var half = Only("2026-09-29 10:15:00 UTC [88]: user=app_rw,db=,app=psql ERROR:  boom");
        Assert.Equal("app_rw", half.UserName);
        Assert.Null(half.DatabaseName);
    }

    [Fact]
    public void TheUserAtDatabaseFormIsUnchanged()
    {
        var entry = Only("2026-09-29 10:15:00 UTC app_rw@orders [4506] ERROR:  boom");

        Assert.Equal("app_rw", entry.UserName);
        Assert.Equal("orders", entry.DatabaseName);
    }

    [Fact]
    public void AWordThatMerelyEndsInUserIsNotTheUserField()
    {
        var entry = Only("2026-09-29 10:15:00 UTC [4506]: superuser=yes,db=orders ERROR:  boom");

        Assert.Null(entry.UserName);
        Assert.Equal("orders", entry.DatabaseName);
    }

    [Fact]
    public void AFiveDigitSessionLineNumberIsNotTheSqlState()
    {
        const string start = "2026-09-29 10:15:00 UTC [4506]: [12345-1] ";
        Assert.Null(Only(start + "user=app_rw,db=orders ERROR:  boom").SqlState);
        Assert.Equal("42P01", Only(start + "42P01 user=app_rw,db=orders ERROR:  boom").SqlState);
        Assert.Equal("57014", Only(start + "57014 user=app_rw,db=orders ERROR:  boom").SqlState);
    }

    [Fact]
    public void AKnownPrefixDecidesWhetherThereIsASqlStateToRead()
    {
        const string line = "2026-09-29 10:15:00 UTC [4506] 53200 app_rw@orders ERROR:  boom\n";
        Assert.Null(Assert.Single(PgLogEntryAssembler.Assemble(line, true, "%t [%p] %l %u@%d ", out _)).SqlState);
        Assert.Null(Assert.Single(PgLogEntryAssembler.Assemble(line, true, "%t [%p] %l%%e %u@%d ", out _)).SqlState);
        Assert.Equal("53200", Assert.Single(PgLogEntryAssembler.Assemble(line, true, "%t [%p] %e %u@%d ", out _)).SqlState);
        Assert.Equal("53200", Assert.Single(PgLogEntryAssembler.Assemble(line, true, "%t [%p] %-5e %u@%d ", out _)).SqlState);
    }

    [Fact]
    public void TheFieldsWinOverAnApplicationNameShapedLikeUserAtDatabase()
    {
        var entry = Only("2026-09-29 10:15:00 UTC [4506]: user=app_rw,db=orders,app=jobs@nightly,client=10.0.0.5 ERROR:  boom");
        Assert.Equal(("app_rw", "orders"), (entry.UserName, entry.DatabaseName));

        /* Empty fields are still fields: a background process has no user, whatever its name looks like. */
        var background = Only("2026-09-29 10:15:00 UTC [88]: user=,db=,app=jobs@nightly,client= ERROR:  boom");
        Assert.Null(background.UserName);
        Assert.Null(background.DatabaseName);
    }

    [Fact]
    public void AUserAtDatabasePairInsideTheUserFieldIsStillSplit()
    {
        var entry = Only("2026-09-29 10:15:00 UTC [4506]: user=app_rw@orders ERROR:  boom");
        Assert.Equal(("app_rw", "orders"), (entry.UserName, entry.DatabaseName));

        var mail = Only("2026-09-29 10:15:00 UTC [4506]: user=me@example.com,db=orders ERROR:  boom");
        Assert.Equal(("me@example.com", "orders"), (mail.UserName, mail.DatabaseName));

        /* A replication connection renders no database. */
        var replication = Only("2026-09-29 10:15:00 UTC [4506]: user=me@example.com,db= ERROR:  boom");
        Assert.Equal("me@example.com", replication.UserName);
        Assert.Null(replication.DatabaseName);
    }

    [Theory]
    [InlineData("user=app_rw@orders:", "app_rw", "orders")]
    [InlineData("[user=app_rw@orders]", "app_rw", "orders")]
    [InlineData("user=app_rw@orders", "app_rw", "orders")]
    [InlineData("user=app_rw,db=orders", "app_rw", "orders")]
    [InlineData("user=me@example.com:,db=orders", "me@example.com:", "orders")]
    [InlineData("user=app_rw@sales+eu", "app_rw@sales+eu", null)]
    [InlineData("user=app_rw@sales/eu", "app_rw@sales/eu", null)]
    [InlineData("user=app_rw@sales:eu:", "app_rw@sales:eu:", null)]
    public void APairInTheUserField_EndsAtTheDelimiterThePrefixPutsAfterIt(string prefix, string user, string? database)
    {
        var entry = Only($"2026-09-29 10:15:00 UTC [4506]: {prefix} ERROR:  boom");

        Assert.Equal((user, database), (entry.UserName, entry.DatabaseName));
    }
}
