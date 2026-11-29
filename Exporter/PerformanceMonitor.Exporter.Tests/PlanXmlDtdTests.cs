using System.Diagnostics;
using System.Text;
using PerformanceMonitor.Exporter;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// A plan with a DOCTYPE used to be read with entity expansion on: a few hundred bytes of nested entity definitions
/// expand to millions of characters inside the parse. A showplan never has a DOCTYPE, so it is refused outright.
/// </summary>
public class PlanXmlDtdTests
{
    // Nine levels of ten-fold expansion: about a billion characters if it were expanded. Well under 1 KB of text.
    private static string BillionLaughs()
    {
        var sb = new StringBuilder("<?xml version=\"1.0\"?><!DOCTYPE lolz [<!ENTITY lol \"lol\">");
        for (var i = 2; i <= 9; i++)
        {
            sb.Append("<!ENTITY lol").Append(i).Append(" \"");
            for (var j = 0; j < 10; j++)
            {
                sb.Append("&lol").Append(i == 2 ? string.Empty : (i - 1).ToString()).Append(';');
            }

            sb.Append("\">");
        }

        sb.Append("]><ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><BatchSequence>&lol9;</BatchSequence></ShowPlanXML>");
        return sb.ToString();
    }

    [Fact]
    public void ShowPlanParser_refuses_a_document_with_a_DOCTYPE_quickly()
    {
        var sw = Stopwatch.StartNew();
        var plan = ShowPlanParser.Parse(BillionLaughs());
        sw.Stop();

        Assert.NotNull(plan.ParseError);
        Assert.Contains("DTD", plan.ParseError!, StringComparison.OrdinalIgnoreCase);
        Assert.Empty(plan.Batches);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"took {sw.Elapsed}");
    }

    [Fact]
    public void ExceedsDepthLimits_does_not_expand_entities_and_reports_false()
    {
        var sw = Stopwatch.StartNew();
        var exceeds = PlanFeatureExtractor.ExceedsDepthLimits(BillionLaughs());
        sw.Stop();

        Assert.False(exceeds);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(5), $"took {sw.Elapsed}");
    }

    [Fact]
    public void ShowPlanParser_still_reads_an_ordinary_plan_with_whitespace_between_elements()
    {
        const string xml = "<?xml version=\"1.0\"?>\n<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.1000.6\">\n  <BatchSequence>\n    <Batch />\n  </BatchSequence>\n</ShowPlanXML>";

        var plan = ShowPlanParser.Parse(xml);

        Assert.Null(plan.ParseError);
        Assert.NotNull(plan.BuildVersion);
    }
}

/// <summary>
/// A statement's text can hold control characters (SQL Server writes them as &amp;#x01;-style references). The shape hash
/// must cover every statement of such a plan, not only the ones before the first control character.
/// </summary>
public class PlanShapeHasherControlCharacterTests
{
    private static string Plan(string firstStatementText) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><BatchSequence><Batch><Statements>" +
        "<StmtSimple StatementText=\"" + firstStatementText + "\" QueryPlanHash=\"0xAAAAAAAAAAAAAAAA\" />" +
        "<StmtSimple StatementText=\"select 2\" QueryPlanHash=\"0xBBBBBBBBBBBBBBBB\" />" +
        "</Statements></Batch></BatchSequence></ShowPlanXML>";

    [Fact]
    public void Statements_after_a_control_character_in_an_earlier_statement_text_are_hashed()
    {
        var (shapeHash, statementHashes) = PlanShapeHasher.Compute(Plan("select &#x01; 1"));

        Assert.Equal(["0xAAAAAAAAAAAAAAAA", "0xBBBBBBBBBBBBBBBB"], statementHashes);
        Assert.Equal(PlanShapeHasher.Compute(Plan("select 1")).ShapeHash, shapeHash);
    }

    [Fact]
    public void A_NUL_reference_in_statement_text_does_not_stop_the_hash()
    {
        var (_, statementHashes) = PlanShapeHasher.Compute(Plan("select &#x00; 1"));

        Assert.Equal(2, statementHashes.Count);
    }

    [Fact]
    public void Two_plans_that_differ_only_after_a_control_character_get_different_shape_hashes()
    {
        var a = Plan("select &#x01; 1").Replace("0xBBBBBBBBBBBBBBBB", "0xCCCCCCCCCCCCCCCC");
        var b = Plan("select &#x01; 1");

        Assert.NotEqual(PlanShapeHasher.Compute(a).ShapeHash, PlanShapeHasher.Compute(b).ShapeHash);
    }
}
