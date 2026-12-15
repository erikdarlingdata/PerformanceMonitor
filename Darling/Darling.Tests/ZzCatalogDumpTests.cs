using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: throwaway catalog dump. */
public sealed class ZzCatalogDumpTests
{
    [Fact]
    public async Task Dump()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "no pg");
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, CancellationToken.None, emptyStore: true);
        await ProductStoreObjects.BuildAsync(scratch.ConnectionString, CancellationToken.None);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync();
        var sb = new StringBuilder();
        await using (var q = new NpgsqlCommand(@"
SELECT c.relname, c.relkind::text, coalesce(h.dim, ''), coalesce(h.iv, ''), 
  (SELECT string_agg(a.attname || ':' || format_type(a.atttypid, a.atttypmod) || CASE WHEN a.attnotnull THEN '!' ELSE '' END || CASE WHEN a.attgenerated <> '' THEN '=g' ELSE '' END, ' ' ORDER BY a.attnum) FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped),
  (SELECT string_agg(pg_get_indexdef(i.indexrelid), ' ;; ') FROM pg_index i WHERE i.indrelid = c.oid AND i.indisunique),
  (SELECT string_agg(pg_get_constraintdef(k.oid), ' ;; ') FROM pg_constraint k WHERE k.conrelid = c.oid AND k.contype IN ('c','f'))
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'collect'
LEFT JOIN (SELECT hypertable_name, string_agg(column_name, ',') dim, max(coalesce(time_interval::text, integer_interval::text)) iv FROM timescaledb_information.dimensions WHERE hypertable_schema = 'collect' GROUP BY 1) h ON h.hypertable_name = c.relname
WHERE c.relkind IN ('r','p','v') AND c.relname !~ '^_' ORDER BY c.relkind, c.relname", c))
        await using (var r = await q.ExecuteReaderAsync())
        {
            while (await r.ReadAsync())
            {
                sb.Append(r.GetString(1)).Append(' ').Append(r.GetString(0)).Append(" H=").Append(r.GetString(2)).Append(' ').Append(r.GetString(3)).Append('\n');
                sb.Append("  C ").Append(r.IsDBNull(4) ? "" : r.GetString(4)).Append('\n');
                if (!r.IsDBNull(5)) sb.Append("  U ").Append(r.GetString(5).Replace("CREATE UNIQUE INDEX ", "").Replace(" ON collect.", " ").Replace(" USING btree", "")).Append('\n');
                if (!r.IsDBNull(6)) sb.Append("  K ").Append(r.GetString(6)).Append('\n');
            }
        }
        await using (var q = new NpgsqlCommand("SELECT * FROM config.config_collector_schedules", c))
        await using (var r = await q.ExecuteReaderAsync())
        {
            sb.Append("SCHEDULES\n");
            for (var i = 0; i < r.FieldCount; i++) sb.Append(r.GetName(i)).Append(',');
            sb.Append('\n');
            while (await r.ReadAsync())
            {
                for (var i = 0; i < r.FieldCount; i++) sb.Append(r.GetValue(i)).Append(',');
                sb.Append('\n');
            }
        }
        Directory.CreateDirectory("C:/runner/dump"); File.WriteAllText("C:/runner/dump/catalog-dump.txt", sb.ToString());
    }
}
