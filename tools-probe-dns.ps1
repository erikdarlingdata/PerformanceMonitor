$sw = [Diagnostics.Stopwatch]::StartNew()
try { [System.Net.Dns]::GetHostAddresses("SpeedBudgetSeed") | Out-Null } catch { "dns: " + $_.Exception.InnerException.Message }
"dns SpeedBudgetSeed ms: " + $sw.ElapsedMilliseconds
foreach ($ds in @("tcp:SpeedBudgetSeed", "127.0.0.1,1", "tcp:127.0.0.1,1")) {
  $sw = [Diagnostics.Stopwatch]::StartNew()
  $c = New-Object System.Data.SqlClient.SqlConnection "Data Source=$ds;Initial Catalog=master;Connect Timeout=15;Integrated Security=true;Encrypt=false"
  try { $c.Open() } catch { "open err: " + $_.Exception.InnerException.Message.Substring(0,60) }
  "open $ds ms: " + $sw.ElapsedMilliseconds
}
