foreach ($p in @(1, 59999, 49321)) {
  $sw = [Diagnostics.Stopwatch]::StartNew()
  $t = New-Object System.Net.Sockets.TcpClient
  try { $t.Connect("127.0.0.1", $p) } catch { "tcp err: " + $_.Exception.InnerException.Message }
  "raw tcp 127.0.0.1:$p ms: " + $sw.ElapsedMilliseconds
}
$sw = [Diagnostics.Stopwatch]::StartNew()
$t = New-Object System.Net.Sockets.TcpClient
try { $t.Connect("localhost", 59999) } catch { "tcp err: " + $_.Exception.InnerException.Message }
"raw tcp localhost:59999 ms: " + $sw.ElapsedMilliseconds
foreach ($ds in @("tcp:127.0.0.1,59999", "tcp:localhost,59999")) {
  $sw = [Diagnostics.Stopwatch]::StartNew()
  $c = New-Object System.Data.SqlClient.SqlConnection "Data Source=$ds;Initial Catalog=master;Connect Timeout=15;Integrated Security=true;Encrypt=false"
  try { $c.Open() } catch { "open err: " + $_.Exception.InnerException.Message.Substring(0,60) }
  "open $ds ms: " + $sw.ElapsedMilliseconds
}
