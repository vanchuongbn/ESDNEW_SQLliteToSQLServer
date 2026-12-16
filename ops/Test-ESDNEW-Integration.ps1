param(
    [Parameter(Mandatory=$true)][string]$PackagePath,
    [ValidateRange(250,100000)][int]$Rows=250,
    [ValidateRange(60,86400)][int]$TimeoutSeconds=600
)
$ErrorActionPreference='Stop'
# Explicitly supplied TEST credentials only; never read repository or deployment configuration.
if(!$env:ESDNEW_TEST_SQL){throw 'Set ESDNEW_TEST_SQL to a dedicated TEST connection string first'}
$b=New-Object System.Data.SqlClient.SqlConnectionStringBuilder($env:ESDNEW_TEST_SQL)
if($b.InitialCatalog -ne 'ESDNEW_TEST'){throw 'Only ESDNEW_TEST database is permitted'}
if(!(Get-Command python -ErrorAction SilentlyContinue)){throw 'Python required'}
$pkg=(Resolve-Path -LiteralPath $PackagePath).Path
$exeName='SyncQueueSQLliteToSQLServer.exe'
if(!(Test-Path -LiteralPath (Join-Path $pkg $exeName))){throw 'Package executable missing'}
$token=[Guid]::NewGuid().ToString('N')
$table="ESDNEW_Test_$token"
$work=Join-Path ([IO.Path]::GetTempPath()) "ESDNEW-Integration-$token"
New-Item -ItemType Directory -Path $work | Out-Null
$child=$null
$conn=New-Object System.Data.SqlClient.SqlConnection($b.ConnectionString)
$created=$false
function Query([string]$sql,[switch]$Scalar){
    $cmd=$conn.CreateCommand()
    try{$cmd.CommandText=$sql;$cmd.CommandTimeout=30;if($Scalar){return $cmd.ExecuteScalar()}else{[void]$cmd.ExecuteNonQuery()}}
    finally{$cmd.Dispose()}
}
function Stop-TestChild {
    if($null -ne $script:child){
        if(!$script:child.HasExited){$script:child.Kill();$script:child.WaitForExit()}
        $script:child.Dispose()
        $script:child=$null
    }
}
function Start-TestChild {
    $tag=[Guid]::NewGuid().ToString('N')
    $script:child=Start-Process -FilePath (Join-Path $work $exeName) -WorkingDirectory $work -RedirectStandardOutput (Join-Path $work "$tag.out") -RedirectStandardError (Join-Path $work "$tag.err") -PassThru
}
function Pending {
    $value=& python -c "import sqlite3,sys; from contextlib import closing; c=sqlite3.connect(sys.argv[1]); print(c.execute('SELECT COUNT(*) FROM SyncQueue WHERE IsSynced=0').fetchone()[0]); c.close()" $sqlite
    if($LASTEXITCODE -ne 0){throw 'SQLite read failed'}
    return [long]$value
}
$peak=0L
function Wait-Drain {
    $clock=[Diagnostics.Stopwatch]::StartNew()
    while($clock.Elapsed.TotalSeconds -lt $TimeoutSeconds){
        $script:child.Refresh()
        if($script:child.HasExited){throw "Worker exited: $($script:child.ExitCode)"}
        $script:peak=[Math]::Max($script:peak,$script:child.PrivateMemorySize64)
        $n=Pending
        if($n -eq 1){return}
        Start-Sleep -Seconds 2
    }
    throw 'Drain timed out'
}
try{
    # Isolate executable and configuration even when .NET resolves files relative to AppContext.BaseDirectory.
    Get-ChildItem -LiteralPath $pkg -Force | Where-Object {$_.Name -notlike 'appsettings*.json' -and $_.Name -ne 'ESDNEW-logs'} | Copy-Item -Destination $work -Recurse -Force
    $conn.Open()
    if((Query 'SELECT DB_NAME()' -Scalar) -ne 'ESDNEW_TEST'){throw 'Unexpected connected database'}
    Query "CREATE TABLE dbo.[$table] (Id nvarchar(64) NOT NULL PRIMARY KEY, Value nvarchar(100) NULL)"
    $created=$true
    $sqlite=Join-Path $work 'test.sqlite'
    $seed=@'
import sqlite3,sys,json
from contextlib import closing
with closing(sqlite3.connect(sys.argv[1])) as c:
    c.execute("CREATE TABLE SyncQueue(Id TEXT PRIMARY KEY, TableName TEXT, Operation TEXT, Payload TEXT, CreationTime TEXT, IsSynced INTEGER)")
    c.execute("CREATE INDEX IX_pending ON SyncQueue(CreationTime,Id) WHERE IsSynced=0")
    c.executemany("INSERT INTO SyncQueue VALUES(?,?,?,?,?,0)", ((str(i),sys.argv[2],"Insert",json.dumps({"Id":str(i),"Value":"test"}),"2026-01-01") for i in range(int(sys.argv[3]))))
    c.execute("INSERT INTO SyncQueue VALUES(?,?,?,?,?,0)",("bad",sys.argv[2],"Insert","{invalid","2026-01-02"))
    c.commit()
'@
    $seed | python - $sqlite $table $Rows
    if($LASTEXITCODE -ne 0){throw 'Seed failed'}
    @{ConnectionStrings=@{SQLite="Data Source=$sqlite";SqlServer=$b.ConnectionString};PollingIntervalSeconds=1} | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $work 'appsettings.json') -Encoding UTF8
    Start-TestChild
    Wait-Drain
    Stop-TestChild
    if((Query "SELECT COUNT_BIG(*) FROM dbo.[$table]" -Scalar) -ne $Rows){throw 'Destination row count mismatch'}
    # Replay one already inserted ID, simulating the insert/ack crash window.
    & python -c "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('UPDATE SyncQueue SET IsSynced=0 WHERE Id=?',('0',)); c.commit(); c.close()" $sqlite
    if($LASTEXITCODE -ne 0){throw 'Replay setup failed'}
    Start-TestChild
    Wait-Drain
    Stop-TestChild
    if((Query "SELECT COUNT_BIG(*) FROM dbo.[$table]" -Scalar) -ne $Rows){throw 'Replay duplicate or loss'}
    Write-Host ("PASS: rows={0}; invalid retained; replay count unchanged; sampled peak private MiB={1:N1}" -f $Rows,($peak/1MB))
}finally{
    Stop-TestChild
    try{if($created){Query "DROP TABLE dbo.[$table]"}}finally{
        $conn.Dispose()
        # Contains test credentials; remove only the unique directory created here.
        Remove-Item -LiteralPath $work -Recurse -Force
    }
}
