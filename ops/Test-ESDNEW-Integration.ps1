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
function Pending-Ids {
    $value=& python -c "import sqlite3,sys,json; c=sqlite3.connect(sys.argv[1]); print(json.dumps([r[0] for r in c.execute('SELECT Id FROM SyncQueue WHERE IsSynced=0 ORDER BY Id')])); c.close()" $sqlite
    if($LASTEXITCODE -ne 0){throw 'SQLite pending-ID read failed'}
    return @($value | ConvertFrom-Json)
}
$peak=0L
function Wait-Drain {
    $clock=[Diagnostics.Stopwatch]::StartNew()
    while($clock.Elapsed.TotalSeconds -lt $TimeoutSeconds){
        $script:child.Refresh()
        if($script:child.HasExited){throw "Worker exited: $($script:child.ExitCode)"}
        $script:peak=[Math]::Max($script:peak,$script:child.PrivateMemorySize64)
        $n=Pending
        if($n -eq 4){return}
        Start-Sleep -Seconds 2
    }
    throw 'Drain timed out; expected exactly four deliberately retained invalid/conflicting entries'
}
try{
    # Isolate executable and configuration even when .NET resolves files relative to AppContext.BaseDirectory.
    Get-ChildItem -LiteralPath $pkg -Force | Where-Object {$_.Name -notlike 'appsettings*.json' -and $_.Name -ne 'ESDNEW-logs'} | Copy-Item -Destination $work -Recurse -Force
    $conn.Open()
    if((Query 'SELECT DB_NAME()' -Scalar) -ne 'ESDNEW_TEST'){throw 'Unexpected connected database'}
    Query "CREATE TABLE dbo.[$table] (Id nvarchar(64) NOT NULL PRIMARY KEY, Value nvarchar(100) NULL, EsdNo nvarchar(64) NOT NULL UNIQUE, EventTime datetime NULL)"
    $created=$true
    Query "INSERT INTO dbo.[$table](Id,Value,EsdNo) VALUES('update-1','before','UPDATE-ESD'),('delete-1','delete-me','DELETE-ESD'),('existing-dup','existing','DUP-ESD')"
    $sqlite=Join-Path $work 'test.sqlite'
    $seed=@'
import sqlite3,sys,json
from contextlib import closing
db_path,table,bulk_rows=sys.argv[1],sys.argv[2],int(sys.argv[3])
with closing(sqlite3.connect(db_path)) as c:
    c.execute("CREATE TABLE SyncQueue(Id TEXT PRIMARY KEY, TableName TEXT, Operation TEXT, Payload TEXT, CreationTime TEXT, IsSynced INTEGER)")
    c.execute("CREATE INDEX IX_pending ON SyncQueue(CreationTime,Id) WHERE IsSynced=0")
    bulk=((f"bulk-{i:08d}",table,"Insert",json.dumps({"Id":f"bulk-{i:08d}","Value":"bulk","EsdNo":f"BULK-{i:08d}"}),"2026-01-01 00:00:00",0) for i in range(bulk_rows))
    c.executemany("INSERT INTO SyncQueue VALUES(?,?,?,?,?,?)",bulk)
    special=[
      ("insert",table,"Insert",json.dumps({"Id":"insert-1","Value":"inserted","EsdNo":"INSERT-ESD","EventTime":"2026-01-02 03:04:05"}),"2026-01-02 00:00:01",0),
      ("update",table,"Update",json.dumps({"Id":"update-1","Value":"after"}),"2026-01-02 00:00:02",0),
      ("delete",table,"Delete",json.dumps({"Id":"delete-1"}),"2026-01-02 00:00:03",0),
      ("duplicate",table,"Insert",json.dumps({"Id":"duplicate-1","Value":"duplicate","EsdNo":"DUP-ESD"}),"2026-01-02 00:00:04",0),
      ("invalid-date",table,"Insert",json.dumps({"Id":"invalid-date","Value":"bad-date","EsdNo":"INVALID-DATE","EventTime":"0001-01-01 00:00:00"}),"2026-01-02 00:00:05",0),
      ("missing-update",table,"Update",json.dumps({"Id":"missing-update","Value":"must-not-insert"}),"2026-01-02 00:00:06",0),
      ("bad",table,"Insert","{invalid","2026-01-02 00:00:07",0)
    ]
    c.executemany("INSERT INTO SyncQueue VALUES(?,?,?,?,?,?)",special)
    c.commit()
'@
    $seed | python - $sqlite $table $Rows
    if($LASTEXITCODE -ne 0){throw 'SQLite seed failed'}
    @{ConnectionStrings=@{SQLite="Data Source=$sqlite";SqlServer=$b.ConnectionString};PollingIntervalSeconds=1} | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $work 'appsettings.json') -Encoding UTF8

    Start-TestChild
    Wait-Drain
    Stop-TestChild

    if((Query "SELECT COUNT_BIG(*) FROM dbo.[$table]" -Scalar) -ne ($Rows+3)){throw 'Destination row count mismatch after INSERT/UPDATE/DELETE'}
    if((Query "SELECT COUNT_BIG(*) FROM dbo.[$table] WHERE Id='insert-1' AND Value='inserted' AND EsdNo='INSERT-ESD'" -Scalar) -ne 1){throw 'INSERT operation failed'}
    if((Query "SELECT Value FROM dbo.[$table] WHERE Id='update-1'" -Scalar) -ne 'after'){throw 'UPDATE operation failed'}
    if((Query "SELECT COUNT_BIG(*) FROM dbo.[$table] WHERE Id='delete-1'" -Scalar) -ne 0){throw 'DELETE operation failed'}
    if((Query "SELECT COUNT_BIG(*) FROM dbo.[$table] WHERE Id IN ('duplicate-1','invalid-date','missing-update')" -Scalar) -ne 0){throw 'Unsafe/conflicting operation unexpectedly changed destination'}
    $pending=Pending-Ids
    $expected=@('bad','duplicate','invalid-date','missing-update')
    if((Compare-Object ($pending | Sort-Object) ($expected | Sort-Object))){throw "Unexpected pending IDs after first pass: $($pending -join ',')"}

    # Replay an acknowledged INSERT and DELETE to verify idempotency after a crash window.
    & python -c "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('UPDATE SyncQueue SET IsSynced=0 WHERE Id IN (?,?)',('insert','delete')); c.commit(); c.close()" $sqlite
    if($LASTEXITCODE -ne 0){throw 'Replay setup failed'}
    Start-TestChild
    Wait-Drain
    Stop-TestChild
    if((Query "SELECT COUNT_BIG(*) FROM dbo.[$table]" -Scalar) -ne ($Rows+3)){throw 'Replay changed destination row count'}
    if((Query "SELECT COUNT_BIG(*) FROM dbo.[$table] WHERE Id='delete-1'" -Scalar) -ne 0){throw 'DELETE replay was not idempotent'}
    $pending=Pending-Ids
    if((Compare-Object ($pending | Sort-Object) ($expected | Sort-Object))){throw "Unexpected pending IDs after replay: $($pending -join ',')"}
    Write-Host ("PASS: bulk={0}; INSERT/UPDATE/DELETE verified; INSERT/DELETE replay idempotent; duplicate EsdNo, SQL datetime underflow, missing UPDATE and malformed JSON retained; peak private MiB={1:N1}" -f $Rows,($peak/1MB))
}finally{
    Stop-TestChild
    try{if($created){Query "DROP TABLE dbo.[$table]"}}finally{
        $conn.Dispose()
        # Contains test credentials; remove only the unique directory created here.
        Remove-Item -LiteralPath $work -Recurse -Force
    }
}
