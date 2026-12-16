param(
    [Parameter(Mandatory=$true)][string]$ExePath,
    [ValidateRange(256,32768)][int]$PrivateLimitMiB=1024
)
$ErrorActionPreference='Stop'
$exe=(Resolve-Path -LiteralPath $ExePath).Path
if([IO.Path]::GetFileName($exe) -ne 'SyncQueueSQLliteToSQLServer.exe'){throw 'Unexpected executable name'}
$dir=Split-Path -Parent $exe
if(!(Test-Path -LiteralPath (Join-Path $dir 'appsettings.json'))){throw 'Missing deployment configuration'}
$logs=Join-Path $dir 'ESDNEW-logs'
New-Item -ItemType Directory -Path $logs -Force | Out-Null
$env:ESDNEW_PRIVATE_LIMIT_MIB=[string]$PrivateLimitMiB
$maxBytes=10MB
$keep=5
$log=Join-Path $logs 'sync.log'
function Write-RotatingLog([string]$Line){
    $Line=('{0:yyyy-MM-dd HH:mm:ss} {1}' -f (Get-Date),$Line)
    if($Line.Length -gt 4096){$Line=$Line.Substring(0,4096)+' [TRUNCATED]'}
    if((Test-Path -LiteralPath $log) -and ((Get-Item -LiteralPath $log).Length -ge $maxBytes)){
        for($i=$keep-1;$i -ge 1;$i--){
            $old="$log.$i";$new="$log."+($i+1)
            if(Test-Path -LiteralPath $old){Move-Item -LiteralPath $old -Destination $new -Force}
        }
        Move-Item -LiteralPath $log -Destination "$log.1" -Force
    }
    Add-Content -LiteralPath $log -Value $Line -Encoding UTF8
    Write-Host $Line
}
$delay=15
$restarts=0
Push-Location -LiteralPath $dir
try {
    while($true){
        $started=Get-Date
        Write-RotatingLog "[SUPERVISOR] Launching ESD NEW"
        # Native stderr is captured as text without aborting on normal diagnostic output.
        $oldPreference=$ErrorActionPreference
        try{
            $ErrorActionPreference='Continue'
            & $exe 2>&1 | ForEach-Object { Write-RotatingLog ([string]$_) }
            $code=$LASTEXITCODE
        }finally{$ErrorActionPreference=$oldPreference}
        Write-RotatingLog "[SUPERVISOR] ExitCode=$code"
        if($code -notin @(1,4)){break}
        if(((Get-Date)-$started).TotalMinutes -ge 10){$restarts=0;$delay=15}
        $restarts++
        if($restarts -gt 5){Write-RotatingLog '[SUPERVISOR] Restart limit reached; IT review required';break}
        Start-Sleep -Seconds $delay
        $delay=[Math]::Min(300,$delay*2)
    }
}finally{Pop-Location}
