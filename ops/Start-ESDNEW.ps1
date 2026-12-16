param(
    [Parameter(Mandatory=$true)][string]$ExePath,
    [ValidateRange(256,32768)][int]$PrivateLimitMiB=1024,
    [ValidateRange(300,7200)][int]$StallSeconds=900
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
# Separate supervisor mutex; prevents competing supervisors in the same deployment folder.
$hash=[BitConverter]::ToString([Security.Cryptography.SHA256]::Create().ComputeHash([Text.Encoding]::UTF8.GetBytes($dir.ToUpperInvariant()))).Replace('-','')
$mutex=New-Object System.Threading.Mutex($false,("Global\ESDNEW_Supervisor_"+$hash))
$owned=$false
try{
    try{$owned=$mutex.WaitOne(0)}catch [System.Threading.AbandonedMutexException]{$owned=$true}
    if(!$owned){throw 'Supervisor already running for this deployment'}
    while($true){
        $started=Get-Date
        $token=[Guid]::NewGuid().ToString('N')
        $progress=Join-Path $logs ("progress-"+$token+".tmp")
        $env:ESDNEW_PROGRESS_FILE=$progress
        $out=Join-Path $logs ("stdout-"+$token+".tmp")
        $err=Join-Path $logs ("stderr-"+$token+".tmp")
        $child=$null
        $code=1
        $offsets=@{}
        function Drain([string]$file){
            if(!(Test-Path -LiteralPath $file)){return}
            $stream=[IO.File]::Open($file,[IO.FileMode]::Open,[IO.FileAccess]::Read,[IO.FileShare]::ReadWrite)
            try{
                if(!$offsets.ContainsKey($file)){$offsets[$file]=0L}
                $stream.Position=$offsets[$file]
                $buffer=New-Object byte[] 65536
                $n=$stream.Read($buffer,0,$buffer.Length)
                if($n -gt 0){
                    $offsets[$file]=$stream.Position
                    Write-RotatingLog ([Text.Encoding]::UTF8.GetString($buffer,0,$n))
                }
            }finally{$stream.Dispose()}
        }
        try{
            Write-RotatingLog '[SUPERVISOR] Launching ESD NEW'
            $child=Start-Process -FilePath $exe -WorkingDirectory $dir -RedirectStandardOutput $out -RedirectStandardError $err -PassThru -NoNewWindow
            $clock=[Diagnostics.Stopwatch]::StartNew()
            $lastProgress=0.0
            $lastStamp=''
            while(!$child.HasExited){
                Drain $out
                Drain $err
                if(Test-Path -LiteralPath $progress){
                    $stamp=(Get-Item -LiteralPath $progress).LastWriteTimeUtc.Ticks.ToString()
                    if($stamp -ne $lastStamp){$lastStamp=$stamp;$lastProgress=$clock.Elapsed.TotalSeconds}
                }
                # Bound temporary redirected files; stop only the child we launched.
                $tooLarge=$false
                foreach($f in @($out,$err)){if((Test-Path -LiteralPath $f) -and (Get-Item -LiteralPath $f).Length -gt 20MB){$tooLarge=$true}}
                if($tooLarge -or ($clock.Elapsed.TotalSeconds-$lastProgress -gt $StallSeconds)){
                    Write-RotatingLog '[WATCHDOG] Stale worker progress or temporary log limit; terminating owned child'
                    if(!$child.HasExited){$child.Kill();$child.WaitForExit()}
                    $code=5
                    break
                }
                Start-Sleep -Seconds 2
            }
            if($code -ne 5){$child.WaitForExit();$code=$child.ExitCode}
            Drain $out
            Drain $err
        }finally{
            if($null -ne $child){
                if(!$child.HasExited){$child.Kill();$child.WaitForExit()}
                $child.Dispose()
            }
            Remove-Item -LiteralPath $out,$err,$progress -Force -ErrorAction SilentlyContinue
            Remove-Item Env:ESDNEW_PROGRESS_FILE -ErrorAction SilentlyContinue
        }
        Write-RotatingLog "[SUPERVISOR] ExitCode=$code"
        if($code -notin @(1,4,5)){break}
        if(((Get-Date)-$started).TotalMinutes -ge 10 -and $code -ne 5){$restarts=0;$delay=15}
        $restarts++
        if($restarts -gt 5){Write-RotatingLog '[SUPERVISOR] Restart limit reached; IT review required';break}
        Start-Sleep -Seconds $delay
        $delay=[Math]::Min(300,$delay*2)
    }
}finally{if($owned){$mutex.ReleaseMutex()};$mutex.Dispose()}
