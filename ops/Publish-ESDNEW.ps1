param([Parameter(Mandatory=$true)][string]$OutputRoot)
$ErrorActionPreference='Stop'
$repo=Split-Path -Parent $PSScriptRoot
$branch=git -C $repo branch --show-current
if($LASTEXITCODE -ne 0 -or $branch -ne 'feature/esdnew-sync-tool-v2'){throw 'Wrong branch'}
$dirty=git -C $repo status --porcelain
if($LASTEXITCODE -ne 0 -or $dirty){throw 'Working tree must be clean'}
$sha=git -C $repo rev-parse HEAD
if($LASTEXITCODE -ne 0){throw 'Cannot resolve commit'}
$dest=Join-Path $OutputRoot ("ESDNEW-"+$sha.Substring(0,12)+"-"+(Get-Date -Format 'yyyyMMdd-HHmmss'))
if(Test-Path -LiteralPath $dest){throw 'Destination exists'}
$project=Join-Path $repo 'SyncQueueSQLliteToSQLServer\SyncQueueSQLliteToSQLServer\SyncQueueSQLliteToSQLServer.csproj'
dotnet publish $project -c Release -r win-x64 --self-contained false -p:PlatformTarget=x64 -o $dest
if($LASTEXITCODE -ne 0){throw 'Publish failed'}
Get-ChildItem -LiteralPath $dest -Recurse -File | Where-Object {$_.Name -like 'appsettings*.json'} | Remove-Item -Force
Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'Start-ESDNEW.ps1') -Destination $dest
@{Commit=$sha;Branch=$branch;Runtime='win-x64';Framework='net8.0';RequiresLocalConfiguration=$true;Files=@(Get-ChildItem -LiteralPath $dest -Recurse -File | ForEach-Object {@{Path=$_.FullName.Substring($dest.Length).TrimStart('\');SHA256=(Get-FileHash -LiteralPath $_.FullName -Algorithm SHA256).Hash}})} | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $dest 'release-manifest.json') -Encoding UTF8
Write-Host "PACKAGE READY: $dest"
Write-Host 'Configuration excluded. Do not run until test configuration has been validated.'
