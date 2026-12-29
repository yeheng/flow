param([Parameter(Mandatory)][string]$Target)
$ErrorActionPreference = 'Stop'
$bundle = "web/src-tauri/target/$Target/release/bundle"

function Test-FlowRuntime([string]$Directory) {
    $entries = @(Get-ChildItem -Path $Directory -Recurse -File -Filter 'flow-playwright-node.exe')
    if ($entries.Count -ne 1) { throw "Expected one Playwright sidecar in $Directory" }
    $bin = $entries[0].DirectoryName
    node scripts/verify-desktop-runtime.cjs $bin $bin $Target
    if ($LASTEXITCODE -ne 0) { throw "Playwright failed in $Directory" }
}

Expand-Archive -Path 'staging/*-portable.zip' -DestinationPath unpacked-portable
Test-FlowRuntime unpacked-portable

# Administrative extraction tests the actual MSI payload without registering Flow.
$msi = (Get-Item "$bundle/msi/*.msi").FullName
$dest = Join-Path $env:RUNNER_TEMP 'Flow MSI'
$result = Start-Process msiexec.exe -ArgumentList "/a `"$msi`" /qn TARGETDIR=`"$dest`"" -PassThru -Wait
if ($result.ExitCode -ne 0) { throw "MSI extraction failed ($($result.ExitCode))" }
Test-FlowRuntime $dest

# NSIS requires the unquoted /D argument last. This runs on a disposable runner.
$setup = (Get-Item "$bundle/nsis/*.exe").FullName
$dest = Join-Path $env:RUNNER_TEMP 'Flow NSIS'
$result = Start-Process $setup -ArgumentList "/S /D=$dest" -PassThru -Wait
if ($result.ExitCode -ne 0) { throw "NSIS installation failed ($($result.ExitCode))" }
Test-FlowRuntime $dest
