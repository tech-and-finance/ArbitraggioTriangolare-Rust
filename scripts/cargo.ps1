# Wrapper that imports MSVC vcvars + runs cargo with all args passed through.
# Usage:  pwsh -File scripts/cargo.ps1 test --release
# Avoids re-importing vcvars in every Bash/PowerShell call (Claude Code permission noise).

# NOTE: do NOT set $ErrorActionPreference = 'Stop' before invoking cargo.
# Cargo writes ALL output (including normal compilation progress) to stderr,
# and PowerShell 5.1 wraps native-command stderr in NativeCommandError, which
# aborts the script under 'Stop'. We only error out for missing prerequisites.
$vcvars = "C:\Program Files (x86)\Microsoft Visual Studio\2022\BuildTools\VC\Auxiliary\Build\vcvars64.bat"
if (-not (Test-Path $vcvars)) {
    Write-Error "vcvars64.bat not found at $vcvars. Install VS Build Tools 2022 with VCTools workload."
    exit 1
}

# Import MSVC env into the current process.
$vcvarsOutput = cmd /c "`"$vcvars`" > nul 2>&1 && set"
foreach ($line in $vcvarsOutput) {
    if ($line -match '^([^=]+)=(.*)$') {
        Set-Item -Path "env:$($matches[1])" -Value $matches[2] -ErrorAction SilentlyContinue
    }
}

# Add cargo to PATH.
$env:Path = "$env:USERPROFILE\.cargo\bin;" + $env:Path

# Run cargo with all forwarded args. Redirect stderr → stdout merged stream so
# PowerShell doesn't wrap each stderr line in NativeCommandError.
& cargo @args 2>&1 | ForEach-Object { "$_" }
exit $LASTEXITCODE
