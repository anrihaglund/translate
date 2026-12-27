# Sets up or updates everything the translator needs, then starts it.
# Start it through run.bat. Arguments are passed on, e.g. run.bat --diagnose
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

$venv = Join-Path $PSScriptRoot '.venv'
$venvPython = Join-Path $venv 'Scripts\python.exe'

function Stop-Setup([string]$Message) {
    Write-Host $Message -ForegroundColor Red
    exit 1
}

# True if this is a working Python 3.11 or later (current fastapi and uvicorn need it).
function Test-Python([string]$Exe, [string[]]$Prefix = @()) {
    if (-not (Get-Command $Exe -ErrorAction SilentlyContinue)) { return $false }
    # The Microsoft Store "python" stub only writes to stderr and fails.
    $ErrorActionPreference = 'Continue'
    & $Exe @Prefix -c 'import sys; sys.exit(sys.version_info < (3, 11))' 2>$null
    $LASTEXITCODE -eq 0
}

# Returns the command that runs a suitable Python, or nothing.
function Find-Python {
    if (Test-Python 'py' '-3') { return 'py', '-3' }
    if (Test-Python 'python') { return , 'python' }
    # A fresh install is not on this window's PATH yet.
    $installed = Get-ChildItem "$env:LOCALAPPDATA\Programs\Python\Python3*\python.exe" -ErrorAction SilentlyContinue
    foreach ($file in $installed) {
        if (Test-Python $file.FullName) { return , $file.FullName }
    }
}

function Get-Packages {
    (& $venvPython -m pip list --format=freeze --disable-pip-version-check) -join "`n"
}

# ---- Python and the virtual environment -------------------------------------

# A venv breaks when the Python it was made from is removed or upgraded.
if (-not (Test-Python $venvPython)) {
    $python = @(Find-Python)
    if (-not $python) {
        if (-not (Get-Command winget -ErrorAction SilentlyContinue)) {
            Stop-Setup 'Python 3.11 or later is required: https://www.python.org/downloads/'
        }
        Write-Host 'Installing Python...'
        winget install --id Python.Python.3.14 -e --scope user --source winget --accept-package-agreements --accept-source-agreements
        $python = @(Find-Python)
        if (-not $python) { Stop-Setup 'Python was not found after installing it. Open a new window and try again.' }
    }
    Write-Host 'Creating the virtual environment...'
    if (Test-Path $venv) { Remove-Item $venv -Recurse -Force }
    $exe = $python[0]
    # Must stay an array: splatting the string '-3' would pass "-" and "3".
    $prefix = @($python | Select-Object -Skip 1)
    & $exe @prefix -m venv $venv
    if ($LASTEXITCODE -ne 0) { Stop-Setup 'Could not create the virtual environment.' }
}

# ---- packages ---------------------------------------------------------------

Write-Host 'Checking for updates...'
$before = Get-Packages
# pip changes nothing when everything is already the newest version.
& $venvPython -m pip install --quiet --disable-pip-version-check --no-cache-dir --retries 1 --timeout 10 `
    --upgrade --upgrade-strategy eager pip -r requirements.txt
if ($LASTEXITCODE -ne 0) {
    # Offline, for example. Carry on if what is installed still works.
    & $venvPython -c 'import fastapi, uvicorn, pydantic, playwright'
    if ($LASTEXITCODE -ne 0) { Stop-Setup 'Could not install the Python packages (see above).' }
    Write-Host 'Could not check for updates; using the installed packages.' -ForegroundColor Yellow
} elseif ((Get-Packages) -ceq $before) {
    # Also reached when pip could not look for newer releases; its warnings say so.
    Write-Host 'Python packages: nothing to change.'
} else {
    Write-Host 'Python packages were installed or updated.'
}

# ---- browser ----------------------------------------------------------------

# Does nothing if the build matching this Playwright version is there.
# --only-shell: the translator always runs headless, so full Chromium is not needed.
& $venvPython -m playwright install --only-shell chromium
if ($LASTEXITCODE -ne 0) { Stop-Setup 'Could not install the browser (see above).' }

# ---- run --------------------------------------------------------------------

& $venvPython googletranslate.py @args
exit $LASTEXITCODE
