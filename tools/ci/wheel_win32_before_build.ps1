# Configure the environment needed to build wheel packages on Windows.
# This script is designed to be used by cibuildwheel as CIBW_BEFORE_BUILD_WINDOWS

$ErrorActionPreference = "Stop"
# Stop if a command fails too (requires PowerShell 7.4)
$PSNativeCommandUseErrorActionPreference = $true

pip install delvewheel wheel

& "$PSScriptRoot/build_libpq.ps1"

pipx install "$PSScriptRoot/pg_config_vcpkg_stub"
