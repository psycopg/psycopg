# Build the libpq and the libraries it depends on, using vcpkg.
#
# This is the Windows counterpart of build_libpq.sh. The CI workflows cache
# the result: the cache key depends on the content of this file.

$ErrorActionPreference = "Stop"
# Stop if a command fails too (requires PowerShell 7.4)
$PSNativeCommandUseErrorActionPreference = $true

$installed = "$env:VCPKG_INSTALLATION_ROOT/installed"

if (Test-Path "$installed/x64-windows-release/lib/libpq.lib") {
    Write-Output "libpq already available: build skipped"
    return
}

# A specific version cannot be easily chosen.
# https://github.com/microsoft/vcpkg/discussions/25622
vcpkg install libpq:x64-windows-release
