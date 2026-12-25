# Build the libpq and the libraries it depends on, using vcpkg.
#
# This is the Windows counterpart of build_libpq.sh. The CI workflows cache
# the result: the cache key is the hash of vcpkg.json, where the versions of the
# libraries are pinned. If you change how the libraries are built, add a note to
# the comment in that file, in order to refresh the cache.

$ErrorActionPreference = "Stop"
# Stop if a command fails too (requires PowerShell 7.4)
$PSNativeCommandUseErrorActionPreference = $true

$installed = "$env:VCPKG_INSTALLATION_ROOT/installed"

if (Test-Path "$installed/x64-windows-release/lib/libpq.lib") {
    Write-Output "libpq already available: build skipped"
    return
}

# Install in the vcpkg root, where the pg_config stub looks for the libraries.
vcpkg install --triplet=x64-windows-release `
    "--x-manifest-root=$PSScriptRoot" `
    "--x-install-root=$installed"
