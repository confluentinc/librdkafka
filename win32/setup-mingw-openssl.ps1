# Build the OpenSSL used by the MinGW-w64 builds, or restore it from the
# Semaphore cache.
#
# Builds a static OpenSSL for the static build, or with -Shared an OpenSSL
# with DLLs for the dynamic build.
#
# The OpenSSL version is pinned in mklove/modules/configure.libssl, the same
# pin that is used for the Linux and macOS builds, see
# packaging/mingw-w64/build-openssl.sh.
# Run after win32/setup-msys2.ps1, from the librdkafka directory.
param(
    [switch]$Shared
)

if ($Shared) {
    $flavor = "shared"
    $prefix = "mingw-openssl-shared"
    $buildArgs = "--shared $prefix"
} else {
    $flavor = "static"
    $prefix = "mingw-openssl"
    $buildArgs = $prefix
}
$pinHash = (Get-FileHash ".\mklove\modules\configure.libssl").Hash
$scriptHash = (Get-FileHash ".\packaging\mingw-w64\build-openssl.sh").Hash
$cacheKey = "mingw-openssl-$flavor-$pinHash-$scriptHash-$Env:CACHE_TAG"

try {
    cache restore $cacheKey
} catch {
    echo "cache command not found"
}

if (!(Test-Path -Path "$prefix\lib\libcrypto.a")) {
    echo "Building $flavor OpenSSL for MinGW-w64"
    # export-variables.sh puts the MinGW-w64 toolchain first in the PATH.
    C:\msys64\usr\bin\bash -lc "source ./packaging/mingw-w64/export-variables.sh && bash ./packaging/mingw-w64/build-openssl.sh $buildArgs"
    if ($LASTEXITCODE -ne 0) {
        throw "OpenSSL build failed"
    }
    try {
        cache store $cacheKey $prefix
    } catch {
        echo "cache command not found"
    }
} else {
    echo "Using previously built $flavor OpenSSL"
}
