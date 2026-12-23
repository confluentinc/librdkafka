# Set up vcpkg and install required packages.
# Pinned to a vcpkg commit that ships OpenSSL 3.5.10 (LTS) and curl 8.24.0.
# Replace with a release tag once vcpkg publishes one that includes them.
$version = "d1d642fb45e8203675384f5c4863feecca0244d9"
$vpkgHash=(Get-FileHash ".\librdkafka\vcpkg.json").Hash
$cacheKey = "vcpkg-$version-$Env:triplet-$vpkgHash-$Env:CACHE_TAG"
$librdkafkaPath = ".\librdkafka";

try {
    cache restore $cacheKey
} catch {
    echo "cache command not found"
}
if (!(Test-Path -Path vcpkg/.git)) {
    git clone https://github.com/Microsoft/vcpkg.git
    cd vcpkg
    git checkout $version
    .\bootstrap-vcpkg.bat
    cd ..
    cd librdkafka
    ..\vcpkg\vcpkg integrate install
    # Install required packages.
    ..\vcpkg\vcpkg --feature-flags=versions install --triplet $Env:triplet
    cd ..
    try {
        cache store $cacheKey .\vcpkg
    } catch {
        echo "cache command not found"
    }
} else {
    cd librdkafka
    ..\vcpkg\vcpkg integrate install
    cd ..
    echo "Using previously installed vcpkg"
}

