#!/bin/bash

set -e

# Build OpenSSL (with DLLs), of the version pinned for all platforms in
# mklove/modules/configure.libssl, instead of using the OpenSSL from MSYS2
# which is a rolling release.
# This does nothing if it was already built, e.g., restored from the CI cache
# by win32/setup-mingw-openssl.ps1.
build_openssl="$PWD/packaging/mingw-w64/build-openssl.sh"
openssl_dir="$PWD/mingw-openssl-shared"
bash "$build_openssl" --shared "$openssl_dir"

# OPENSSL_ROOT_DIR makes CMake look for OpenSSL only there, so that the
# OpenSSL headers and libraries from MSYS2 are not picked up.
# WITH_CURL=OFF since libcurl is not used by the MinGW builds (the HTTP and OIDC
# features are not enabled), and the MSYS2 libcurl requires the OpenSSL from
# MSYS2, so CMake fails to configure with the pinned OpenSSL if it is found.
cmake \
    -G "MinGW Makefiles" \
    -D CMAKE_INSTALL_PREFIX="$PWD/dest/" \
    -D WITHOUT_WIN32_CONFIG=ON  \
    -D RDKAFKA_BUILD_EXAMPLES=ON \
    -D RDKAFKA_BUILD_TESTS=ON \
    -D RDKAFKA_BUILD_STATIC=OFF \
    -D OPENSSL_ROOT_DIR="$(cygpath -m "$openssl_dir")" \
    -D WITH_CURL=OFF \
    -D CMAKE_WINDOWS_EXPORT_ALL_SYMBOLS=TRUE .

$mingw64 mingw32-make
$mingw64 mingw32-make install

# Ship the OpenSSL DLLs that librdkafka.dll was linked to next to it, so that
# they are the ones used and not any other OpenSSL on the system.
cp "$openssl_dir"/bin/libcrypto-*.dll "$openssl_dir"/bin/libssl-*.dll dest/bin/

# Fail the build if the OpenSSL that is shipped is not the pinned version, or
# if librdkafka.dll is linked to other OpenSSL DLLs (e.g., the ones from MSYS2).
bash "$build_openssl" --check dest/bin/libcrypto-*.dll
for dll in dest/bin/libcrypto-*.dll dest/bin/libssl-*.dll; do
    if ! objdump -p dest/bin/librdkafka.dll | grep -q -i "DLL Name: $(basename "$dll")"; then
        echo "error: librdkafka.dll is not linked to $(basename "$dll")" 1>&2
        exit 1
    fi
done

cd tests
cp ../dest/bin/librdkafka.dll ./
cp ../dest/bin/librdkafka++.dll ./
cp ../dest/bin/libcrypto-*.dll ../dest/bin/libssl-*.dll ./
CI=true ./test-runner.exe -l -Q
cd ..
