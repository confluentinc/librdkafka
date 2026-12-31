#!/bin/bash

set -e

# Build a static OpenSSL, of the version pinned for all platforms in
# mklove/modules/configure.libssl, instead of using the OpenSSL from MSYS2
# which is a rolling release.
# This does nothing if it was already built, e.g., restored from the CI cache
# by win32/setup-mingw-openssl.ps1.
build_openssl="$PWD/packaging/mingw-w64/build-openssl.sh"
openssl_dir="$PWD/mingw-openssl"
bash "$build_openssl" "$openssl_dir"

# OPENSSL_ROOT_DIR makes CMake look for OpenSSL only there, so that the
# OpenSSL headers and libraries from MSYS2 are not picked up.
# WITH_CURL=OFF since libcurl is not used by the MinGW builds (the HTTP and OIDC
# features are not enabled), and the MSYS2 libcurl requires the OpenSSL from
# MSYS2, so CMake fails to configure with the pinned OpenSSL if it is found.
cmake \
    -G "MinGW Makefiles" \
    -D CMAKE_INSTALL_PREFIX="$PWD/dest/" \
    -D RDKAFKA_BUILD_STATIC=ON \
    -D OPENSSL_ROOT_DIR="$(cygpath -m "$openssl_dir")" \
    -D OPENSSL_USE_STATIC_LIBS=ON \
    -D WITH_CURL=OFF \
    .

$mingw64 mingw32-make
$mingw64 mingw32-make install

# Bundle all the static dependencies with the static lib we just built
mkdir mergescratch
pushd mergescratch
cp /C/msys64/mingw64/lib/libzstd.a ./
cp "$openssl_dir/lib/libcrypto.a" ./
cp /C/msys64/mingw64/lib/liblz4.a ./
cp "$openssl_dir/lib/libssl.a" ./
cp /C/msys64/mingw64/lib/libz.a ./
cp ../src/librdkafka.a ./

# Have to rename because ar won't work with + in the name
cp ../src-cpp/librdkafka++.a ./librdkafkacpp.a
ar -M << EOF
create librdkafka-static.a
addlib librdkafka.a
addlib libzstd.a
addlib libcrypto.a
addlib liblz4.a
addlib libssl.a
addlib libz.a
save
end
EOF

ar -M << EOF
create librdkafkacpp-static.a
addlib librdkafka-static.a
addlib librdkafkacpp.a
save
end
EOF

strip -g ./librdkafka-static.a
strip -g ./librdkafkacpp-static.a

# Fail the build if the bundled OpenSSL is not the pinned version,
# e.g., if one from MSYS2 was bundled by mistake.
bash "$build_openssl" --check ./librdkafka-static.a ./librdkafkacpp-static.a

cp ./librdkafka-static.a ../dest/lib/
cp ./librdkafkacpp-static.a ../dest/lib/librdkafka++-static.a
popd
rm -rf ./mergescratch

