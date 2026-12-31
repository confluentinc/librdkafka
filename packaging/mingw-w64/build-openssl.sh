#!/bin/bash
#
# Build a static OpenSSL for the MinGW-w64 builds, or check that a library
# embeds the expected OpenSSL version.
#
# MSYS2 is a rolling distribution (its OpenSSL is currently 4.x) so the
# Windows static library bundled by confluent-kafka-go did not contain the
# same OpenSSL version as the other platforms, and the version can't be pinned
# with pacman since MSYS2 only keeps some of the OpenSSL releases.
#
# Instead OpenSSL is built from source here, from the same tarball (version
# and checksum) that mklove builds on Linux and macOS. That makes
# mklove/modules/configure.libssl the one place that pins the bundled
# OpenSSL version.
#
# Usage:
#   build-openssl.sh [--shared] <install-prefix>
#       Build and install OpenSSL into <install-prefix>:
#       headers in include/, libssl.a and libcrypto.a in lib/.
#       Only static libraries are built, for linking OpenSSL statically.
#       With --shared the OpenSSL DLLs (in bin/) and their import libraries
#       (lib/*.dll.a) are built too, for linking to OpenSSL dynamically.
#       Does nothing if this version is already installed there.
#
#   build-openssl.sh --check <file>...
#       Fail unless each <file> embeds the pinned OpenSSL version, and no
#       other OpenSSL version.
#
# Environment:
#   OPENSSL_TARGET  OpenSSL Configure target, default: mingw64.
#                   Only meant for testing this script on other platforms.

set -e

script_dir=$(cd "$(dirname "$0")" && pwd)
libssl_module="$script_dir/../../mklove/modules/configure.libssl"

# Read the pinned version and checksum from mklove.
# (tr: be robust against a checkout with CRLF line endings.)
ver=$(sed -n 's/^[[:space:]]*local ver=\(.*\)$/\1/p' "$libssl_module" | tr -d '\r')
checksum=$(sed -n 's/^[[:space:]]*local checksum="\([0-9a-f]*\)".*$/\1/p' "$libssl_module" | tr -d '\r')
if [[ ! $ver =~ ^[0-9]+\.[0-9]+\.[0-9]+[a-z]?$ || ! $checksum =~ ^[0-9a-f]{64}$ ]]; then
    echo "error: unable to read the pinned OpenSSL version and checksum from $libssl_module" 1>&2
    exit 1
fi

usage() {
    echo "Usage: $0 [--shared] <install-prefix> | --check <file>..." 1>&2
    exit 1
}

# yes: also build the shared libraries (DLLs), see --shared above.
shared=no

# Fail unless all files embed the pinned OpenSSL version and no other one.
# The version text (e.g., "OpenSSL 3.5.10 1 Dec 2026") is part of libcrypto.
check_files() {
    local file versions
    for file in "$@"; do
        versions=$(grep -a -o -E 'OpenSSL [0-9]+\.[0-9]+\.[0-9]+[a-z]* +[0-9]+ [A-Z][a-z]{2} [0-9]{4}' "$file" |
                       awk '{print $2}' | sort -u)
        if [[ $versions != "$ver" ]]; then
            echo "error: $file embeds OpenSSL version(s): ${versions:-none}; expected only $ver" 1>&2
            exit 1
        fi
        echo "$file embeds OpenSSL $ver"
    done
}

build() {
    local target=${OPENSSL_TARGET:-mingw64}
    local url=https://github.com/openssl/openssl/releases/download/openssl-${ver}/openssl-${ver}.tar.gz
    local linkage=static linkage_arg=no-shared
    local prefix native_prefix stamp workdir jobs tool
    local missing=()
    local required=(include/openssl/ssl.h lib/libssl.a lib/libcrypto.a)

    if [[ $shared == yes ]]; then
        linkage=shared
        linkage_arg=shared
    fi

    mkdir -p "$1"
    prefix=$(cd "$1" && pwd)
    stamp="$prefix/.openssl-built"

    if [[ -f $stamp && $(cat "$stamp") == "$ver $checksum $target $linkage" ]]; then
        echo "### OpenSSL $ver ($target, $linkage) is already built in $prefix"
        return 0
    fi
    rm -f "$stamp"

    # The MinGW-w64 compiler must be used, not an MSYS2 one.
    if [[ $target == mingw64 ]]; then
        case $(gcc -dumpmachine) in
            *mingw*) ;;
            *)
                echo "error: gcc is not a MinGW-w64 compiler, is packaging/mingw-w64/export-variables.sh sourced?" 1>&2
                exit 1
                ;;
        esac
    fi

    # OpenSSL's Configure needs perl and (MSYS2) make. They are not part of
    # the MSYS2 base installation, nor necessarily of a cached one.
    for tool in perl make; do
        command -v "$tool" > /dev/null 2>&1 || missing+=("$tool")
    done
    if [[ ${#missing[@]} -gt 0 ]]; then
        echo "### Installing missing build tools: ${missing[*]}"
        pacman --noconfirm --needed -Sy "${missing[@]}"
    fi

    # export-variables.sh sets MAKE=mingw32-make for Autotools, but OpenSSL
    # has to be built with the MSYS2 make.
    unset MAKE

    # Use a Windows path (C:/...) as prefix, since it ends up in the library
    # and the library is used by native Windows programs.
    native_prefix=$prefix
    if command -v cygpath > /dev/null 2>&1; then
        native_prefix=$(cygpath -m "$prefix")
    fi

    workdir=$(mktemp -d)
    trap 'rm -rf "$workdir"' EXIT

    echo "### Downloading OpenSSL $ver from $url"
    curl -fsSL --retry 5 --retry-delay 5 -o "$workdir/openssl.tar.gz" "$url"
    echo "$checksum  $workdir/openssl.tar.gz" | sha256sum -c -
    tar -xzf "$workdir/openssl.tar.gz" -C "$workdir"

    cd "$workdir/openssl-$ver"

    # Same options as mklove (mklove/modules/configure.libssl), plus no-tests
    # since the tests are not needed. --libdir=lib since OpenSSL installs to
    # lib64 for the mingw64 target.
    echo "### Configuring OpenSSL $ver ($target, $linkage), prefix $native_prefix"
    ./Configure "$target" \
                --prefix="$native_prefix" --openssldir="$native_prefix/ssl" \
                --libdir=lib "$linkage_arg" no-zlib no-tests

    jobs=$(nproc 2> /dev/null || getconf _NPROCESSORS_ONLN 2> /dev/null || echo 2)
    echo "### Building"
    make -j"$jobs"

    echo "### Installing to $prefix"
    make install_sw

    if [[ $shared == yes && $target == mingw64 ]]; then
        # The DLL names contain the OpenSSL major version and the
        # architecture, e.g., libcrypto-3-x64.dll.
        required+=(lib/libssl.dll.a lib/libcrypto.dll.a)
        required+=(bin/libssl-*.dll bin/libcrypto-*.dll)
    fi
    for f in "${required[@]}"; do
        # Some of the entries are globs.
        if ! compgen -G "$prefix/$f" > /dev/null; then
            echo "error: $prefix/$f was not installed" 1>&2
            exit 1
        fi
    done
    check_files "$prefix/lib/libcrypto.a"
    if [[ $shared == yes && $target == mingw64 ]]; then
        check_files "$prefix"/bin/libcrypto-*.dll
    fi

    echo "$ver $checksum $target $linkage" > "$stamp"
}

case ${1:-} in
    --check)
        [[ $# -gt 1 ]] || usage
        shift
        check_files "$@"
        ;;
    --shared)
        shared=yes
        shift
        [[ $# -eq 1 && $1 != -* ]] || usage
        build "$1"
        ;;
    "" | -*)
        usage
        ;;
    *)
        [[ $# -eq 1 ]] || usage
        build "$1"
        ;;
esac
