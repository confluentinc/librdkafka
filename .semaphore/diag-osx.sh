#!/bin/bash
#
# DIAGNOSTIC ONLY (temporary CI debugging, do not merge).
#
# Prints what the macOS agent offers to a build that needs OpenSSL, so that the
# "libcurl 8.24.0 compiled against OpenSSL >= 4.1 headers but linked against
# the bundled OpenSSL 3.5.10" failure seen on the OSX x64 agent in the
# v2.17.0-RC1 pipeline can be explained.
#
# Read-only. Never dumps the whole environment: Semaphore agents carry
# credentials in it, so only an allow-list of build-related variables is
# printed, minus anything that looks like a secret.

set +e

section() { printf '\n\n################ %s ################\n' "$*"; }

section "machine"
uname -a
sw_vers 2>/dev/null
echo "arch: $(arch)"
sysctl -n machdep.cpu.brand_string 2>/dev/null
echo "Rosetta translated process (1 = yes): $(sysctl -n sysctl.proc_translated 2>/dev/null)"

section "toolchain"
xcode-select -p 2>/dev/null
clang --version 2>&1 | head -2
echo "SDK: $(xcrun --show-sdk-path 2>/dev/null) ($(xcrun --show-sdk-version 2>/dev/null))"
echo "gcc -> $(command -v gcc) : $(gcc --version 2>&1 | head -1)"

section "clang default #include <...> search list (implicit system dirs)"
echo | clang -E -v -x c - 2>&1 | sed -n '/#include <...> search starts here/,/End of search list/p'

section "build-related environment variables (allow-list, secrets filtered)"
env | grep -E '^(PATH|CC|CXX|CPP|CFLAGS|CPPFLAGS|CXXFLAGS|LDFLAGS|LIBS|CPATH|C_INCLUDE_PATH|CPLUS_INCLUDE_PATH|OBJC_INCLUDE_PATH|LIBRARY_PATH|SDKROOT|DEVELOPER_DIR|MACOSX_DEPLOYMENT_TARGET|PKG_CONFIG[A-Z_]*|HOMEBREW[A-Z_]*|DYLD_[A-Z_]*|LD_[A-Z_]*|OPENSSL[A-Z_]*|SSL_[A-Z_]*|CURL[A-Z_]*)=' \
    | grep -v -i -E 'token|secret|passw|credential|auth|key|cert' \
    | sort

section "homebrew"
echo "brew: $(command -v brew)"
if command -v brew >/dev/null 2>&1; then
    echo "brew prefix: $(brew --prefix 2>/dev/null)"
    echo "--- installed formulae that matter"
    brew list --versions 2>/dev/null | grep -i -E 'openssl|libressl|curl|pkg-?config|zlib|zstd|libssh|cyrus-sasl' || echo "(none of openssl/libressl/curl/pkg-config/zlib/zstd installed via brew)"
fi
echo "--- /usr/local/include and /usr/local/opt (Intel Homebrew location, searched by clang when present)"
ls -la /usr/local/include 2>&1 | head -40
ls -la /usr/local/opt 2>&1 | head -40
echo "--- /opt/homebrew (Apple Silicon Homebrew location)"
ls -d /opt/homebrew 2>&1

section "/usr/include"
ls -ld /usr/include 2>&1
ls /usr/include 2>&1 | head -20

section "pkg-config"
command -v -a pkg-config pkgconf 2>/dev/null
pkg-config --version 2>&1 | head -1
echo "pc_path (default search path): $(pkg-config --variable=pc_path pkg-config 2>&1)"
echo "system includedirs filtered out of --cflags: $(pkg-config --variable=pc_system_includedirs pkg-config 2>&1)"
echo "system libdirs filtered out of --libs:      $(pkg-config --variable=pc_system_libdirs pkg-config 2>&1)"
echo "--- .pc files pkg-config can see that mention ssl/crypto/curl/zlib/zstd"
pkg-config --list-all 2>&1 | grep -i -E 'openssl|libssl|libcrypto|curl|zlib|zstd' || echo "(none)"
for m in openssl libssl libcrypto; do
    echo "--- pkg-config module: $m"
    if pkg-config --exists "$m" 2>/dev/null; then
        echo "version : $(pkg-config --modversion "$m")"
        echo "file    : $(pkg-config --variable=pcfiledir "$m")/$m.pc"
        echo "cflags  : $(pkg-config --cflags "$m")"
        echo "libs    : $(pkg-config --libs "$m")"
        echo "static  : $(pkg-config --static --cflags --libs "$m")"
    else
        echo "not found"
    fi
done

section "every openssl.pc / libssl.pc / libcrypto.pc on disk (outside the checkout)"
find /usr /opt /Library /Applications "$HOME" -xdev \
    \( -name openssl.pc -o -name libssl.pc -o -name libcrypto.pc \) \
    -not -path '*/librdkafka/*' 2>/dev/null

section "every opensslv.h on disk (outside the checkout), with its version"
find /usr /opt /Library /Applications "$HOME" \
    -name opensslv.h -not -path '*/librdkafka/*' 2>/dev/null | head -60 | while read -r f; do
    echo "$f"
    grep -E '^[[:space:]]*#[[:space:]]*define[[:space:]]+OPENSSL_VERSION_(STR|MAJOR|MINOR|PATCH)[[:space:]]|OPENSSL_VERSION_TEXT' "$f" | head -6 | sed 's/^/    /'
done

section "every libcrypto / libssl library on disk (outside the checkout)"
find /usr /opt /Library /Applications "$HOME" \
    \( -name 'libcrypto*' -o -name 'libssl*' \) \
    -not -path '*/librdkafka/*' -not -path '*/dyld/*' 2>/dev/null | head -60

section "curl on the agent"
command -v -a curl curl-config 2>/dev/null
curl --version 2>&1 | head -2

bash "$(dirname "$0")/diag-include-order.sh"

section "done"
