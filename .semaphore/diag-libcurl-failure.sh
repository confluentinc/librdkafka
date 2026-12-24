#!/bin/bash
#
# DIAGNOSTIC ONLY (temporary CI debugging, do not merge).
#
# Run from the repository root after `./configure --install-deps
# --source-deps-only ...` fails. mklove prints only the first and last 50 lines
# of the bundled libcurl build log, which hides what curl's own configure
# decided about OpenSSL. This prints the relevant parts, and answers the key
# question: which opensslv.h does the compiler find with curl's final flags?

set +e

section() { printf '\n\n################ %s ################\n' "$*"; }

D=mklove/deps/src/libcurl
DEST=mklove/deps/dest

section "bundled OpenSSL that mklove installed"
grep -E 'OPENSSL_VERSION_(STR|MAJOR|MINOR|PATCH)[[:space:]]' "$DEST/usr/include/openssl/opensslv.h" 2>/dev/null | head -5
ls -la "$DEST/usr/lib/pkgconfig" 2>&1
echo "--- bundled openssl.pc"
cat "$DEST/usr/lib/pkgconfig/openssl.pc" 2>&1 | head -20

section "curl's configure: how it picked OpenSSL ($D/_mkl_install.log)"
grep -a -n -i -E 'openssl|pkg-config|PKG_CONFIG|SSL_CPPFLAGS|SSL_LDFLAGS|crypto|HMAC_|convert -I' \
    "$D/_mkl_install.log" 2>&1 | head -120

section "curl's config.log: final flag values"
grep -a -E '^(CC|CFLAGS|CPPFLAGS|LDFLAGS|LIBS|PKG_CONFIG[A-Z_]*|SSL_[A-Z_]*|LIB_OPENSSL|PREFIX_OPENSSL|OPENSSL_[A-Z_]*)=' \
    "$D/config.log" 2>&1 | sed -n '1,60p'

section "curl's config.log: OpenSSL / pkg-config lines"
grep -a -n -i -E 'PKG_CONFIG_LIBDIR is set|pkg-config:|checking for openssl|OpenSSL headers|OPENSSL_VERSION' \
    "$D/config.log" 2>&1 | head -60

section "which opensslv.h does the compiler find with curl's final flags?"
cpp=$(grep -a '^CPPFLAGS=' "$D/config.log" 2>/dev/null | tail -1 | sed "s/^CPPFLAGS=//; s/^'//; s/'\$//")
cfl=$(grep -a '^CFLAGS=' "$D/config.log" 2>/dev/null | tail -1 | sed "s/^CFLAGS=//; s/^'//; s/'\$//")
echo "CPPFLAGS: $cpp"
echo "CFLAGS  : $cfl"
echo "--- header chosen (first match is the one used)"
# shellcheck disable=SC2086
echo '#include <openssl/opensslv.h>' | clang -E -H $cpp $cfl -x c - 2>&1 | grep -a -E 'opensslv\.h' | head -3
echo "--- OPENSSL_VERSION_NUMBER the compiler sees with those flags (3.5.10 = 0x305000a0, 4.1.0 = 0x40100000)"
# shellcheck disable=SC2086
printf '#include <openssl/opensslv.h>\n__VER__ OPENSSL_VERSION_NUMBER\n' | clang -E $cpp $cfl -x c - 2>&1 | grep -a '__VER__' | tail -1

section "does curl's openssl.c reference the OpenSSL >= 4.1 only function?"
grep -n 'OPENSSL_VERSION_NUMBER >= 0x4' "$D/lib/vtls/openssl.c" 2>&1 | head -3

section "last 60 lines of the libcurl build log"
tail -60 "$D/_mkl_install.log" 2>&1

section "done"
