#!/bin/bash
#
# DIAGNOSTIC ONLY, do not merge.
#
# Question: on this agent, which way of putting a directory on the include path
# beats the compiler's implicit /usr/local/include (where Homebrew links its
# OpenSSL headers)?
#
# curl's configure rewrites every -I in CPPFLAGS/CFLAGS to -isystem, so the
# bundled include dir reaches the compiler as -isystem. This builds a stand-in
# "bundled" include dir holding a stub openssl/opensslv.h and checks, for each
# spelling, whether the stub or some other opensslv.h is the one that is found.
# Read-only apart from a temp dir.

set +e

section() { printf '\n\n################ %s ################\n' "$*"; }

T=$(mktemp -d)
B=$T/bundled/include
mkdir -p "$B/openssl"
printf '#define OPENSSL_VERSION_NUMBER 0x305000a0L\n' > "$B/openssl/opensslv.h"

section "what is at /usr/local/include/openssl on this agent"
ls -ld /usr/local/include/openssl 2>&1
ls -l /usr/local/include/openssl/opensslv.h 2>&1

for CC in clang gcc; do
    command -v "$CC" >/dev/null 2>&1 || continue
    section "$CC: $("$CC" --version 2>&1 | head -1)"

    echo "--- search order with: -isystem <bundled>"
    "$CC" -E -v -isystem "$B" -x c /dev/null 2>&1 |
        sed -n '/search starts here/,/End of search list/p' | sed "s|$T|<tmp>|g"
    echo "--- search order with: -I <bundled>"
    "$CC" -E -v -I "$B" -x c /dev/null 2>&1 |
        sed -n '/search starts here/,/End of search list/p' | sed "s|$T|<tmp>|g"
    echo "--- search order with: CPATH=<bundled>"
    CPATH="$B" "$CC" -E -v -x c /dev/null 2>&1 |
        sed -n '/search starts here/,/End of search list/p' | sed "s|$T|<tmp>|g"

    echo
    echo "--- which opensslv.h is used (BUNDLED = the stub, FOREIGN = something else)"
    probe() {
        local label=$1; shift
        local envs=() flags=()
        for a in "$@"; do
            case "$a" in
                *=*) envs+=("$a") ;;
                *)   flags+=("$a") ;;
            esac
        done
        local got
        got=$(echo '#include <openssl/opensslv.h>' |
              env "${envs[@]}" "$CC" -E -H "${flags[@]}" -x c - 2>&1 >/dev/null |
              grep -a -E '^\.+ .*opensslv\.h' | head -1 | sed 's/^\.* //')
        if [[ -z $got ]]; then
            printf '  %-34s -> NOT FOUND\n' "$label"
        elif [[ $got == "$B"/* ]]; then
            printf '  %-34s -> BUNDLED\n' "$label"
        else
            printf '  %-34s -> FOREIGN: %s\n' "$label" "$got"
        fi
    }
    probe "-isystem B"                  -isystem "$B"
    probe "-I B"                        -I "$B"
    probe "-isystem B -I B"             -isystem "$B" -I "$B"
    probe "CPATH=B"                     CPATH="$B"
    probe "C_INCLUDE_PATH=B"            C_INCLUDE_PATH="$B"
    probe "-isystem B, CPATH=B"         -isystem "$B" CPATH="$B"
    probe "-nostdlibinc -isystem B"     -nostdlibinc -isystem "$B"
    probe "(nothing)"                   X_UNUSED=1
done

rm -rf "$T"
echo
echo "include-order experiment done"
