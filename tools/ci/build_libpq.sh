#!/bin/bash

# Build a modern version of libpq and depending libs from source on Centos 5,
# Rocky Linux, Alpine or macOS

set -euo pipefail

dir="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

# The versions of the libraries. Note: the hash of this file is the key of the
# cache used by the CI. If you change how the libraries are built, add an entry
# to the list in the file, in order to refresh the cache.
source "${dir}/libpq.env"

postgres_version="${LIBPQ_VERSION}"
openssl_version="${OPENSSL_VERSION}"
krb5_version="${KRB5_VERSION}"
ldap_version="${OPENLDAP_VERSION}"

export LIBPQ_BUILD_PREFIX=${LIBPQ_BUILD_PREFIX:-/tmp/libpq.build}

case "$(uname)" in
    Darwin)
        ID=macos
        library_suffix=dylib
        ;;

    Linux)
        source /etc/os-release
        library_suffix=so
        ;;

    *)
        echo "$0: unexpected Operating system: '$(uname)'" >&2
        exit 1
        ;;
esac

# Install packages required for test and wheels build, regardless of whether
# we will build the libpq or not.
case "$ID" in
    alpine)
        apk add --no-cache tzdata krb5-libs
        ;;
esac

if [[ -f "${LIBPQ_BUILD_PREFIX}/lib/libpq.${library_suffix}" ]]; then
    echo "libpq already available: build skipped" >&2
    exit 0
fi

# Install packages required to build the libpq.
case "$ID" in
    centos | almalinux | rocky)
        yum update -y
        yum install -y bison flex cyrus-sasl-devel keyutils-libs-devel \
            pam-devel perl perl-IPC-Cmd perl-Time-Piece zlib-devel
        ;;

    alpine)
        apk upgrade
        apk add --no-cache flex krb5-dev linux-pam-dev openldap-dev \
            openssl-dev zlib-dev
        ;;

    macos)
        brew install automake cyrus-sasl libtool m4
        # If available, libpq seemingly insists on linking against homebrew's
        # openssl no matter what so remove it. Since homebrew's curl depends on
        # it, force use of system curl.
        brew uninstall --force --ignore-dependencies openssl gettext curl
        if [ -z "${MACOSX_ARCHITECTURE:-}" ]; then
            MACOSX_ARCHITECTURE="$(uname -m)"
        fi
        # Set the deployment target to be <= to that of the oldest supported Python version.
        # e.g. https://www.python.org/downloads/release/python-380/
        if [ "$MACOSX_ARCHITECTURE" == "x86_64" ]; then
            export MACOSX_DEPLOYMENT_TARGET=10.9
        else
            export MACOSX_DEPLOYMENT_TARGET=11.0
        fi
        ;;

    *)
        echo "$0: unexpected Linux distribution: '$ID'" >&2
        exit 1
        ;;
esac


if [ "$ID" == "macos" ]; then
    make_configure_standard_flags=( \
        --prefix=${LIBPQ_BUILD_PREFIX} \
        "CPPFLAGS=-I${LIBPQ_BUILD_PREFIX}/include/ -arch $MACOSX_ARCHITECTURE" \
        "LDFLAGS=-L${LIBPQ_BUILD_PREFIX}/lib -arch $MACOSX_ARCHITECTURE" \
    )
else
    make_configure_standard_flags=( \
        --prefix=${LIBPQ_BUILD_PREFIX} \
        CPPFLAGS=-I${LIBPQ_BUILD_PREFIX}/include/ \
        "LDFLAGS=-L${LIBPQ_BUILD_PREFIX}/lib -L${LIBPQ_BUILD_PREFIX}/lib64" \
    )
fi

if [ "$ID" == "centos" ] || [ "$ID" == "rocky" ] || [ "$ID" == "almalinux" ]|| [ "$ID" == "macos" ]; then
  # OpenSSL installs into lib64 on some 64 bits Linux platforms.
  if [[ ! -f "${LIBPQ_BUILD_PREFIX}/lib/libssl.${library_suffix}" \
        && ! -f "${LIBPQ_BUILD_PREFIX}/lib64/libssl.${library_suffix}" ]]; then

    # Build openssl if needed
    openssl_tag="openssl-${openssl_version}"
    openssl_dir="openssl-${openssl_tag}"
    if [ ! -d "${openssl_dir}" ]; then
        curl -fsSL --retry 5 --retry-delay 10 \
            https://github.com/openssl/openssl/archive/${openssl_tag}.tar.gz \
            | tar xzf -

        pushd "${openssl_dir}"

        # Use a non-existing directory, not writable by unprivileged users, as
        # OPENSSLDIR, so that no openssl.cnf or certificate is loaded from
        # there. Don't use /etc/ssl either: the system openssl.cnf may be
        # meant for a different OpenSSL build (see #1476).
        options=(--prefix=${LIBPQ_BUILD_PREFIX} \
            --openssldir=/usr/lib/psycopg-openssl \
            zlib -fPIC shared)
        # Don't generate unwind tables for the libraries used by libpq (but
        # not for the libpq itself): they are a large part of the wheels, and
        # losing tracebacks and profiles inside the crypto/kerberos/ldap
        # libraries is acceptable. Linux only: macOS uses a different unwind
        # format.
        if [ "$ID" != "macos" ]; then
            options+=(-fno-asynchronous-unwind-tables -fno-unwind-tables)
        fi
        if [ -z "${MACOSX_ARCHITECTURE:-}" ]; then
            ./config ${options[*]}
        else
            ./config "darwin64-$MACOSX_ARCHITECTURE-cc" ${options[*]}
        fi

        make -s depend
        # Don't look up engines and modules under the build prefix at
        # runtime, as it is in /tmp. This only affects the compiled-in
        # paths: `make install_sw` still installs under the prefix.
        make -s \
            ENGINESDIR=/usr/lib/psycopg-openssl/engines-3 \
            MODULESDIR=/usr/lib/psycopg-openssl/ossl-modules
    else
        pushd "${openssl_dir}"
    fi

    # Install openssl
    make install_sw
    popd

  fi
fi


if [ "$ID" == "centos" ] || [ "$ID" == "rocky" ] || [ "$ID" == "almalinux" ]|| [ "$ID" == "macos" ]; then
  if [[ ! -f "${LIBPQ_BUILD_PREFIX}/lib/libkrb5.${library_suffix}" ]]; then

    # Build kerberos if needed. On Linux the system one may link to another
    # OpenSSL, which would be bundled too.
    krb5_series="$(echo "${krb5_version}" | cut -d. -f1,2)"
    krb5_dir="krb5-${krb5_version}/src"
    krb5_destdir="$(pwd)/krb5-${krb5_version}-install"
    krb5_libdir=/usr/lib/psycopg-krb5
    if [ ! -d "${krb5_dir}" ]; then
        curl -fsSL --retry 5 --retry-delay 10 \
            "https://kerberos.org/dist/krb5/${krb5_series}/krb5-${krb5_version}.tar.gz" \
            | tar xzf -

        pushd "${krb5_dir}"

        # Don't compile in paths under the build prefix, in /tmp. The libdir
        # is also the plugins dir: use a non-existing one. Same for the
        # sysconfdir (for gss/mech, see #1476) on macOS; Linux uses /etc.
        options=(--prefix=/usr --localstatedir=/var \
            --libdir=${krb5_libdir} --disable-nls)
        if [ "$ID" == "macos" ]; then
            options+=(--sysconfdir=${krb5_libdir} \
                "CPPFLAGS=-arch $MACOSX_ARCHITECTURE" \
                "LDFLAGS=-arch $MACOSX_ARCHITECTURE")
        else
            # No unwind tables: see the OpenSSL build.
            options+=(--sysconfdir=/etc --with-keyutils \
                "CFLAGS=-O2 -fno-asynchronous-unwind-tables -fno-unwind-tables")
        fi
        ./configure "${options[@]}"
        make -s
    else
        pushd "${krb5_dir}"
    fi

    make install DESTDIR="${krb5_destdir}"
    mkdir -p "${LIBPQ_BUILD_PREFIX}/lib" "${LIBPQ_BUILD_PREFIX}/include"
    cp -a "${krb5_destdir}${krb5_libdir}/"*.${library_suffix}* \
        "${LIBPQ_BUILD_PREFIX}/lib/"
    cp -a "${krb5_destdir}/usr/include/." "${LIBPQ_BUILD_PREFIX}/include/"

    # On macOS, fix the install names, which contain the libdir.
    if [ "$ID" == "macos" ]; then
        for f in "${krb5_destdir}${krb5_libdir}/"*.dylib; do
            [ -L "$f" ] && continue
            lib="${LIBPQ_BUILD_PREFIX}/lib/${f##*/}"
            install_name_tool -id "$lib" "$lib"
            for dep in $(otool -L "$lib" | awk 'NR > 1 {print $1}' \
                    | grep "^${krb5_libdir}/"); do
                install_name_tool -change "$dep" \
                    "${LIBPQ_BUILD_PREFIX}/lib/${dep##*/}" "$lib"
            done
            codesign --force -s - "$lib"
        done
    fi
    popd

  fi
fi


if [ "$ID" == "centos" ] || [ "$ID" == "rocky" ] || [ "$ID" == "almalinux" ]|| [ "$ID" == "macos" ]; then
  if [[ ! -f "${LIBPQ_BUILD_PREFIX}/lib/libldap.${library_suffix}" ]]; then

    # Build openldap if needed
    ldap_tag="${ldap_version}"
    ldap_dir="openldap-${ldap_tag}"
    if [ ! -d "${ldap_dir}" ]; then
        curl -fsSL --retry 5 --retry-delay 10 \
            https://www.openldap.org/software/download/OpenLDAP/openldap-release/openldap-${ldap_tag}.tgz \
            | tar xzf -

        pushd "${ldap_dir}"

        options=("${make_configure_standard_flags[@]}" \
            --enable-backends=no --enable-null)
        if [ "$ID" != "macos" ]; then
            # No unwind tables: see the OpenSSL build.
            options+=( \
                "CFLAGS=-O2 -fno-asynchronous-unwind-tables -fno-unwind-tables")
        fi
        ./configure "${options[@]}"

        make -s depend
        make -s -C libraries/liblutil/
        make -s -C libraries/liblber/
        make -s -C libraries/libldap/
    else
        pushd "${ldap_dir}"
    fi

    # Install openldap
    make -C libraries/liblber/ install
    make -C libraries/libldap/ install
    make -C include/ install
    chmod +x ${LIBPQ_BUILD_PREFIX}/lib/{libldap,liblber}*.${library_suffix}*
    popd

  fi
fi


# Build libpq if needed
postgres_tag="REL_${postgres_version//./_}"
postgres_dir="postgres-${postgres_tag}"
if [ ! -d "${postgres_dir}" ]; then
    curl -fsSL --retry 5 --retry-delay 10 \
        https://github.com/postgres/postgres/archive/${postgres_tag}.tar.gz \
        | tar xzf -

    pushd "${postgres_dir}"

    # Change the gssencmode default to 'disable' to avoid various troubles
    # related to unwanted GSSAPI interaction. See #1136.
    patch -f -p1 <<HERE
diff --git a/src/interfaces/libpq/fe-connect.c b/src/interfaces/libpq/fe-connect.c
index 454d2ea3fb7..52c64ba3292 100644
--- a/src/interfaces/libpq/fe-connect.c
+++ b/src/interfaces/libpq/fe-connect.c
@@ -132,7 +132,7 @@ static int	ldapServiceLookup(const char *purl, PQconninfoOption *options,
 #define DefaultSSLNegotiation	"postgres"
 #ifdef ENABLE_GSS
 #include "fe-gssapi-common.h"
-#define DefaultGSSMode "prefer"
+#define DefaultGSSMode "disable"
 #else
 #define DefaultGSSMode "disable"
 #endif
HERE

    if [ "$ID" != "macos" ]; then
        # Match the default unix socket dir default with what defined on Ubuntu and
        # Red Hat, which seems the most common location
        sed -i 's|#define DEFAULT_PGSOCKET_DIR .*'\
'|#define DEFAULT_PGSOCKET_DIR "/var/run/postgresql"|' \
            src/include/pg_config_manual.h
    fi

    export LD_LIBRARY_PATH="${LIBPQ_BUILD_PREFIX}/lib:${LIBPQ_BUILD_PREFIX}/lib64"

    ./configure "${make_configure_standard_flags[@]}" --sysconfdir=/etc/postgresql-common \
        --with-gssapi --with-openssl --with-pam --with-ldap \
        --without-readline --without-icu
    make -s -C src/interfaces/libpq
    make -s -C src/bin/pg_config
    make -s -C src/include
else
    pushd "${postgres_dir}"
fi

# Install libpq
make -C src/interfaces/libpq install
make -C src/bin/pg_config install
make -C src/include install
popd

find ${LIBPQ_BUILD_PREFIX} -name \*.${library_suffix}.\* -type f -exec strip --strip-unneeded {} \;
