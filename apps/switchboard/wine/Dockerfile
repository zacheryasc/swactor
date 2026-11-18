# Build from the repository root with --platform=linux/amd64.
ARG DEBIAN_IMAGE=debian:trixie-slim
FROM ${DEBIAN_IMAGE} AS wine-build

# Preserve the strict crypto/socket fixes and repair headless console inheritance.
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates curl xz-utils build-essential flex bison \
        gcc-mingw-w64-x86-64 pkg-config \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
RUN curl -fsSL https://dl.winehq.org/wine/source/11.0/wine-11.0.tar.xz -o wine.tar.xz \
    && echo 'c07a6857933c1fc60dff5448d79f39c92481c1e9db5aa628db9d0358446e0701  wine.tar.xz' | sha256sum -c - \
    && tar -xJf wine.tar.xz && rm wine.tar.xz
COPY apps/switchboard/wine/crypt32-strict.patch apps/switchboard/wine/socket-inherit.patch apps/switchboard/wine/headless-console.patch apps/switchboard/wine/conpty-control.patch apps/switchboard/wine/conpty-render.patch /src/patches/
RUN cd wine-11.0 && patch -p1 < ../patches/crypt32-strict.patch \
    && patch -p1 < ../patches/socket-inherit.patch \
    && patch -p1 < ../patches/headless-console.patch \
    && patch --fuzz=0 -p1 < ../patches/conpty-control.patch \
    && patch --fuzz=0 -p1 < ../patches/conpty-render.patch
WORKDIR /build
RUN /src/wine-11.0/configure --enable-win64 --without-x --without-freetype \
    && make -j2 dlls/crypt32/x86_64-windows/crypt32.dll dlls/ws2_32/x86_64-windows/ws2_32.dll \
        dlls/kernelbase/x86_64-windows/kernelbase.dll programs/conhost/x86_64-windows/conhost.exe
COPY apps/switchboard/wine/check-crypto.c apps/switchboard/wine/check-socket.c apps/switchboard/wine/check-headless.c /checks/
RUN x86_64-w64-mingw32-gcc -O2 -Wall -Wextra -o /checks/check-crypto.exe /checks/check-crypto.c -lcrypt32 \
    && x86_64-w64-mingw32-gcc -O2 -Wall -Wextra -o /checks/check-socket.exe /checks/check-socket.c -lws2_32 \
    && x86_64-w64-mingw32-gcc -O2 -Wall -Wextra -Werror -o /checks/check-headless.exe /checks/check-headless.c

FROM ${DEBIAN_IMAGE}

# WineHQ's stable 11.0 package version, including its Debian packaging suffix.
ARG WINE_VERSION=11.0.0.0~trixie-1
ARG DEBIAN_FRONTEND=noninteractive

# Trixie's WineHQ packages still require i386, even for a win64 prefix.
# Source/key instructions: https://gitlab.winehq.org/wine/wine/-/wikis/Debian-Ubuntu
RUN set -eux; \
    test "$(dpkg --print-architecture)" = amd64; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
        ca-certificates curl gpg unzip; \
    install -d -m 0755 /etc/apt/keyrings; \
    curl -fsSL https://dl.winehq.org/wine-builds/winehq.key -o /tmp/winehq.asc; \
    gpg --batch --dearmor --output /etc/apt/keyrings/winehq-archive.key /tmp/winehq.asc; \
    chmod 0644 /etc/apt/keyrings/winehq-archive.key; \
    curl -fsSL \
        https://dl.winehq.org/wine-builds/debian/dists/trixie/winehq-trixie.sources \
        -o /etc/apt/sources.list.d/winehq-trixie.sources; \
    dpkg --add-architecture i386; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
        "winehq-stable=${WINE_VERSION}" \
        "wine-stable=${WINE_VERSION}" \
        "wine-stable-amd64=${WINE_VERSION}" \
        "wine-stable-i386:i386=${WINE_VERSION}" \
        libgnutls30t64 libgssapi-krb5-2; \
    apt-get purge -y --auto-remove gpg; \
    rm -rf /var/lib/apt/lists/* /tmp/winehq.asc

# GnuTLS/Kerberos above retain Wine's TLS/crypto support without GUI recommends.
# Wine 11 removed wine64. These are actual WineHQ ELF binaries, not symlinks
# to Debian's /usr/lib/wine loaders. Child processes must use this same pair.
# wow64 keeps the initial x64 program in the signal-receiving Unix process.
# win64 inserts a 32-bit start.exe intermediary that ignores Windows Ctrl-C.
ENV WINEARCH=wow64 \
    WINEPREFIX=/wine \
    WINELOADER=/opt/wine-stable/bin/wine \
    WINESERVER=/opt/wine-stable/bin/wineserver \
    WINEDEBUG=-all \
    LANG=C.UTF-8 \
    TERM=xterm-256color \
    POWERSHELL_TELEMETRY_OPTOUT=1 \
    POWERSHELL_UPDATECHECK=Off \
    PATH=/opt/wine-stable/bin:${PATH}
ENV WINEDLLOVERRIDES=winemenubuilder.exe=d \
    XDG_RUNTIME_DIR=/run/wine

# Keep Wine's builtin loader and Unix-side modules; replace only matching
# Wine 11.0 PE modules. No native Windows DLL or API interception is needed.
COPY --from=wine-build /build/dlls/crypt32/x86_64-windows/crypt32.dll /opt/wine-stable/lib/wine/x86_64-windows/crypt32.dll
COPY --from=wine-build /build/dlls/ws2_32/x86_64-windows/ws2_32.dll /opt/wine-stable/lib/wine/x86_64-windows/ws2_32.dll
# A CUI child of a headless Unix launch still needs a real CONOUT$ object.
# This keeps all redirected standard handles as pipes; no PTY or GUI is used.
COPY --from=wine-build /build/dlls/kernelbase/x86_64-windows/kernelbase.dll /opt/wine-stable/lib/wine/x86_64-windows/kernelbase.dll
# ConPTY resizing and Ctrl-C use the native console signal/input paths.
COPY --from=wine-build /build/programs/conhost/x86_64-windows/conhost.exe /opt/wine-stable/lib/wine/x86_64-windows/conhost.exe
COPY --from=wine-build /checks/ /opt/wine-checks/
COPY --from=wine-build /src/patches/ /usr/local/share/wine-patches/

# Official portable Windows x64 PowerShell 7.6.6 LTS, including Windows .NET 10
# CoreCLR and PSReadLine. No Linux PowerShell, Wine-Mono or .NET installer.
# Digest: https://github.com/PowerShell/PowerShell/releases/download/v7.6.6/hashes.sha256
# ZIP prerequisites: https://learn.microsoft.com/powershell/scripting/install/install-powershell-on-windows
RUN set -eux; \
    curl -fsSL \
        https://github.com/PowerShell/PowerShell/releases/download/v7.6.6/PowerShell-7.6.6-win-x64.zip \
        -o /tmp/powershell.zip; \
    echo '02fe458be20493fbdf43f61ea20610b811ee6c738ab1676c61b9cfcd1a33c860  /tmp/powershell.zip' | sha256sum -c -; \
    unzip -q /tmp/powershell.zip -d /opt/powershell; \
    chmod -R go-w /opt/powershell; \
    rm /tmp/powershell.zip

# Copy only the public distribution, never the repository's private node keys.
COPY --chown=0:0 target/switchboard-dist/switchboard-windows-x86_64.zip /tmp/switchboard.zip
RUN set -eux; \
    unzip -q /tmp/switchboard.zip -d /opt/switchboard; \
    chmod -R go-w /opt/switchboard; \
    install -d -m 0700 /wine /run/wine; \
    rm /tmp/switchboard.zip

COPY --chmod=0755 apps/switchboard/wine/entrypoint.sh /usr/local/bin/switchboard-wine-entrypoint

# Initialize the prefix at runtime so persistent node state is never baked in.
# Wine and its prefix share the runtime UID; no Windows service is installed.
USER 0:0
WORKDIR /opt/switchboard
# Wine delivers SIGINT to the Windows Ctrl-C handler for graceful node shutdown.
STOPSIGNAL SIGINT
ENTRYPOINT ["/usr/local/bin/switchboard-wine-entrypoint"]
CMD ["/opt/wine-stable/bin/wine", "/opt/switchboard/switchboard.exe", "--shell", "Z:\\opt\\powershell\\pwsh.exe"]
