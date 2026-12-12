FROM debian:trixie-slim
# A second real client for interoperability, never installed as the default.
RUN set -eux; \
    apt-get update; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      ansible-core bubblewrap ca-certificates chromium-headless-shell conntrack curl \
      git iproute2 iptables iputils-ping openssh-client openssh-server openssh-sftp-server \
      openssl procps python3 rsync tar tmux util-linux vim xauth x11-utils xvfb; \
    rm -f /etc/ssh/ssh_host_*; \
    echo 'deb http://deb.debian.org/debian bookworm main' > /etc/apt/sources.list.d/bookworm.list; \
    apt-get update; cd /tmp; apt-get download openssh-client/bookworm; \
    dpkg-deb -x openssh-client*.deb old; cp old/usr/bin/ssh /usr/local/bin/oldssh; \
    rm -rf old openssh-client*.deb /var/lib/apt/lists/*; \
    mkdir -p /run/sshd /opt/sb; \
    for user in alice bob carol; do useradd -M -s /bin/sh -p '*' "$user"; done
WORKDIR /opt/sb
