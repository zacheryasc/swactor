# Build from the repository root after: cargo build --locked --profile switchboard-dist -p switchboard --bin switchboard
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        bash bubblewrap ca-certificates libgcc-s1 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home --shell /bin/bash switchboard \
    && install -d -m 0700 -o switchboard -g switchboard /var/lib/switchboard
WORKDIR /opt/switchboard
COPY --chmod=0755 target/switchboard-dist/switchboard ./switchboard
COPY target/switchboard-dist/bootstrap.json ./bootstrap.json
ENV TERM=xterm-256color LANG=C.UTF-8 XDG_DATA_HOME=/var/lib/switchboard
USER switchboard
WORKDIR /home/switchboard
ENTRYPOINT ["/opt/switchboard/switchboard"]
CMD ["--state", "/var/lib/switchboard/state", "--name", "linux-demo", "--shell", "/bin/bash", "--dashboard-port", "0"]
