#!/usr/bin/env bash
set -u

if ! mkdir /run/myelin_entrypoint.lock 2>/dev/null; then
    echo "myelin-entrypoint: already running (lock held); parking" >&2
    exec python3 -c 'import signal; signal.pause()'
fi

mkdir -p /root/.ssh && chmod 700 /root/.ssh
: > /root/.ssh/authorized_keys
if [ -n "${PUBLIC_KEY:-}" ]; then printf '%s\n' "$PUBLIC_KEY" >> /root/.ssh/authorized_keys; fi
if [ -n "${SSH_PUBLIC_KEY:-}" ]; then printf '%s\n' "$SSH_PUBLIC_KEY" >> /root/.ssh/authorized_keys; fi
if [ -f /etc/myelin_deploy_key.pub ]; then cat /etc/myelin_deploy_key.pub >> /root/.ssh/authorized_keys; fi
chmod 600 /root/.ssh/authorized_keys

if [ ! -s /root/.ssh/authorized_keys ]; then
    echo "myelin-entrypoint: WARNING no SSH public key found (PUBLIC_KEY/SSH_PUBLIC_KEY unset, no baked key); SSH will reject logins" >&2
fi

mkdir -p /run/sshd /var/log /var/cache/myelin-models
ssh-keygen -A 2>/dev/null || true
if ! /usr/sbin/sshd -e; then
    echo "myelin-entrypoint: sshd failed to start" >&2
    exit 1
fi
echo "myelin-entrypoint: sshd up on :22" >&2

# The provider adapter may request one authenticated startup invalidation.
# No polling: a later connection result or provider notification owns recovery.
if [ -n "${MYELIN_VASTAI_READY_URL:-}${MYELIN_VASTAI_READY_TOKEN:-}" ]; then
    python3 - <<'PY'
import os
import sys
import urllib.parse
import urllib.request

url = os.environ.get("MYELIN_VASTAI_READY_URL", "")
token = os.environ.get("MYELIN_VASTAI_READY_TOKEN", "")
parsed = urllib.parse.urlsplit(url)
if parsed.scheme != "https" or not parsed.hostname or parsed.username or not token:
    print("myelin-entrypoint: invalid provider readiness callback configuration", file=sys.stderr)
    sys.exit(1)
request = urllib.request.Request(
    url, data=b"{}", method="POST",
    headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
)
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None
try:
    with urllib.request.build_opener(NoRedirect).open(request) as response:
        if not 200 <= response.status < 300:
            raise RuntimeError("callback rejected")
except Exception as error:
    print("myelin-entrypoint: provider readiness callback failed (" + type(error).__name__ + ")", file=sys.stderr)
    sys.exit(1)
PY
    callback_status=$?
    unset MYELIN_VASTAI_READY_URL MYELIN_VASTAI_READY_TOKEN
    if [ "$callback_status" -ne 0 ]; then
        echo "myelin-entrypoint: readiness delivery failed; SSH remains available for recovery" >&2
    fi
fi

NODE_LOG=/var/log/myelin-node.log
echo "myelin-entrypoint: launching myelin-node (log -> $NODE_LOG)" >&2
set -o pipefail
/usr/local/bin/myelin-node "$@" 2>&1 | tee "$NODE_LOG"
code=${PIPESTATUS[0]}

echo "myelin-entrypoint: myelin-node exited with code $code; NOT restarting (node held for postmortem)" >&2
echo "myelin-entrypoint: --- last 80 lines of $NODE_LOG ---" >&2
tail -n 80 "$NODE_LOG" >&2 || true
exec python3 -c 'import signal; signal.pause()'
