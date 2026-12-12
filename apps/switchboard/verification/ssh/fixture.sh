#!/bin/sh
# Stdin contains only the selected binaries and fixture source, never host state.
set -eu
cd /opt/sb
tar --no-same-owner -xf -
chmod 755 . bin bin/switchboard relay
ln -s /usr/local/bin/oldssh oldssh
for role in ssh scp sftp; do ln bin/switchboard "bin/$role"; done
for u in alice bob carol; do
    install -d -o "$u" -g "$u" -m 700 "/home/$u" "/home/$u/data" "/home/$u/data/switchboard" "/home/$u/.ssh" "/home/$u/runtime"
done
printf '%s\n' '{"version":2,"peers":[],"relay_url":"http://127.0.0.1:3340/","dashboard":{"bind":"127.0.0.1:0"}}' > bin/bootstrap.json
sha256sum bin/switchboard
ssh -V
limit=$1; shift
exec timeout -k 10 "$limit" python3 -u /opt/sb/case.py "$@"
