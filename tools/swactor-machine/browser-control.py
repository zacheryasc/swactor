#!/usr/bin/env python3
"""Send one command to a disposable Resources fixture and require its reply."""

import json
import socket
import sys


def main():
    if len(sys.argv) < 3:
        sys.exit(f"usage: {sys.argv[0]} CONTROL_SOCKET COMMAND [ARG ...]")
    path = sys.argv[1]
    command = " ".join(sys.argv[2:]).encode()
    if not command or len(command) >= 1024 or b"\n" in command or b"\r" in command:
        sys.exit("fixture control: expected one command shorter than 1024 bytes")

    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            peer.settimeout(30)
            peer.connect(path)
            peer.sendall(command + b"\n")
            with peer.makefile("rb") as stream:
                line = stream.readline()
            if not line.endswith(b"\n"):
                raise ValueError("closed before a complete reply")
            reply = json.loads(line)
            if not isinstance(reply, dict):
                raise ValueError("expected a JSON object reply")
            if "error" in reply:
                raise ValueError(reply["error"])
    except (OSError, ValueError) as error:
        sys.exit(f"fixture control {path}: {error}; command outcome not confirmed")

    sys.stdout.buffer.write(line)


if __name__ == "__main__":
    main()
