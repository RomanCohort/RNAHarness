"""Run a PowerShell snippet on the dev machine through the site server.

No long-lived tunnel daemon: ProxyCommand opens the server leg per call and
`-W` forwards to the server's 127.0.0.1:2222, which is the reverse tunnel back
to the dev box. PowerShell travels as -EncodedCommand so no quoting survives
the three hops.

Usage:  python qh.py "<powershell>"
"""
import base64
import subprocess
import sys

PROXY = "ssh -o BatchMode=yes -o ConnectTimeout=20 -W %h:%p root@47.79.124.117"
SSH = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=no",
       "-o", "ConnectTimeout=30", "-o", "ProxyCommand=" + PROXY,
       "-p", "2222", "dev@127.0.0.1"]

script = sys.argv[1]
enc = base64.b64encode(script.encode("utf-16-le")).decode()
r = subprocess.run(SSH + [f"powershell -NoProfile -EncodedCommand {enc}"],
                   capture_output=True, timeout=540)
print(r.stdout.decode("utf-8", "replace").strip()[:4000])
err = r.stderr.decode("utf-8", "replace").strip()
if err and "CLIXML" not in err:
    print("STDERR:", err[:600])
