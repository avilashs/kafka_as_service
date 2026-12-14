#!/usr/bin/env python3
"""Minimal Azure Blob client for the tiered storage spike: create a container, list what is in it. Standard library
only (SharedKey signing), meant for the Azurite emulator and its public development account; it is a test helper,
not part of the platform.

  blob.py create <container>     create the container (already existing is fine)
  blob.py stat   <container>     print "<blob count> <total bytes>"
  blob.py delete <container>     delete the container

Environment: AZURITE_URL (default http://127.0.0.1:10000/devstoreaccount1), AZURITE_ACCOUNT, AZURITE_KEY.
"""
import base64, datetime, hashlib, hmac, os, sys, urllib.error, urllib.parse, urllib.request
import xml.etree.ElementTree as ET

BASE = os.environ.get("AZURITE_URL", "http://127.0.0.1:10000/devstoreaccount1").rstrip("/")
ACCOUNT = os.environ.get("AZURITE_ACCOUNT", "devstoreaccount1")
# the public development key of the storage emulators, documented by Microsoft
KEY = os.environ.get("AZURITE_KEY", "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==")
VERSION = "2021-08-06"


def request(method, path, query=None):
    query = query or {}
    url = BASE + path + ("?" + urllib.parse.urlencode(query) if query else "")
    date = datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT")
    headers = {"x-ms-date": date, "x-ms-version": VERSION}
    canon_headers = "".join(f"{k}:{v}\n" for k, v in sorted(headers.items()))
    # path-style addressing on the emulator: the account name is part of the URL path and of the signed resource
    resource = "/" + ACCOUNT + urllib.parse.urlparse(BASE).path + path
    canon_resource = resource + "".join(f"\n{k}:{query[k]}" for k in sorted(query))
    to_sign = "\n".join([method, "", "", "", "", "", "", "", "", "", "", "", canon_headers + canon_resource])
    sig = base64.b64encode(hmac.new(base64.b64decode(KEY), to_sign.encode(), hashlib.sha256).digest()).decode()
    headers["Authorization"] = f"SharedKey {ACCOUNT}:{sig}"
    req = urllib.request.Request(url, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def main(argv):
    if len(argv) != 3 or argv[1] not in ("create", "stat", "delete"):
        print(__doc__, file=sys.stderr)
        return 2
    cmd, container = argv[1], argv[2]
    path = "/" + container
    if cmd == "create":
        status, body = request("PUT", path, {"restype": "container"})
        if status not in (201, 409):
            print(f"create {container}: HTTP {status} {body[:200]!r}", file=sys.stderr)
            return 1
        print(f"container {container}: " + ("created" if status == 201 else "already exists"))
        return 0
    if cmd == "delete":
        status, body = request("DELETE", path, {"restype": "container"})
        return 0 if status in (202, 404) else 1
    count = total = 0
    marker = ""
    while True:
        q = {"restype": "container", "comp": "list"}
        if marker:
            q["marker"] = marker
        status, body = request("GET", path, q)
        if status == 404:
            print("0 0")
            print(f"container {container} does not exist", file=sys.stderr)
            return 0
        if status != 200:
            print(f"list {container}: HTTP {status} {body[:200]!r}", file=sys.stderr)
            return 1
        root = ET.fromstring(body)
        for b in root.iter("Blob"):
            count += 1
            total += int(b.findtext("./Properties/Content-Length") or 0)
        marker = root.findtext("NextMarker") or ""
        if not marker:
            break
    print(count, total)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
