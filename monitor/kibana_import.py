#!/usr/bin/env python3
"""Nhap dashboard LoRaWAN SIEM (kibana/lorawan_siem.ndjson) vao Kibana khong can docker.

    python kibana_import.py --kibana http://localhost:5601
(Kibana bat bao mat: them --user va --password.)
"""
import argparse, base64, os, urllib.request, urllib.error, uuid

HERE = os.path.dirname(os.path.abspath(__file__))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kibana", default="http://localhost:5601")
    ap.add_argument("--file", default=os.path.join(HERE, "kibana", "lorawan_siem.ndjson"))
    ap.add_argument("--user")
    ap.add_argument("--password")
    a = ap.parse_args()
    boundary = uuid.uuid4().hex
    data = open(a.file, "rb").read()
    body = (("--%s\r\nContent-Disposition: form-data; name=\"file\"; filename=\"lorawan_siem.ndjson\"\r\n"
             "Content-Type: application/ndjson\r\n\r\n" % boundary).encode()
            + data + ("\r\n--%s--\r\n" % boundary).encode())
    h = {"kbn-xsrf": "true", "Content-Type": "multipart/form-data; boundary=" + boundary}
    if a.user:
        h["Authorization"] = "Basic " + base64.b64encode(
            ("%s:%s" % (a.user, a.password or "")).encode()).decode()
    req = urllib.request.Request(a.kibana.rstrip("/") + "/api/saved_objects/_import?overwrite=true",
                                 data=body, headers=h, method="POST")
    try:
        print(urllib.request.urlopen(req, timeout=30).read().decode()[:300])
        print("OK: da nhap dashboard LoRaWAN SIEM")
    except urllib.error.HTTPError as e:
        print("LOI HTTP %d: %s" % (e.code, e.read()[:300]))
    except Exception as e:
        print("LOI:", e)


if __name__ == "__main__":
    main()
