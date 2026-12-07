#!/usr/bin/env python3
"""Tao 2 data view tren Kibana: lorawan-norm-events-* va lorawan-alerts-*.

    python kibana_setup.py --kibana http://localhost:5601
(Neu Kibana bat bao mat, them --user va --password.)
"""
import argparse, base64, json, urllib.request, urllib.error

VIEWS = [("lorawan-events", "lorawan-norm-events-*"), ("lorawan-alerts", "lorawan-alerts-*")]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kibana", default="http://localhost:5601")
    ap.add_argument("--user")
    ap.add_argument("--password")
    a = ap.parse_args()
    h = {"Content-Type": "application/json", "kbn-xsrf": "true"}
    if a.user:
        h["Authorization"] = "Basic " + base64.b64encode(
            ("%s:%s" % (a.user, a.password or "")).encode()).decode()
    for vid, pattern in VIEWS:
        body = {"override": True, "data_view": {
            "id": vid, "name": vid, "title": pattern, "timeFieldName": "@timestamp"}}
        req = urllib.request.Request(a.kibana.rstrip("/") + "/api/data_views/data_view",
                                     data=json.dumps(body).encode(), headers=h, method="POST")
        try:
            urllib.request.urlopen(req, timeout=20).read()
            print("OK  data view %-16s -> %s" % (vid, pattern))
        except urllib.error.HTTPError as e:
            print("LOI data view %s: HTTP %d %s" % (vid, e.code, e.read()[:200]))
        except Exception as e:
            print("LOI data view %s: %s" % (vid, e))


if __name__ == "__main__":
    main()
