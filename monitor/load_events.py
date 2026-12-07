#!/usr/bin/env python3
"""Nap file su kien da chuan hoa (jsonl) vao Elasticsearch + chay d_adapter de sinh alert.

Dung de co du lieu ve dashboard Kibana khi chua co du lieu tan cong that cua B.

    python load_events.py demo/demo_events.jsonl --es http://localhost:9200 --scenario demo --run r1
"""
import argparse, hashlib, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pipeline as P
import d_adapter


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("events")
    ap.add_argument("--es", default=os.environ.get("ES_URL", "http://localhost:9200"))
    ap.add_argument("--scenario", default="demo")
    ap.add_argument("--run", default="r1")
    a = ap.parse_args()

    es = P.ES(a.es)
    es.setup()
    docs, alerts = [], []
    for line in open(a.events, encoding="utf-8"):
        if not line.strip():
            continue
        ev = json.loads(line)
        ev.setdefault("event_id", hashlib.sha1(line.encode()).hexdigest()[:24])
        ev.setdefault("labels", {"scenario": a.scenario, "run_id": a.run})
        day = ev["@timestamp"][:10].replace("-", ".")
        docs.append((P.EVENT_INDEX + "-" + day, ev["event_id"], ev))
        for al in d_adapter.handle(ev) or []:
            alerts.append((ev, al))
    for al in d_adapter.flush() or []:
        alerts.append((None, al))
    for ev, al in alerts:
        ts = al.get("@timestamp") or al.get("timestamp")
        al.setdefault("@timestamp", ts)
        al.setdefault("labels", {"scenario": a.scenario, "run_id": a.run})
        day = ts[:10].replace("-", ".")
        aid = al.get("alert_id") or "%s-%s" % (al.get("dev_eui"), ts)
        docs.append((P.ALERT_INDEX + "-" + day, aid, al))
    bad = es.bulk(docs)
    print("su kien: %d, alert: %d, loi: %d" % (len(docs) - len(alerts), len(alerts), len(bad or [])))


if __name__ == "__main__":
    main()
