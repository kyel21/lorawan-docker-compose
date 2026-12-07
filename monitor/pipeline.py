#!/usr/bin/env python3
"""pipeline.py - MQTT -> chuan hoa (decode.py) -> Elasticsearch.

Luong:  MQTT (application + gateway) -> hang doi -> decode.normalise()
        -> (tuy chon) plugin phat hien -> _bulk vao Elasticsearch.

Chay live (lab local):
    python pipeline.py
Chay lai tu file (khong can MQTT):
    python pipeline.py --replay raw.jsonl
Chi xem, khong ghi ES:
    python pipeline.py --replay raw.jsonl --dry-run

Cau hinh bang tham so hoac bien moi truong:
    MQTT_HOST (localhost) MQTT_PORT (1883) MQTT_USER MQTT_PASS
    ES_URL (http://127.0.0.1:9200)
    LAB_SCENARIO, LAB_RUN_ID  -> gan nhan vao moi su kien (labels.*)

Plugin cho Detection Engine (nguoi D): --plugin ten_module
    module can co ham  handle(event: dict) -> list[dict]  tra ve cac canh bao;
    canh bao duoc ghi vao index lorawan-alerts-YYYY.MM.DD.
"""
import argparse
import base64
import importlib
import json
import os
import queue
import signal
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

import decode

EVENT_INDEX = "lorawan-norm-events"
ALERT_INDEX = "lorawan-alerts"
TOPICS = ["application/+/device/+/event/+", "+/gateway/+/event/+"]

KW = {"type": "keyword"}
EVENT_MAPPING = {"properties": {
    "@timestamp": {"type": "date"}, "sniff_ts": {"type": "keyword"},
    "source": KW, "event_type": KW, "topic": KW, "event_id": KW, "dedup_id": KW,
    "gateway_id": KW, "application_id": KW, "downlink_id": {"type": "long"},
    "ack_status": {"type": "integer"},
    "device": {"properties": {"name": KW, "profile": KW}},
    "rx": {"properties": {"rssi": {"type": "float"}, "snr": {"type": "float"},
                          "crc_status": KW, "uplink_id": {"type": "long"}}},
    "tx": {"properties": {"frequency": {"type": "long"}}},
    "lorawan": {"properties": {
        "mtype": KW, "major": {"type": "integer"}, "dev_eui": KW, "dev_addr": KW,
        "join_eui": KW, "dev_nonce": {"type": "long"}, "mic": KW,
        "fcnt": {"type": "long"}, "fcnt16": {"type": "long"}, "fcnt_down": {"type": "long"},
        "fport": {"type": "integer"}, "fopts_len": {"type": "integer"},
        "frm_payload_len": {"type": "integer"}, "phy_len": {"type": "integer"},
        "confirmed": {"type": "boolean"}, "adr": {"type": "boolean"},
        "ack": {"type": "boolean"}, "dr": {"type": "integer"}, "error": KW}},
    "log": {"properties": {"level": KW, "code": KW,
                           "description": {"type": "text", "fields": {"raw": KW}},
                           "context": {"type": "object", "dynamic": True}}},
    "labels": {"properties": {"scenario": KW, "run_id": KW}},
}}


# Alert: cac truong dung de loc/thong ke tren Kibana de la keyword, con lai de dynamic.
ALERT_MAPPING = {"dynamic": True, "properties": {
    "@timestamp": {"type": "date"}, "timestamp": {"type": "date"},
    "alert_id": KW, "event_id": KW, "dev_eui": KW,
    "rule": KW, "rule_id": KW, "rule_name": KW, "severity": KW, "status": KW,
    "reasons": {"type": "text", "fields": {"raw": KW}},
    "labels": {"properties": {"scenario": KW, "run_id": KW}},
}}

# ------------------------------------------------------------ Elasticsearch
class ES:
    def __init__(self, url, dry_run=False):
        self.url = url.rstrip("/")
        self.dry = dry_run

    def _call(self, method, path, body=None, ndjson=False, timeout=15):
        data = body.encode() if isinstance(body, str) else (
            json.dumps(body).encode() if body is not None else None)
        req = urllib.request.Request(
            self.url + path, data=data, method=method,
            headers={"Content-Type": "application/x-ndjson" if ndjson else "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:
            raise RuntimeError("ES HTTP %d %s: %s" % (e.code, path, e.read()[:300]))

    def setup(self):
        if self.dry:
            return
        for name, mapping in ((EVENT_INDEX, EVENT_MAPPING), (ALERT_INDEX, ALERT_MAPPING)):
            tpl = {"index_patterns": [name + "-*"], "priority": 200,
                   "template": {"settings": {"number_of_shards": 1, "number_of_replicas": 0},
                                "mappings": mapping}}
            self._call("PUT", "/_index_template/" + name, tpl)

    def bulk(self, docs):
        """docs: list[(index, id, doc)] -> list cac doc that bai."""
        if self.dry:
            return []
        lines = []
        for index, _id, doc in docs:
            lines.append(json.dumps({"index": {"_index": index, "_id": _id}}))
            lines.append(json.dumps(doc, ensure_ascii=False))
        res = self._call("POST", "/_bulk?refresh=false", "\n".join(lines) + "\n", ndjson=True)
        failed = []
        if res.get("errors"):
            for item, d in zip(res["items"], docs):
                st = item.get("index", {})
                if st.get("status", 200) >= 300:
                    failed.append((d, st.get("error")))
        return failed


# ---------------------------------------------------------------- pipeline
class Pipeline:
    def __init__(self, es, plugin=None, tap=None, deadletter="deadletter.jsonl",
                 batch=50, flush=2.0, labels=None):
        self.es, self.plugin, self.batch, self.flush = es, plugin, batch, flush
        self.q = queue.Queue(maxsize=10000)
        self.tap = open(tap, "a", encoding="utf-8") if tap else None
        self.dl = open(deadletter, "a", encoding="utf-8")
        self.labels = {k: v for k, v in (labels or {}).items() if v}
        self.stop = threading.Event()
        self.stats = {"in": 0, "ok": 0, "bad": 0, "alerts": 0, "dropped": 0}
        self.worker = threading.Thread(target=self._run, daemon=True)

    def submit(self, topic, payload):
        """Goi tu luong MQTT. payload: bytes."""
        try:
            self.q.put_nowait((topic, payload, datetime.now(timezone.utc).isoformat()))
        except queue.Full:
            self.stats["dropped"] += 1

    def _convert(self, topic, payload, ts):
        try:
            body, fmt = json.loads(payload.decode("utf-8")), "json"
        except Exception:
            body, fmt = base64.b64encode(payload).decode(), "binary"
        rec = {"ts": ts, "topic": topic, "format": fmt, "payload": body}
        ev = decode.normalise(rec, 0)
        if ev is not None and self.labels:
            ev["labels"] = dict(self.labels)
        return ev

    def _dead(self, topic, payload, why):
        self.stats["bad"] += 1
        self.dl.write(json.dumps({"ts": datetime.now(timezone.utc).isoformat(), "topic": topic,
                                  "why": str(why), "payload_b64": base64.b64encode(payload).decode()}) + "\n")
        self.dl.flush()

    def _flush(self, buf):
        if not buf:
            return
        for attempt in range(1, 6):
            try:
                failed = self.es.bulk(buf)
                break
            except Exception as exc:
                print("ES loi (lan %d): %s" % (attempt, exc), file=sys.stderr)
                time.sleep(min(2 ** attempt, 15))
        else:
            for _, _, doc in buf:
                self.dl.write(json.dumps({"why": "es_unavailable", "doc": doc}) + "\n")
            self.dl.flush()
            self.stats["bad"] += len(buf)
            return
        for (idx, _id, doc), err in failed:
            self.dl.write(json.dumps({"why": "es_rejected", "error": err, "doc": doc}) + "\n")
        self.dl.flush()
        self.stats["bad"] += len(failed)
        self.stats["ok"] += len(buf) - len(failed)

    def _run(self):
        buf, last = [], time.monotonic()
        while not (self.stop.is_set() and self.q.empty()):
            try:
                topic, payload, ts = self.q.get(timeout=0.5)
            except queue.Empty:
                topic = None
            if topic is not None:
                self.stats["in"] += 1
                try:
                    ev = self._convert(topic, payload, ts)
                except Exception as exc:
                    self._dead(topic, payload, exc)
                    ev = None
                if ev is not None:
                    day = ev["@timestamp"][:10].replace("-", ".")
                    buf.append((EVENT_INDEX + "-" + day, ev["event_id"], ev))
                    if self.tap:
                        self.tap.write(json.dumps(ev, ensure_ascii=False) + "\n")
                        self.tap.flush()
                    if self.plugin:
                        try:
                            for al in self.plugin.handle(ev) or []:
                                al.setdefault("@timestamp", ev["@timestamp"])
                                al.setdefault("event_id", ev["event_id"])
                                if ev.get("labels"):
                                    al.setdefault("labels", ev["labels"])
                                aid = "%s-%s" % (ev["event_id"], al.get("rule", "x"))
                                buf.append((ALERT_INDEX + "-" + day, aid, al))
                                self.stats["alerts"] += 1
                        except Exception as exc:
                            print("plugin loi:", exc, file=sys.stderr)
            if len(buf) >= self.batch or (buf and time.monotonic() - last >= self.flush):
                self._flush(buf)
                buf, last = [], time.monotonic()
        self._flush(buf)

    def start(self):
        self.worker.start()

    def close(self):
        self.stop.set()
        self.worker.join()
        print("tong ket:", self.stats)


# --------------------------------------------------------------------- main
def run_replay(pl, path):
    with open(path, encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            r = json.loads(line)
            payload = (json.dumps(r["payload"]).encode() if r["format"] == "json"
                       else base64.b64decode(r["payload"]))
            # giu nguyen ts goc cua sniff (gio may, UTC+7) -> doi sang UTC cho su kien gateway
            ts = decode.sniff_time(r["ts"], 7.0).astimezone(timezone.utc).isoformat()
            pl.q.put((r["topic"], payload, ts))


def run_mqtt(pl, host, port, user, pw):
    import paho.mqtt.client as mqtt
    try:
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="lorawan-pipeline", clean_session=False)
    except AttributeError:
        c = mqtt.Client(client_id="lorawan-pipeline", clean_session=False)
    if user:
        c.username_pw_set(user, pw)

    def on_connect(cl, ud, flags, rc, *a):
        print("MQTT connected:", rc)
        for t in TOPICS:
            cl.subscribe(t, qos=1)

    c.on_connect = on_connect
    c.on_message = lambda cl, ud, m: pl.submit(m.topic, bytes(m.payload))
    c.reconnect_delay_set(1, 30)
    c.connect(host, port, 60)
    c.loop_start()
    return c


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mqtt-host", default=os.getenv("MQTT_HOST", "localhost"))
    ap.add_argument("--mqtt-port", type=int, default=int(os.getenv("MQTT_PORT", "1883")))
    ap.add_argument("--es", default=os.getenv("ES_URL", "http://127.0.0.1:9200"))
    ap.add_argument("--replay", help="doc raw.jsonl thay vi MQTT")
    ap.add_argument("--dry-run", action="store_true", help="khong ghi Elasticsearch")
    ap.add_argument("--plugin", help="module phat hien (co ham handle(event))")
    ap.add_argument("--tap", help="ghi them ban sao su kien chuan hoa ra file jsonl")
    ap.add_argument("--deadletter", default="deadletter.jsonl")
    a = ap.parse_args()

    plugin = importlib.import_module(a.plugin) if a.plugin else None
    es = ES(a.es, a.dry_run)
    es.setup()
    pl = Pipeline(es, plugin, a.tap, a.deadletter,
                  labels={"scenario": os.getenv("LAB_SCENARIO"), "run_id": os.getenv("LAB_RUN_ID")})
    pl.start()
    if a.replay:
        run_replay(pl, a.replay)
        while not pl.q.empty():
            time.sleep(0.2)
        pl.close()
        return
    client = run_mqtt(pl, a.mqtt_host, a.mqtt_port, os.getenv("MQTT_USER"), os.getenv("MQTT_PASS"))
    signal.signal(signal.SIGINT, lambda *_: pl.stop.set())
    print("Dang chay. Ctrl+C de dung.")
    while not pl.stop.is_set():
        time.sleep(10)
        print("thong ke:", pl.stats)
    client.loop_stop()
    pl.close()


if __name__ == "__main__":
    main()
