#!/usr/bin/env python3
"""decode.py - chuan hoa raw.jsonl (tu sniff.py) thanh events.jsonl.

Khong can thu vien ngoai. Doc 2 loai ban tin:
  * application/.../event/*  (JSON)      -> source = "chirpstack"
  * <region>/gateway/.../event/* (Protobuf) -> source = "gateway"
    Voi gateway "up" giai ma phy_payload LoRaWAN: MType, DevAddr, FCnt16, MIC,
    va voi Join Request: JoinEUI, DevEUI, DevNonce.

Chay:  python decode.py raw.jsonl -o events.jsonl --tz 7
  --tz : gio lech (gio) cua truong "ts" do sniff.py ghi (may o UTC+7 -> 7).
Moi dong ra la 1 su kien chuan, thoi gian @timestamp luon la UTC.
"""
import argparse
import base64
import hashlib
import json
import struct
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone

MTYPES = {0: "JoinRequest", 1: "JoinAccept", 2: "UnconfirmedDataUp",
          3: "UnconfirmedDataDown", 4: "ConfirmedDataUp",
          5: "ConfirmedDataDown", 6: "RejoinRequest", 7: "Proprietary"}


# ---------------------------------------------------------------- protobuf
def _varint(buf, i):
    n = shift = 0
    while True:
        b = buf[i]
        i += 1
        n |= (b & 0x7F) << shift
        shift += 7
        if not b & 0x80:
            return n, i


def parse_pb(buf):
    """Tra ve dict {so_truong: [gia_tri,...]}; gia_tri la int | bytes."""
    out, i = {}, 0
    while i < len(buf):
        key, i = _varint(buf, i)
        field, wire = key >> 3, key & 7
        if wire == 0:
            val, i = _varint(buf, i)
        elif wire == 2:
            ln, i = _varint(buf, i)
            val, i = buf[i:i + ln], i + ln
        elif wire == 5:
            val, i = buf[i:i + 4], i + 4
        elif wire == 1:
            val, i = buf[i:i + 8], i + 8
        else:
            raise ValueError("wire type %d khong ho tro" % wire)
        out.setdefault(field, []).append(val)
    return out


def first(d, f, default=None):
    return d[f][0] if f in d else default


def signed32(n):
    n &= 0xFFFFFFFF
    return n - (1 << 32) if n & 0x80000000 else n


def text(b):
    return b.decode("utf-8", "replace") if isinstance(b, (bytes, bytearray)) else b


# ------------------------------------------------------------------ LoRaWAN
def parse_phy(p):
    """Giai ma PHYPayload (chi phan khong can khoa)."""
    if len(p) < 5:
        return {"error": "phy_payload qua ngan"}
    mtype = p[0] >> 5
    r = {"mtype": MTYPES.get(mtype, str(mtype)), "major": p[0] & 3,
         "mic": p[-4:].hex()}
    if mtype == 0 and len(p) == 23:                     # Join Request
        r["join_eui"] = p[1:9][::-1].hex()
        r["dev_eui"] = p[9:17][::-1].hex()
        r["dev_nonce"] = int.from_bytes(p[17:19], "little")
    elif mtype in (2, 3, 4, 5) and len(p) >= 12:        # data frame
        r["dev_addr"] = p[1:5][::-1].hex()
        fctrl = p[5]
        r["fcnt16"] = int.from_bytes(p[6:8], "little")
        r["fopts_len"] = fctrl & 0x0F
        r["adr"] = bool(fctrl & 0x80)
        r["ack"] = bool(fctrl & 0x20)
        off = 8 + r["fopts_len"]
        if len(p) - 4 > off:
            r["fport"] = p[off]
            r["frm_payload_len"] = len(p) - 4 - off - 1
        r["confirmed"] = mtype in (4, 5)
    r["phy_len"] = len(p)
    return r


# ------------------------------------------------------------------ helpers
def to_utc_iso(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def sniff_time(ts, tz_hours):
    dt = datetime.fromisoformat(ts)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone(timedelta(hours=tz_hours)))
    return dt


def clean(d):
    """Bo cac khoa None / dict rong de ket qua gon."""
    if isinstance(d, dict):
        r = {k: clean(v) for k, v in d.items()}
        return {k: v for k, v in r.items() if v not in (None, {}, [])}
    return d


# ---------------------------------------------------------------- normalise
def norm_application(rec, parts, tz):
    ev = rec["payload"]
    etype = parts[5]
    dev = ev.get("deviceInfo", {})
    rx = (ev.get("rxInfo") or [{}])[0]
    t = ev.get("time")
    ts = to_utc_iso(datetime.fromisoformat(t.replace("Z", "+00:00"))) if t else \
        to_utc_iso(sniff_time(rec["ts"], tz))
    lw = {"dev_eui": parts[3], "dev_addr": ev.get("devAddr"),
          "fcnt": ev.get("fCnt"), "fport": ev.get("fPort"),
          "confirmed": ev.get("confirmed"), "dr": ev.get("dr"),
          "fcnt_down": ev.get("fCntDown")}
    if isinstance(ev.get("data"), str):
        lw["frm_payload_len"] = len(base64.b64decode(ev["data"]))
    out = {
        "@timestamp": ts, "source": "chirpstack", "event_type": etype,
        "device": {"name": dev.get("deviceName"), "profile": dev.get("deviceProfileName")},
        "application_id": parts[1],
        "gateway_id": rx.get("gatewayId") or ev.get("gatewayId"),
        "rx": {"rssi": rx.get("rssi"), "snr": rx.get("snr"),
               "crc_status": rx.get("crcStatus"), "uplink_id": rx.get("uplinkId")},
        "lorawan": lw,
        "dedup_id": ev.get("deduplicationId"),
    }
    if etype == "log":
        c = ev.get("context", {}) or {}
        out["log"] = {"level": ev.get("level"), "code": ev.get("code"),
                      "description": ev.get("description"), "context": c}
        if "dev_nonce" in c:
            try:
                lw["dev_nonce"] = int(c["dev_nonce"])
            except ValueError:
                pass
        lw["join_eui"] = c.get("join_eui")
    return out


def norm_gateway(rec, parts, tz):
    etype = parts[-1]
    raw = base64.b64decode(rec["payload"])
    d = parse_pb(raw)
    out = {"source": "gateway", "event_type": etype, "gateway_id": parts[2]}
    ts = to_utc_iso(sniff_time(rec["ts"], tz))
    if etype == "up":
        phy = first(d, 1, b"")
        out["lorawan"] = parse_phy(phy)
        rx = parse_pb(first(d, 5, b""))
        if rx:
            out["gateway_id"] = text(first(rx, 1, parts[2]))
            out["rx"] = {"uplink_id": first(rx, 2), "rssi": signed32(first(rx, 6, 0)) if 6 in rx else None,
                         "snr": struct.unpack("<f", first(rx, 7))[0] if 7 in rx else None}
        tx = parse_pb(first(d, 2, b""))
        if tx:
            out["tx"] = {"frequency": first(tx, 1)}
    elif etype == "stats":
        t = parse_pb(first(d, 2, b""))
        if 1 in t:
            ts = to_utc_iso(datetime.fromtimestamp(first(t, 1), timezone.utc))
        if 17 in d:
            out["gateway_id"] = text(first(d, 17))
        # dem goi: ten truong chua xac nhan, giu so truong goc
        out["stats"] = {"field_%d" % k: v[0] for k, v in d.items()
                        if k in (5, 6, 7, 8) and isinstance(v[0], int)}
    elif etype == "ack":
        out["downlink_id"] = first(d, 2)
        if 6 in d:
            out["gateway_id"] = text(first(d, 6))
        items = [parse_pb(x) for x in d.get(5, [])]
        out["ack_status"] = [first(i, 1, 0) for i in items]
    out["@timestamp"] = ts
    return out


def normalise(rec, tz):
    topic = rec["topic"]
    parts = topic.split("/")
    if parts[0] == "application" and rec["format"] == "json":
        e = norm_application(rec, parts, tz)
    elif len(parts) >= 5 and parts[1] == "gateway" and rec["format"] != "json":
        e = norm_gateway(rec, parts, tz)
    else:
        return None
    e["topic"] = topic
    e["sniff_ts"] = rec["ts"]
    payload = rec["payload"] if isinstance(rec["payload"], str) else json.dumps(rec["payload"], sort_keys=True)
    e["event_id"] = hashlib.sha256((topic + payload).encode()).hexdigest()[:24]
    return clean(e)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("input", help="raw.jsonl tu sniff.py")
    ap.add_argument("-o", "--output", default="events.jsonl")
    ap.add_argument("--tz", type=float, default=7.0, help="gio lech cua truong ts (mac dinh 7)")
    ap.add_argument("--skip-stats", action="store_true", help="bo qua ban tin gateway stats")
    a = ap.parse_args()

    n_in = n_out = n_bad = 0
    kinds = Counter()
    with open(a.input, encoding="utf-8") as f, open(a.output, "w", encoding="utf-8") as g:
        for line in f:
            if not line.strip():
                continue
            n_in += 1
            try:
                e = normalise(json.loads(line), a.tz)
            except Exception as exc:              # khong lam mat ban tin loi
                n_bad += 1
                print("LOI dong %d: %s" % (n_in, exc), file=sys.stderr)
                continue
            if e is None or (a.skip_stats and e.get("event_type") == "stats"):
                continue
            kinds["%s.%s" % (e["source"], e["event_type"])] += 1
            g.write(json.dumps(e, ensure_ascii=False) + "\n")
            n_out += 1
    print("doc %d dong, ghi %d su kien, loi %d -> %s" % (n_in, n_out, n_bad, a.output))
    for k, v in sorted(kinds.items()):
        print("  %-20s %d" % (k, v))


if __name__ == "__main__":
    main()
