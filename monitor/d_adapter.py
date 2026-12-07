#!/usr/bin/env python3
"""d_adapter.py - cau noi giua pipeline cua C va Detection Engine cua D.

Doi su kien chuan hoa cua C (lorawan.*, source/event_type) thanh su kien phang ma
detection_engine.py cua D can:
    {timestamp, dev_eui, dev_addr, event_type, fcnt, dev_nonce, result, raw_code}
    event_type: uplink | join_request | join_accept | mic_error | fcnt_error

Logic chinh (can doi chieu voi du lieu thuc khi B co kich ban tan cong):
  * Goi du lieu o gateway chi co DevAddr -> hoc bang DevAddr->DevEUI tu su kien ChirpStack.
  * Moi goi gateway nghe thay duoc cho `grace` giay de xem ChirpStack co chap nhan khong
    (khop theo DevAddr + FCnt16, moi lan chap nhan chi "dung" 1 lan => goi phat lai bi lo ra):
      - duoc chap nhan             -> uplink (fcnt 32-bit cua ChirpStack)
      - bi tu choi, FCnt <= moc cu -> uplink (fcnt uoc luong)  => R1 bat "lap/giam"
      - bi tu choi, FCnt moi hon   -> mic_error (nghi MIC sai)  => R3
      - DevAddr la                 -> unknown_devaddr (engine bo qua, chi de truy vet)
  * Join Request cua gateway -> join_request (co dev_nonce); chirpstack join -> join_accept.
  * Hai gateway nghe cung 1 goi (khac gateway, trong dup_window) chi tinh 1 lan.
  * Log ChirpStack UPLINK_F_CNT_* -> fcnt_error, UPLINK_MIC -> mic_error (neu co tren MQTT).

Dung nhu plugin cua pipeline.py:
    set D_ENGINE_DIR=<thu muc chua detection_engine.py>
    python pipeline.py --plugin d_adapter
Dung theo lo tren file da chuan hoa:
    python d_adapter.py events.jsonl --engine-events engine_events.jsonl --alerts alerts.jsonl
"""
import argparse
import json
import os
import sys
from collections import defaultdict, deque
from datetime import datetime, timezone

LOG_FCNT = {"UPLINK_F_CNT_RESET", "UPLINK_F_CNT_RETRANSMISSION", "UPLINK_F_CNT_DUPLICATE"}
LOG_MIC = {"UPLINK_MIC"}
DATA_UP = {"UnconfirmedDataUp", "ConfirmedDataUp"}


def _t(ev):
    return datetime.fromisoformat(ev["@timestamp"].replace("Z", "+00:00")).timestamp()


def _iso(t):
    return datetime.fromtimestamp(t, tz=timezone.utc).isoformat().replace("+00:00", "Z")


class Adapter:
    def __init__(self, grace=3.0, dup_window=1.0, accept_ttl=30.0, use_logs=True):
        self.grace, self.dup_window, self.accept_ttl, self.use_logs = grace, dup_window, accept_ttl, use_logs
        self.addr2eui = {}
        self.last32 = {}                       # dev_eui -> fcnt 32-bit cao nhat da duoc chap nhan
        self.accepted = defaultdict(deque)     # (dev_addr, fcnt16) -> deque[(t, fcnt32)]
        self.pending = []                      # cac goi du lieu cho quyet dinh
        self.recent = {}                       # khoa goi -> (t, gateway_id), de khu trung
        self.log_mic = {}
        self.derived_mic = {}
        self.stats = defaultdict(int)

    # ------------------------------------------------------------------ helpers
    def _ev(self, t, dev, typ, **kw):
        self.stats[typ] += 1
        d = {"timestamp": _iso(t), "dev_eui": dev, "event_type": typ, "dev_addr": None,
             "fcnt": None, "dev_nonce": None, "result": None, "raw_code": None}
        d.update(kw)
        return d

    def _duplicate(self, key, gw, t):
        old = self.recent.get(key)
        self.recent[key] = (t, gw) if not old or t - old[0] > self.dup_window else old
        if len(self.recent) > 5000:
            cut = t - 60
            self.recent = {k: v for k, v in self.recent.items() if v[0] >= cut}
        return bool(old) and t - old[0] <= self.dup_window and old[1] != gw

    # ------------------------------------------------------------------- flush
    def _decide(self, f):
        addr, f16, t = f["addr"], f["fcnt16"], f["t"]
        dev = self.addr2eui.get(addr)
        q = self.accepted.get((addr, f16))
        while q and abs(f["t"] - q[0][0]) > self.accept_ttl and q[0][0] < f["t"]:
            q.popleft()                        # muc chap nhan qua cu, bo
        if q:
            _, f32 = q.popleft()
            return self._ev(t, dev or "addr:" + addr, "uplink", dev_addr=addr, fcnt=f32, result="accepted")
        if dev is None:
            return self._ev(t, "addr:" + addr, "unknown_devaddr", dev_addr=addr, fcnt=f16, result="rejected")
        last = self.last32.get(dev)
        if last is not None:
            cand = (last & ~0xFFFF) | f16
            if cand <= last:                   # lap hoac giam so voi moc da chap nhan
                return self._ev(t, dev, "uplink", dev_addr=addr, fcnt=cand, result="rejected")
        if t - self.log_mic.get(dev, -1e18) <= 5:
            return None                        # log ChirpStack da bao MIC cho thiet bi nay
        self.derived_mic[dev] = t
        return self._ev(t, dev, "mic_error", dev_addr=addr, fcnt=f16, result="rejected",
                        raw_code="derived:not_accepted_with_valid_fcnt")

    def _flush_due(self, now, force=False):
        out, keep = [], []
        for f in sorted(self.pending, key=lambda x: x["t"]):
            if force or f["t"] + self.grace <= now:
                e = self._decide(f)
                if e:
                    out.append(e)
            else:
                keep.append(f)
        self.pending = keep
        return out

    def flush(self):
        """Ep quyet dinh moi goi dang cho (cuoi file / khi dung)."""
        return self._flush_due(0, force=True)

    # -------------------------------------------------------------------- feed
    def feed(self, ev):
        t = _t(ev)
        out = self._flush_due(t)
        src, et = ev.get("source"), ev.get("event_type")
        lw = ev.get("lorawan", {})

        if src == "gateway" and et == "up":
            mt = lw.get("mtype")
            gw = ev.get("gateway_id")
            if mt == "JoinRequest" and lw.get("dev_eui"):
                if not self._duplicate(("J", lw["dev_eui"], lw.get("dev_nonce"), lw.get("mic")), gw, t):
                    out.append(self._ev(t, lw["dev_eui"], "join_request", dev_nonce=lw.get("dev_nonce")))
            elif mt in DATA_UP and lw.get("dev_addr") is not None and lw.get("fcnt16") is not None:
                if not self._duplicate(("D", lw["dev_addr"], lw["fcnt16"], lw.get("mic")), gw, t):
                    self.pending.append({"t": t, "addr": lw["dev_addr"], "fcnt16": lw["fcnt16"]})

        elif src == "chirpstack" and et == "up":
            dev, addr, f32 = lw.get("dev_eui"), lw.get("dev_addr"), lw.get("fcnt")
            if dev and addr is not None and f32 is not None:
                self.addr2eui[addr] = dev
                self.accepted[(addr, f32 & 0xFFFF)].append((t, f32))
                if f32 > self.last32.get(dev, -1):
                    self.last32[dev] = f32

        elif src == "chirpstack" and et == "join":
            dev, addr = lw.get("dev_eui"), lw.get("dev_addr")
            if dev:
                if addr:
                    self.addr2eui[addr] = dev
                self.last32.pop(dev, None)
                out.append(self._ev(t, dev, "join_accept", dev_addr=addr, result="accepted"))

        elif src == "chirpstack" and et == "log" and self.use_logs:
            code, dev = ev.get("log", {}).get("code"), lw.get("dev_eui")
            if dev and code in LOG_FCNT:
                out.append(self._ev(t, dev, "fcnt_error", raw_code=code))
            elif dev and code in LOG_MIC and t - self.derived_mic.get(dev, -1e18) > 5:
                self.log_mic[dev] = t
                out.append(self._ev(t, dev, "mic_error", raw_code=code))
        return out


# ------------------------------------------------------------- engine plumbing
def load_engine():
    d = os.getenv("D_ENGINE_DIR")
    if d and d not in sys.path:
        sys.path.insert(0, d)
    import detection_engine
    return detection_engine


class _State:
    adapter = None
    engine = None
    de = None
    alerts_out = None
    events_out = None


S = _State()


def _init():
    if S.adapter is not None:
        return
    S.adapter = Adapter()
    try:
        S.de = load_engine()
        S.engine = S.de.DetectionEngine()
    except ImportError as exc:
        print("d_adapter: khong import duoc detection_engine (%s). Dat D_ENGINE_DIR." % exc, file=sys.stderr)
    S.alerts_out = open(os.environ["LAB_ALERTS_OUT"], "a", encoding="utf-8") if os.getenv("LAB_ALERTS_OUT") else None
    S.events_out = open(os.environ["LAB_ENGINE_EVENTS_OUT"], "a", encoding="utf-8") if os.getenv("LAB_ENGINE_EVENTS_OUT") else None


def _run_engine(engine_events):
    alerts = []
    for d in engine_events:
        if S.events_out:
            S.events_out.write(json.dumps(d, ensure_ascii=False) + "\n")
            S.events_out.flush()
        if S.engine is None:
            continue
        try:
            ev = S.de.Event.from_dict(d)
        except (KeyError, ValueError):
            continue
        for a in S.engine.process_event(ev):
            row = a.to_dict()
            row["rule"] = row["rule_id"]
            row["@timestamp"] = row["timestamp"]
            if S.alerts_out:
                S.alerts_out.write(json.dumps(row, ensure_ascii=False) + "\n")
                S.alerts_out.flush()
            alerts.append(row)
    return alerts


def handle(event):
    """Giao dien plugin cua pipeline.py."""
    _init()
    return _run_engine(S.adapter.feed(event))


def flush():
    _init()
    return _run_engine(S.adapter.flush())


# -------------------------------------------------------------------------- CLI
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("input", help="events.jsonl (da chuan hoa boi decode.py / pipeline.py --tap)")
    ap.add_argument("--engine-events", help="ghi su kien phang cho detection_engine.py")
    ap.add_argument("--alerts", help="chay engine cua D va ghi canh bao (can D_ENGINE_DIR hoac cung thu muc)")
    ap.add_argument("--grace", type=float, default=3.0)
    ap.add_argument("--no-logs", action="store_true")
    a = ap.parse_args()

    events = [json.loads(l) for l in open(a.input, encoding="utf-8") if l.strip()]
    events.sort(key=_t)
    ad = Adapter(grace=a.grace, use_logs=not a.no_logs)
    flat = []
    for e in events:
        flat += ad.feed(e)
    flat += ad.flush()
    flat.sort(key=lambda d: d["timestamp"])
    if a.engine_events:
        with open(a.engine_events, "w", encoding="utf-8") as f:
            for d in flat:
                f.write(json.dumps(d, ensure_ascii=False) + "\n")
    print("su kien vao %d -> su kien engine %d %s" % (len(events), len(flat), dict(ad.stats)))
    if a.alerts:
        de = load_engine()
        eng = de.DetectionEngine()
        n = 0
        with open(a.alerts, "w", encoding="utf-8") as f:
            for d in flat:
                for al in eng.process_event(de.Event.from_dict(d)):
                    f.write(json.dumps(al.to_dict(), ensure_ascii=False) + "\n")
                    n += 1
        print("canh bao: %d -> %s" % (n, a.alerts))


if __name__ == "__main__":
    main()
