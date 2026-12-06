"""Vi du plugin cho Detection Engine (nguoi D).

Chay:  python pipeline.py --plugin examples.plugin_example
(dat thu muc hien tai la monitor/ de Python tim thay module)

Hop dong: ham handle(event) nhan 1 su kien da chuan hoa (xem README),
tra ve list cac canh bao (dict). Moi canh bao nen co: rule, severity, ly do.
pipeline tu them @timestamp va event_id, ghi vao lorawan-alerts-YYYY.MM.DD.
"""


def handle(e):
    alerts = []
    log = e.get("log", {})
    # R2 (vi du): ChirpStack bao DevNonce da dung roi
    if log.get("code") == "OTAA" and "DevNonce" in log.get("description", ""):
        alerts.append({
            "rule": "R2-devnonce-reuse", "severity": "high",
            "dev_eui": e.get("lorawan", {}).get("dev_eui"),
            "dev_nonce": e.get("lorawan", {}).get("dev_nonce"),
            "reason": log.get("description"),
        })
    return alerts
