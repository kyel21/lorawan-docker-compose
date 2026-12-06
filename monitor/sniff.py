"""sniff.py - nghe MQTT va ghi ban tin tho ra raw.jsonl (de quan sat / lam fixture).

    python sniff.py                      # nghe lab local (localhost:1883)
    set MQTT_HOST=... MQTT_PORT=...      # doi may chu neu can
Bien moi truong: MQTT_HOST, MQTT_PORT, MQTT_USER, MQTT_PASS
"""
import os, json, base64, datetime
import paho.mqtt.client as mqtt

HOST = os.getenv("MQTT_HOST", "localhost")
PORT = int(os.getenv("MQTT_PORT", "1883"))
USER = os.getenv("MQTT_USER")
PASS = os.getenv("MQTT_PASS")
TOPICS = ["application/+/device/+/event/+", "+/gateway/+/event/+"]
OUT = "raw.jsonl"

try:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
except AttributeError:
    client = mqtt.Client()
if USER:
    client.username_pw_set(USER, PASS)


def on_connect(c, userdata, flags, rc, *args):
    print("connected:", rc)
    for t in TOPICS:
        c.subscribe(t, qos=1)
        print("subscribed:", t)


def on_message(c, userdata, msg):
    ts = datetime.datetime.now().isoformat()
    try:
        payload = json.loads(msg.payload.decode("utf-8"))
        fmt = "json"
    except Exception:
        payload = base64.b64encode(msg.payload).decode()
        fmt = "binary(protobuf?)"
    rec = {"ts": ts, "topic": msg.topic, "format": fmt, "payload": payload}
    with open(OUT, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(ts, msg.topic, fmt)


client.on_connect = on_connect
client.on_message = on_message
client.connect(HOST, PORT, 60)
client.loop_forever()
