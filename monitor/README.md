# monitor/ - Pipeline log LoRaWAN (vai tro C)

Thu ban tin tu ChirpStack qua MQTT, **giai ma + chuan hoa**, roi ghi vao Elasticsearch de
xem bang Kibana va de Detection Engine (vai tro D) viet luat R1 (FCnt), R2 (DevNonce), R3 (MIC).

```
MQTT (application JSON + gateway Protobuf) -> decode.py -> pipeline.py -> Elasticsearch -> Kibana
                                                              \-> plugin (D) -> lorawan-alerts-*
```

## Thanh phan

| File | Vai tro |
|---|---|
| `decode.py` | Giai ma Protobuf cua gateway, doc khung LoRaWAN (MType, DevAddr, FCnt16, MIC, DevNonce...) va chuan hoa su kien. Khong can thu vien ngoai. |
| `pipeline.py` | MQTT -> `decode` -> Elasticsearch (`_bulk`, thu lai, dead-letter, nhan kich ban, cho cam plugin). |
| `sniff.py` | Nghe MQTT va ghi ban tin tho ra `raw.jsonl` (quan sat, tao du lieu mau). |
| `examples/` | Plugin mau cho D va su kien mau da chuan hoa. |

## Chay nhanh (lab local)

Yeu cau: lab da chay (`docker compose up -d` o thu muc goc, `Start-Traffic.ps1` dang gui uplink), Python 3.9+.

```powershell
cd monitor
pip install -r requirements.txt
python pipeline.py                         # MQTT localhost:1883 -> ES 127.0.0.1:9200
```
Roi trong Kibana tao data view `lorawan-norm-events-*` (timestamp `@timestamp`) va mo Discover.

Tuy chon huu ich:
```powershell
python decode.py raw.jsonl -o events.jsonl --tz 7      # chuan hoa file raw.jsonl (khong can ES)
python pipeline.py --replay raw.jsonl --dry-run         # phat lai file, khong ghi ES
python pipeline.py --tap events.jsonl                   # ghi them ban sao ra file
python pipeline.py --plugin examples.plugin_example     # gan luat phat hien cua D
```
Bien moi truong: `MQTT_HOST`, `MQTT_PORT`, `MQTT_USER`, `MQTT_PASS`, `ES_URL`.

### Gan nhan kich ban (cho B va D danh gia)
```powershell
$env:LAB_SCENARIO="fcnt-replay"; $env:LAB_RUN_ID="r1"; python pipeline.py
```
Moi su kien co `labels.scenario` va `labels.run_id`, dung de tinh precision/recall.

## Schema su kien chuan hoa

Moi dong la 1 su kien, `@timestamp` luon la UTC.

| Nhom | Truong |
|---|---|
| Chung | `@timestamp`, `source` (`gateway`/`chirpstack`), `event_type` (`up`, `join`, `log`, `txack`, `ack`, `stats`), `gateway_id`, `event_id`, `topic`, `labels.*` |
| `lorawan.*` | `mtype`, `dev_eui`, `dev_addr`, `fcnt16` (gateway, 16 bit), `fcnt` (ChirpStack, 32 bit), `mic`, `join_eui`, `dev_nonce`, `fport`, `confirmed`, `frm_payload_len` |
| `rx.*` | `rssi`, `snr`, `crc_status`, `uplink_id` |
| `log.*` | `level`, `code`, `description`, `context` |
| `device.*` | `name`, `profile` |

Khoa noi hai nguon: `rx.uplink_id` giong nhau o goi `gateway up` va `chirpstack up`.
Goi **co o gateway nhung khong co o ChirpStack** nghia la ChirpStack da tu choi (gia tri cho R1, R3).

## Plugin phat hien (cho D)

Module Python co ham `handle(event) -> list[dict]` tra ve canh bao. Xem `examples/plugin_example.py`.
Canh bao duoc ghi vao `lorawan-alerts-YYYY.MM.DD`.

## Noi voi Detection Engine cua D (`d_adapter.py`)

`detection_engine.py` cua D nhan su kien phang (`uplink`, `join_request`, `join_accept`, `mic_error`, `fcnt_error`).
`d_adapter.py` doi su kien chuan hoa cua C thanh dang do (xem docstring dau file) va co the chay engine cua D ngay trong pipeline.

```powershell
# Live: dat thu muc chua detection_engine.py cua D, roi chay pipeline kem adapter
$env:D_ENGINE_DIR="D:\duong\dan\toi\thu-muc-cua-D"
$env:LAB_ALERTS_OUT="alerts.jsonl"        # (tuy chon) canh bao dang JSONL cho evaluate.py
$env:LAB_SCENARIO="fcnt-replay"; $env:LAB_RUN_ID="r1"
python pipeline.py --plugin d_adapter

# Theo lo, tren file da chuan hoa (khong can ES/MQTT)
python decode.py raw.jsonl -o events.jsonl --tz 7
python d_adapter.py events.jsonl --engine-events engine_events.jsonl --alerts alerts.jsonl
python evaluate.py --alerts alerts.jsonl --labels labels.csv     # cua D
```

Cach adapter xu ly (can doi chieu voi du lieu that khi B co kich ban tan cong):
- Goi du lieu o gateway chi co DevAddr -> hoc bang DevAddr -> DevEUI tu su kien ChirpStack.
- Moi goi gateway nghe thay duoc cho 3 giay xem ChirpStack co chap nhan khong (khop DevAddr + FCnt16):
  chap nhan -> `uplink`; bi tu choi nhung FCnt <= moc cu -> `uplink` (R1 bat lap/giam);
  bi tu choi, FCnt moi hon -> `mic_error` (R3, la **suy doan**: nghi MIC sai); DevAddr la -> `unknown_devaddr`.
- Hai gateway nghe cung 1 goi (khac gateway, trong 1 giay) chi tinh 1 lan, tranh R1 bao nham "FCnt lap".
- Log ChirpStack `UPLINK_F_CNT_*` -> `fcnt_error`, `UPLINK_MIC` -> `mic_error` (neu ChirpStack phat len MQTT).

Han che da biet:
- Khong tron du lieu cua 2 lab (A va local) vi cung DevEUI nhung FCnt khac nhau se lam R1 bao nham.
- ABP khoi dong lai (FCnt ve 0 ma khong Join) se bi R1 bao; dung trong 3.6 de xu ly.
- `mic_error` suy ra co the lan voi cac ly do tu choi khac (vi du DevAddr dung nhung khoa sai); can xac minh voi kich ban cua B.

## Luu y

- `sniff.py` ghi `ts` theo gio may (UTC+7); `decode.py --tz 7` doi ve UTC. Khi chay live, pipeline dung gio UTC.
- Thong ke `gateway stats` hien chi lay thoi gian va `gateway_id` (chua gan ten cac bo dem).
- Chua doc log container ChirpStack (LogCode nhu `UPLINK_MIC`, `UPLINK_F_CNT_RESET`); can xac minh khi co kich ban tan cong.
- Khong commit `raw*.jsonl`, `.env`, API token (da chan trong `.gitignore`).
