# Lab LoRaWAN dùng Docker Compose

Bộ cấu hình dựng một lab AS923 riêng trên máy mỗi thành viên. Cần Docker Desktop chạy Linux containers và Node.js 22 trở lên. Trên Windows, mở PowerShell trong thư mục này:

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\Init-Lab.ps1
docker compose config --quiet
docker compose up -d
docker compose ps
```

| Dịch vụ | Địa chỉ trên máy chạy lab |
| --- | --- |
| ChirpStack | http://localhost:8080 |
| MQTT | localhost:1883 |
| Gateway Bridge Semtech UDP | localhost:1700 |
| REST API | http://localhost:8090 |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |

## Tạo thiết bị và xem log

1. Mở ChirpStack trên máy mình. Lần đầu dùng tài khoản mặc định `admin` và mật khẩu `admin`, rồi đổi mật khẩu.
2. Vào **Network Server → API Keys → Add API key**. Tạo token riêng của lab, để **Read only** tắt vì script cần tạo thiết bị. Giữ token trên máy mình.
3. Chạy lệnh sau và dán token vào PowerShell khi được hỏi.

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\Start-Traffic.ps1 -Count 5
```

Script tạo tenant `LoRaWAN-Security`, application `IoT-Security-Lab`, một gateway, hai thiết bị ABP và ba thiết bị OTAA. Bộ thu MQTT khởi động trước khi có bản tin. Sau khi OTAA gia nhập, năm thiết bị gửi luân phiên, một uplink mỗi 30 giây. Vòng đầu mất khoảng hai phút. Bỏ `-Count 5` để chạy liên tục và nhấn **Ctrl+C** để dừng.

4. Khi cả năm thiết bị đã gửi, chạy `node .\verify.mjs`. Lệnh này kiểm tra bản ghi Elasticsearch và tạo mục **LoRaWAN Events** trong Kibana nếu cần.
5. Mở **Kibana → Discover → LoRaWAN Events → Last 15 minutes**. Lọc `source: "chirpstack" and eventType: "up"` để xem bản tin thiết bị.

Các cổng được giới hạn ở máy chạy lab. MQTT và bộ giám sát trong cấu hình này dành cho lab nội bộ. Git bỏ qua tệp `.env` và thư mục `.lab-state`. Giữ chúng cùng các volume của lab để dùng lại dữ liệu và trạng thái mô phỏng.

Dừng các dịch vụ bằng `docker compose down`.

Cấu hình vùng AS923 lấy từ [ChirpStack Docker](https://github.com/chirpstack/chirpstack-docker). Xem `LICENSE.upstream`.
