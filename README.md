# Lab LoRaWAN dùng Docker Compose

Bộ cấu hình dựng một lab AS923 riêng trên máy mỗi thành viên. Cần Docker Desktop đang chạy Linux containers. Trên Windows, mở PowerShell trong thư mục này:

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

Đổi thông tin đăng nhập mặc định của ChirpStack ở lần đăng nhập đầu. Tạo lại tenant, gateway, application và thiết bị mô phỏng trong lab mới. Chỉ mục log và dữ liệu Kibana có sau khi thiết lập bộ thu và gửi sự kiện.

Các cổng được giới hạn ở máy chạy lab. MQTT và bộ giám sát trong cấu hình này dành cho lab nội bộ. Tệp `.env` được tạo riêng trên từng máy và Git bỏ qua tệp đó. Giữ tệp `.env` cùng các volume của lab nếu cần chạy lại với dữ liệu cũ.

Dừng các dịch vụ bằng `docker compose down`.

Cấu hình vùng AS923 lấy từ [ChirpStack Docker](https://github.com/chirpstack/chirpstack-docker). Xem `LICENSE.upstream`.
