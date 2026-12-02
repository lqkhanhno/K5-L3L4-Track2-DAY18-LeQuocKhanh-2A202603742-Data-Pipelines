# Báo cáo cá nhân — Lab 18

Mục 3 dẫn hai log pytest từ lượt tự kiểm trên PowerShell. Số liệu chi tiết của từng milestone được Codex đối chiếu bằng engine mô phỏng trong cùng workspace.

## 1. Thông tin

- **Họ và tên** — Lê Quốc Khánh
- **MSSV** — `2A202603742`
- **Lớp** — `L3B - Track 2`
- **Repo bài nộp** — [K5-L3L4-Track2-DAY18-LeQuocKhanh-2A202603742-Data-Pipelines](https://github.com/lqkhanhno/K5-L3L4-Track2-DAY18-LeQuocKhanh-2A202603742-Data-Pipelines)
- **Commit của code đã kiểm thử** — `055b9c21b2edc4bec16e86b0a05bae977d8ffea5`
- **Môi trường chạy** — Windows (build 26200), Python 3.12.16, pytest 8.4.2.

## 2. Tóm tắt cách làm

M1 đọc snapshot hiện tại bằng batch và đọc lịch sử thay đổi từ WAL bằng CDC. M2 ghi vận đơn và bản ghi outbox trong cùng giao dịch, sau đó định tuyến sự kiện theo loại thực thể và mã vận đơn. M3 ghi vào sink trước khi commit offset và chạy bốn lượt đối chứng để đo ảnh hưởng của replay. M4 đo WAL bị giữ khi connector tạm dừng và kiểm tra hai bước xử lý. M5 kiểm tra schema mới với phiên bản gần nhất của cùng subject theo quy tắc BACKWARD của lab.

Nguồn và sink dùng SQLite trong bộ nhớ. WAL, replication slot, broker Kafka và Schema Registry là các mô phỏng cục bộ.

## 3. Kết quả và bằng chứng

- **Code** — [lab/src/template.py](../../lab/src/template.py)
- **Core** — 10/10 test đạt trong 0,05 giây. [Log core](../../lab/results/pytest-core.txt)
- **Edge và FROZEN** — 18/18 test đạt trong 3,87 giây. [Log edge](../../lab/results/pytest-edge.txt)
- **Checksum FROZEN** — `FROZEN OK: 17/17 protected files match.`

Các lệnh tự kiểm trên PowerShell từ thư mục gốc của repo:

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q 2>&1 |
    Tee-Object -FilePath lab/results/pytest-core.txt
$labTestTemp = Join-Path '.venv' ('lab18-pytest-' + [guid]::NewGuid().ToString('N'))
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q --basetemp $labTestTemp 2>&1 |
    Tee-Object -FilePath lab/results/pytest-edge.txt
```

### M1 — Delete Visibility

Batch trả về 9 vận đơn. `LX-DEL-001` đã bị xóa và `LX-HOP-001` có trạng thái cuối là `COD_COLLECTED`. CDC ghi lại chuỗi `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` cho `LX-HOP-001`. Với `LX-DEL-001`, CDC trả về một sự kiện xóa (`op="d"`) và một tombstone (`value=None`).

### M2 — Transactional Outbox

Khi giao dịch commit thành công, `cod_shipments` và `outbox_events` mỗi bảng có một dòng. Khi tiêm lỗi sau lần ghi vận đơn trên một DB thử nghiệm mới, giao dịch rollback và cả hai bảng đều có 0 dòng.

Trong lượt kiểm tra định tuyến, topic là `logix.outbox.event.Shipment`, key là `LX-KEY-99` và headers là `event_id=evt-1` và `event_type=ShipmentCREATED`. Broker dùng key để chọn phân vùng, nên các sự kiện có cùng `aggregateid` được đưa vào cùng phân vùng.

### M3 — Crash-and-Replay Proof

Hai lượt có crash dừng sau 4 thông điệp. Các thay đổi đã ghi vào sink và offset vẫn ở vị trí ban đầu, nên lượt replay đọc lại từ offset 0 của từng phân vùng.

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge sau crash và replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append sau crash và replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Hai lượt Merge khớp cả số dòng, tổng COD và SHA-256. Append đã có 12 dòng trước khi tính ảnh hưởng của replay vì nó lưu thêm một dòng cho mỗi sự kiện tạo hoặc cập nhật. Replay làm Append tăng thêm 4 dòng (`16 − 12`) và 3.050.000 VND (`10.900.000 − 7.850.000`).

### M4 — Replication Slot Hygiene

Khi connector tạm dừng, lag là 50.918 byte, vượt ngưỡng cảnh báo 32.768 byte. Sau khi cho connector hoạt động lại và phát heartbeat, lag về 0 byte. Sau khi drop slot và reclaim, WAL còn giữ 0 byte.

### M5 — Schema Evolution BACKWARD

| Schema | Kết quả | Lý do |
|---|---|---|
| v1 | Đăng ký version 1 | Đây là schema đầu tiên của subject. |
| v2 | Đăng ký version 2 | Trường mới `cod_fee_vnd` có giá trị mặc định `0`. |
| v3 | Từ chối | Trường bắt buộc `customs_clearance_code` thiếu giá trị mặc định. |
| v4 | Từ chối | `cod_amount_vnd` đổi kiểu từ `int` sang `string`. |

Sau hai lượt bị từ chối, version mới nhất vẫn là 2.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua phần tùy chọn trong lượt tự kiểm này.

## 4. Quyết định kỹ thuật

Consumer chỉ commit offset sau khi xử lý xong batch. Nếu crash sau khi ghi sink, thông điệp vẫn có thể được đọc lại. Merge cập nhật theo `shipment_id` và dùng LSN để bảo vệ trạng thái mới hơn, nên bản ghi lặp giữ nguyên kết quả cuối trong thí nghiệm. Append thêm một dòng mỗi lần xử lý, vì vậy cùng cơ chế replay tạo thêm dòng. Thứ tự ghi này giảm nguy cơ mất dữ liệu khi crash, đổi lại sink cần xử lý được sự kiện lặp.

## 5. Khó khăn và cách xử lý

Trong lượt kiểm tra ban đầu của Codex, pytest gặp `PermissionError` khi truy cập thư mục tạm mặc định trên Windows. Lượt tự kiểm dùng `--basetemp` để tạo một thư mục mới bên trong `.venv` và chạy thành công cả 18 test edge và FROZEN.

## 6. Tự đánh giá và sử dụng AI

Lượt tự kiểm đạt các bài kiểm thử tự động của M1–M5, gồm hai tiêu chí M3 là Merge khớp golden và Append tăng dòng sau replay. Bộ edge kiểm tra thêm tombstone, các mốc crash và việc bảo toàn trạng thái khi gặp LSN cũ. [Rubric](../../docs/RUBRIC.md)

Codex hỗ trợ đọc đề, triển khai code, kiểm tra trong workspace và cập nhật báo cáo. Lượt tự kiểm trên PowerShell đã chạy lại bộ core, edge và checker FROZEN bằng các lệnh trong mục 3. Hai file log được lưu trực tiếp từ đầu ra pytest bằng `Tee-Object`.

## 7. Tài liệu tham khảo

- Các bước thực hành và cách lưu log. [Hướng dẫn học viên](../../docs/student_guide.md)
- Tiêu chí kiểm chứng M1–M5. [Rubric](../../docs/RUBRIC.md)
- API mô phỏng WAL, broker, sink và registry. [Pipeline engine](../../lab/src/pipeline_engine.py)
