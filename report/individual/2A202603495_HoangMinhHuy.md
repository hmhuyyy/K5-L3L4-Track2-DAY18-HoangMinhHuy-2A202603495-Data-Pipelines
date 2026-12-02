# Báo cáo cá nhân — Lab 18: Data Pipelines

## 1. Thông tin cá nhân và môi trường

- **Họ và tên:** Hoàng Minh Huy
- **MSSV:** `2A202603495`
- **Lớp:** `K5 - L3/L4 - Track 2`
- **Repo bài nộp:** https://github.com/hmhuyyy/K5-L3L4-Track2-DAY18-HoangMinhHuy-2A202603495-Data-Pipelines
- **Nhánh (branch):** `main`
- **Commit code và log kiểm thử đã xác minh:** `b2482976c08eca6dfb68e1fd439a230455406fd2` *(báo cáo này được commit bổ sung ngay sau mốc trên nhánh `main`)*
- **Hệ điều hành:** `Windows 11 (Windows-11-10.0.26200-SP0)` — Windows PowerShell 5.1
- **Python:** `3.12.9` (môi trường ảo `.venv`, không commit lên Git)
- **Dependency thực tế (từ `lab/config/requirements.txt`):** `pytest==8.4.2` (cùng `pluggy==1.7.0`, `iniconfig==2.3.1`, `packaging==26.4`, `colorama==0.4.6`, `pygments==2.21.0`)

---

## 2. Tóm tắt cách làm

Lab 18 mô phỏng một đường ống dữ liệu vận đơn thu hộ COD (`LogiX-VN`) theo chuỗi:

```text
SourceDatabase (OLTP + WAL + Replication Slot)
  -> Transactional Outbox (cod_shipments + outbox_events trong cùng ACID transaction)
  -> LocalKafkaBroker (6 partitions, định tuyến khóa MD5 theo aggregateid)
  -> At-least-once Consumer (ghi sink trước, commit offset sau)
  -> CodSinkTable (Merge/Upsert vs. Append) & LocalSchemaRegistry (BACKWARD)
```

Toàn bộ phần bài làm được triển khai trên 7 hàm TODO trong [lab/src/template.py](../../lab/src/template.py), giữ nguyên [lab/src/pipeline_engine.py](../../lab/src/pipeline_engine.py), bộ dữ liệu đầu vào và bộ kiểm thử:

- **CP1 / M1 — Delete Visibility:** Đối chiếu đọc trạng thái hiện tại bằng Batch Polling với đọc lịch sử thay đổi từ WAL bằng Log-based CDC (bao gồm trạng thái trung gian, sự kiện `op="d"` và tombstone `value=None`).
- **CP2 / M2 — Transactional Outbox:** Ghi đồng thời bảng nghiệp vụ `cod_shipments` và bảng `outbox_events` trong một SQLite transaction nguyên tử để triệt tiêu lỗi Dual Write; định tuyến sự kiện theo mẫu Debezium Outbox Event Router dùng `aggregateid` làm Kafka key.
- **CP3 / M3 — Crash-and-Replay Proof:** Thực hiện 4 lượt đối chứng độc lập (**Golden Merge**, **Merge Crash-and-Replay**, **Append Baseline**, **Append Crash-and-Replay**) trên dữ liệu [logix_cod_events.jsonl](../../lab/raw-data/logix_cod_events.jsonl) để tách riêng ảnh hưởng của kiểu sink khỏi ảnh hưởng của replay khi consumer crash trước lúc commit offset.
- **CP4 / M4 — Replication Slot Hygiene:** Mô phỏng connector tạm dừng trong khi bảng ngoài publication (`audit_noise`) tiếp tục ghi gây phình WAL, kiểm tra ngưỡng cảnh báo và thực hiện hai cơ chế phục hồi (Heartbeat và Drop Slot + Reclaim WAL).
- **CP5 / M5 — Schema Evolution (`BACKWARD`):** Cài đặt kiểm duyệt tương thích ngược trên `LocalSchemaRegistry` với 4 phiên bản schema (`v1`–`v4`).

**Giới hạn mô phỏng:** Toàn bộ engine trong [lab/src/pipeline_engine.py](../../lab/src/pipeline_engine.py) chạy bằng SQLite trong RAM cùng các lớp Python mô phỏng WAL, replication slot, Kafka broker và Schema Registry. Kết quả trong báo cáo này là kết quả kiểm chứng trên môi trường mô phỏng cục bộ của bài học, **không phải** kết quả vận hành một cụm PostgreSQL, Apache Kafka hay Debezium production thực tế.

---

## 3. Kết quả và bằng chứng M1–M5

### 3.1. Bảng tổng hợp kiểm thử và lịch sử commit theo milestone

| Milestone | Hàm triển khai ([template.py](../../lab/src/template.py)) | Commit SHA | Lệnh kiểm tra | Kết quả thực tế | Log bằng chứng |
|---|---|---|---|---|---|
| M1 — Delete Visibility | `run_delete_visibility_drill` | `10cf79c` (`10cf79c98a36d06ae7ea9d6dc2fc9ec916116f00`) | `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v` | `2/2 passed` | [pytest-core.txt](../../lab/results/pytest-core.txt) |
| M2 — Transactional Outbox | `write_order_and_outbox_atomic`, `route_outbox_event` | `5c95eb6` (`5c95eb65b844fef3b6cbabec861b5e22c9fefa2f`) | `python lab/tools/test_lab.py lab/tests/autograder -k m2 -v` | `3/3 passed` | [pytest-core.txt](../../lab/results/pytest-core.txt) |
| M3 — Crash-and-Replay | `consume_batch_with_sink`, `run_crash_and_replay_proof` | `7651078` (`7651078705c8cb8a673dd743d43b6419d5862fc6`) | `python lab/tools/test_lab.py lab/tests/autograder -k m3 -v` & `test_edge_cases.py` | `2/2 core passed`; `5/5 edge passed` | [pytest-core.txt](../../lab/results/pytest-core.txt), [pytest-edge.txt](../../lab/results/pytest-edge.txt) |
| M4 — Replication Slot Hygiene | `run_slot_hygiene_drill` | `116c819` (`116c8192d41f87a83e518be2339d315713968a19`) | `python lab/tools/test_lab.py lab/tests/autograder -k m4 -v` | `1/1 passed` | [pytest-core.txt](../../lab/results/pytest-core.txt) |
| M5 — Schema Evolution | `check_schema_evolution_backward` | `3d4ab42` (`3d4ab423c25249fd1ad2ec444d23a79e3ba0b331`) | `python lab/tools/test_lab.py lab/tests/autograder -k m5 -v` | `2/2 passed` | [pytest-core.txt](../../lab/results/pytest-core.txt) |
| Logs & Report Rename | Lưu log thật & đổi tên mẫu báo cáo | `b248297` (`b2482976c08eca6dfb68e1fd439a230455406fd2`) | `check_frozen.py`, `autograder`, `test_edge_cases.py`, `test_frozen.py` | `FROZEN 17/17`, `10 passed`, `18 passed` | [pytest-core.txt](../../lab/results/pytest-core.txt), [pytest-edge.txt](../../lab/results/pytest-edge.txt) |

---

### 3.2. Chi tiết kết quả từng milestone

#### M1 — Delete Visibility
- **Mã nguồn & commit:** `run_delete_visibility_drill` trong [../../lab/src/template.py](../../lab/src/template.py#L35-L104) · commit `10cf79c`.
- **Kiểm chứng:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` → **2 passed**.
- **Hành vi quan sát thực tế:**
  - **Nightly Batch (`extract_nightly_batch`):** trả về 9 vận đơn (`LX-1001`..`LX-1008`, `LX-HOP-001`), hoàn toàn không thấy `LX-DEL-001` (`batch_saw_delete = False`) vì bản ghi đã bị xóa khỏi bảng `cod_shipments`. Với `LX-HOP-001`, batch chỉ thấy trạng thái cuối `COD_COLLECTED`, không thấy trạng thái trung gian `DELIVERY_FAILED` (`batch_saw_intermediate_failed = False`).
  - **Log-based CDC (`read_cdc_events` trên slot `logix_m1_slot`):** ghi nhận 1 sự kiện xóa (`key="LX-DEL-001"`, `op="d"`, `lsn=14`, `before.shipment_id="LX-DEL-001"`, `after=None`), 1 sự kiện tombstone đi kèm (`key="LX-DEL-001"`, `value=None`), và đầy đủ chuỗi chuyển trạng thái của `LX-HOP-001`:
    `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

#### M2 — Transactional Outbox
- **Mã nguồn & commit:** `write_order_and_outbox_atomic` ([template.py](../../lab/src/template.py#L110-L138)) và `route_outbox_event` ([template.py](../../lab/src/template.py#L141-L162)) · commit `5c95eb6`.
- **Kiểm chứng:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` → **3 passed**.
- **Hành vi quan sát thực tế:**
  - **Ghi nguyên tử thành công (`LX-OBX-01`):** trả về `True`; `cod_shipments` có `1` bản ghi và `outbox_events` có `1` bản ghi với `aggregateid="LX-OBX-01"`.
  - **Tiêm lỗi giữa transaction (`fail_after_order=True`):** ném `RuntimeError("Simulated mid-tx failure after order insert")` sau khi insert đơn hàng nhưng trước khi ghi outbox; `with db.transaction():` thực hiện `ROLLBACK` cả hai bảng (`cod_shipments = 0`, `outbox_events = 0`), ngăn chặn dữ liệu mồ côi do Dual Write.
  - **Outbox Event Routing (`LX-KEY-99`, 3 trạng thái `CREATED`, `IN_TRANSIT`, `COD_COLLECTED`):**
    - Topic đích: `logix.outbox.event.Shipment`
    - Kafka key: `LX-KEY-99` (từ `aggregateid`)
    - Phân vùng: cả 3 thông điệp rơi vào **cùng partition `4`** (offsets `0`, `1`, `2`), bảo toàn thứ tự FIFO theo vận đơn
    - Headers: đúng cặp `event_id` và `event_type` (ví dụ `{"event_id": "evt-1", "event_type": "ShipmentCREATED"}`)
    - Payload: được parse từ chuỗi JSON thành dict theo đúng thứ tự trạng thái.

#### M3 — Crash-and-Replay Proof
- **Mã nguồn & commit:** `consume_batch_with_sink` ([template.py](../../lab/src/template.py#L168-L242)) và `run_crash_and_replay_proof` ([template.py](../../lab/src/template.py#L245-L363)) · commit `7651078`.
- **Kiểm chứng:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` (**2 passed**) và `python lab/tools/test_lab.py lab/tests/test_edge_cases.py -v` (**5 passed**).
- **Bảng metrics 4 lượt đối chứng độc lập (`crash_after_n = 4`):**

| Lượt đối chứng | Chế độ Sink | Crash / Replay | Số dòng | Tổng COD (VND) | SHA-256 checksum | Nhận xét |
|---|---|---|---:|---:|---|---|
| 1. Golden Run | `merge` | Không crash | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Chuẩn đối chiếu (6 vận đơn tạo mới trừ 1 vận đơn xóa cứng `LX-2003`) |
| 2. Merge Crash-and-Replay | `merge` | Crash sau 4 msg → replay | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | `merge_matches_golden = True` (khớp tuyệt đối Golden Run) |
| 3. Append Baseline | `append` | Không crash | `12` | `7,850,000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` | Sai lệch sẵn `+7` dòng / `+5,200,000` VND so với Golden do append lưu mọi update, duplicate retry (`LX-2002`, `lsn=109`) và bỏ qua `op="d"` |
| 4. Append Crash-and-Replay | `append` | Crash sau 4 msg → replay | `16` | `10,900,000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` | `append_corrupted = True`; tăng thêm **`replay_extra_rows = 4`** (`+3,050,000` VND) so với Append Baseline do phát lại 4 thông điệp trước crash |

- **Kiểm chứng đa điểm crash (`crash_after_n = 2, 4, 8`):**

| `crash_after_n` | Merge rows / COD | `merge_matches_golden` | Merge SHA-256 | Append rows (baseline = 12) | `replay_extra_rows` | Append COD (VND) |
|---:|---:|---|---|---:|---:|---:|
| `2` | `5` / `2,650,000` | `True` | `f5f29671...` (khớp Golden) | `14` | `2` | `9,200,000` |
| `4` | `5` / `2,650,000` | `True` | `f5f29671...` (khớp Golden) | `16` | `4` | `10,900,000` |
| `8` | `5` / `2,650,000` | `True` | `f5f29671...` (khớp Golden) | `19` | `7` *(msg thứ 8 là `op="d"` của `LX-2003` nên append bỏ qua)* | `12,700,000` |

- **Phân tích:** Việc tách riêng **Append Baseline** chứng minh sai lệch của Append Sink gồm hai thành phần độc lập: `+7` dòng do bản chất append-only không gộp bản ghi/không xóa, và `+4` dòng (`replay_extra_rows`) do replay dưới ngữ nghĩa **At-least-once**. Ngược lại, **Merge Sink** giữ nguyên `5` dòng, `2,650,000` VND và cùng mã băm SHA-256 ở mọi điểm crash (`2`, `4`, `8`) nhờ **Idempotency** (upsert theo `shipment_id`, monotonic LSN guard `WHERE excluded.last_lsn >= cod_settlement.last_lsn`, và delete watermark `_delete_lsn` ngăn không hồi sinh bản ghi `LX-2003` khi replay sự kiện cũ hơn `lsn=108`).

#### M4 — Replication Slot Hygiene
- **Mã nguồn & commit:** `run_slot_hygiene_drill` trong [../../lab/src/template.py](../../lab/src/template.py#L369-L407) · commit `116c819`.
- **Kiểm chứng:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` → **1 passed**.
- **Số liệu thực tế:**
  - Khi connector tạm dừng (`pause_connector`) và ghi 12 sự kiện nhiễu vào `audit_noise` (bảng ngoài publication): `lag_while_paused_bytes = 50,918` bytes (> ngưỡng `32,768` bytes) → `alert_triggered = True`.
  - **Phục hồi A (Heartbeat):** sau `resume_connector` và `emit_heartbeat`, `confirmed_flush_lsn` tiến qua các WAL nhiễu, `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop slot dài hạn):** sau `drop_replication_slot` và `reclaim_wal`, toàn bộ WAL không còn bị giữ bởi slot được giải phóng, `retained_wal_after_drop_bytes = 0`.

#### M5 — Schema Evolution BACKWARD
- **Mã nguồn & commit:** `check_schema_evolution_backward` trong [../../lab/src/template.py](../../lab/src/template.py#L413-L478) · commit `3d4ab42`.
- **Kiểm chứng:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` → **2 passed**.
- **Bảng kết quả kiểm duyệt trên [schema_versions.json](../../lab/raw-data/schema_versions.json):**

| Schema kiểm thử | Nội dung thay đổi | `compatible` | `registered_version` | `breaking_fields` | Lý do trả về |
|---|---|---|---:|---|---|
| `v1_baseline` | 4 trường ban đầu | `True` | `1` | `[]` | — |
| `v2_additive_with_default` | Thêm `cod_fee_vnd` (`required=false, default=0`) | `True` | `2` | `[]` | — |
| `v3_breaking_required_no_default` | Thêm `customs_clearance_code` (`required=true`, không `default`) | `False` | `None` | `["customs_clearance_code"]` | `Field 'customs_clearance_code' is required without a default value (breaks BACKWARD compatibility)` |
| `v4_breaking_type_change` | Đổi `cod_amount_vnd` từ `int` → `string` | `False` | `None` | `["cod_amount_vnd"]` | `Field 'cod_amount_vnd' changed type from 'int' to 'string' (breaks BACKWARD compatibility)` |

- Tổng số phiên bản trong `LocalSchemaRegistry` sau 4 lượt vẫn là **`2`** (không tăng version khi schema không tương thích).
- **Giới hạn:** Quy tắc cài đặt ở M5 là tập con `BACKWARD` rút gọn của bài học (chỉ kiểm thêm trường `required` không `default` và đổi `type`), không thay thế toàn bộ quy tắc Avro/Protobuf/JSON Schema trên Schema Registry production.

#### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)
Đã đọc đối chiếu cấu hình tham khảo trong [docker-compose.yml](../../docs/references/docker/docker-compose.yml), [debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json) và [dbt_fct_cod_settlement.sql](../../docs/references/docker/dbt_fct_cod_settlement.sql):
- PostgreSQL 18 dùng `wal_level=logical`, `max_slot_wal_keep_size=2GB` để chặn phình WAL không kiểm soát; Kafka 4.x chạy chế độ KRaft không dùng ZooKeeper.
- Debezium Connector 3.x dùng `plugin.name=pgoutput`, `tombstones.on.delete=true`, `heartbeat.action.query` để tiến `confirmed_flush_lsn` và SMT `io.debezium.transforms.outbox.EventRouter` tương ứng trực tiếp với `route_outbox_event` ở M2.
- Model dbt chọn `incremental_strategy='merge'` với `unique_key='shipment_id'`, lọc `where op is not null` để bỏ tombstone trước khi `row_number()` theo `lsn desc`, và dùng `on_schema_change='append_new_columns'` cho tiến hóa schema cộng thêm an toàn.
- **Xác nhận phạm vi:** Phần Docker/dbt chỉ đọc tham khảo, **không chạy cụm Docker/PostgreSQL/Kafka thật** và không tạo log pytest stretch.

---

### 3.3. Tổng hợp kiểm thử và kiểm tra toàn vẹn FROZEN

| Bộ kiểm tra | Lệnh thực thi | Kết quả thực tế | Bằng chứng |
|---|---|---|---|
| FROZEN checker | `python lab/tools/check_frozen.py` | `FROZEN OK: 17/17 protected files match.` | Chạy trực tiếp trên `HEAD` |
| Core autograder | `python lab/tools/test_lab.py lab/tests/autograder -q` | `10 passed` (`exit code = 0`) | [../../lab/results/pytest-core.txt](../../lab/results/pytest-core.txt) |
| Edge + FROZEN | `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` | `18 passed` (`5 edge + 13 frozen`, `exit code = 0`) | [../../lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt) |
| Content scope | `python lab/tools/test_lab.py lab/tests/test_content_scope.py -q` | `5 passed` (`exit code = 0`) | Chạy xác minh bổ sung |

---

## 4. Quyết định kỹ thuật

**Quyết định chọn phân tích:** Thứ tự **ghi Sink trước — commit offset sau** (ngữ nghĩa **At-least-once**) kết hợp với **Idempotent Merge Sink** (upsert theo `shipment_id` + monotonic LSN guard + delete watermark).

- **Đầu vào:** Chuỗi sự kiện CDC sắp theo LSN từ `broker.poll_ordered_by_lsn(topic, group_id)` có chứa cập nhật nhiều lần, sự kiện xóa `op="d"`, tombstone `value=None` và bản ghi duplicate retry (`LX-2002`, `lsn=109`).
- **Đầu ra:** Bảng `cod_settlement` luôn hội tụ đúng `5` dòng, `2,650,000` VND và cùng SHA-256 `f5f29671...` dù consumer crash ở `crash_after_n = 2, 4, 8`.
- **Đánh đổi:**
  - Nếu commit offset *trước* khi ghi Sink (At-most-once), khi consumer crash giữa batch sẽ **mất vĩnh viễn** các thông điệp chưa kịp ghi vào Sink.
  - Chọn ghi Sink trước, commit offset sau loại bỏ nguy cơ mất dữ liệu nhưng chấp nhận dữ liệu bị **replay trùng lặp** khi crash trước điểm commit.
  - Vì vậy trách nhiệm đảm bảo đúng kết quả được chuyển xuống tầng Sink: `Merge Sink` tốn chi phí kiểm tra khóa chính/LSN và quản lý trạng thái xóa cao hơn `Append Sink`, nhưng tránh được sai lệch tổng COD do nhân đôi dòng.
- **Phân biệt mô phỏng vs. production:**
  - *Trong engine SQLite cục bộ:* một consumer đơn luồng, offset lưu trong dictionary trong RAM, không có mạng, không có rebalance, `CodSinkTable` dùng SQLite in-memory và `_delete_lsn` lưu trong RAM của tiến trình.
  - *Trong môi trường production:* phải xử lý consumer group rebalance (có thể gây duplicate song song giữa các worker), lưu delete watermark bền vững (hoặc soft-delete với cột `is_deleted` + `last_lsn` như mẫu dbt), quản lý khóa/chi phí `MERGE` trên data warehouse phân tán, và giám sát `pg_replication_slots` + `max_slot_wal_keep_size` để tránh đầy ổ đĩa WAL.

---

## 5. Khó khăn và cách xử lý

1. **Xử lý bản ghi Tombstone (`value = None`) ở M1 và M3:**
   - *Vấn đề:* Khi xóa cứng một vận đơn, CDC phát sự kiện `op="d"` theo sau bởi một tombstone có `value=None`. Nếu consumer truy cập thẳng `msg.value["op"]` hoặc `e["value"]["op"]` sẽ ném `TypeError`; ngược lại nếu bỏ qua luôn việc cập nhật `max_offset_by_partition` thì consumer không tiến offset trên partition chỉ có tombstone.
   - *Cách xử lý:* Kiểm tra rõ `isinstance(e["value"], dict)` (M1) và `if msg.value is None:` (M3) trước khi đọc payload, vẫn ghi nhận offset cao nhất của partition và tăng `processed += 1` mà không ghi vào sink.
   - *Kiểm tra lại:* Vượt qua `test_m1_cdc_captures_delete_tombstone_and_intermediate_hops` và `test_tombstone_only_batch_does_not_crash_consumer`.
2. **Không commit offset khi xảy ra crash trong M3:**
   - *Vấn đề:* Nếu đặt `broker.commit_offset(...)` trong vòng lặp sau từng thông điệp hoặc trong khối `finally`, khi tiêm `SimulatedCrashError` offset sẽ bị đẩy lên trước khi hoàn tất batch và làm sai lệch kịch bản replay.
   - *Cách xử lý:* Chỉ tích lũy `max_offset_by_partition` trong vòng `for`, ném `SimulatedCrashError` khi `processed == crash_after_n`, và chỉ gọi `commit_offset(..., highest_offset + 1)` sau khi vòng `for` kết thúc trọn vẹn không lỗi.
   - *Kiểm tra lại:* Vượt qua cả `test_m3_crash_and_replay_merge_sink_matches_golden_checksum`, `test_m3_crash_and_replay_detects_append_sink_corruption`, `test_multiple_crashes_still_match_golden_checksum` (`crash_after_n=2, 8`) và `test_append_control_isolates_replayed_rows`.
3. **Lưu log kiểm thử UTF-8 sạch trên Windows PowerShell 5.1:**
   - *Vấn đề:* Lệnh `Tee-Object -FilePath` trên Windows PowerShell 5.1 mặc định xuất UTF-16LE (Git có thể nhận diện nhầm là file nhị phân).
   - *Cách xử lý:* Chuyển hướng trực tiếp stdout/stderr thật của tiến trình pytest sang `lab/results/pytest-core.txt` và `lab/results/pytest-edge.txt` ở định dạng ASCII/UTF-8 nguyên bản, không chỉnh sửa tay nội dung output.
   - *Kiểm tra lại:* Đọc kiểm tra trực tiếp hai file log (`10 passed in 0.12s` và `18 passed in 8.37s`) và xác minh `git diff` hiển thị văn bản sạch.

---

## 6. Tự đánh giá và sử dụng AI

### 6.1. Tự đánh giá đối chiếu với `docs/RUBRIC.md`

| Tiêu chí | Điểm tối đa | Trạng thái kỹ thuật & bằng chứng | Tự đánh giá |
|---|---:|---|---|
| CP1 / M1 — Delete Visibility | 15 | `2/2 passed`, commit `10cf79c`, log [pytest-core.txt](../../lab/results/pytest-core.txt) | Đạt yêu cầu kỹ thuật; cần ôn lại cơ chế WAL và tombstone cho vấn đáp |
| CP2 / M2 — Transactional Outbox | 20 | `3/3 passed`, commit `5c95eb6`, log [pytest-core.txt](../../lab/results/pytest-core.txt) | Đạt yêu cầu kỹ thuật; nắm rõ cơ chế rollback tránh Dual Write và partition key `aggregateid` |
| CP3 / M3 — Crash-and-Replay Proof | 35 | `2/2 core passed`, `5/5 edge passed`, commit `7651078`, đủ 4 lượt đối chứng | Đạt đủ cả 2 tiêu chí bắt buộc; cần nắm chắc vai trò LSN guard và delete watermark khi `crash_after_n=8` |
| CP4 / M4 — Replication Slot Hygiene | 15 | `1/1 passed`, commit `116c819`, log [pytest-core.txt](../../lab/results/pytest-core.txt) | Đạt yêu cầu kỹ thuật; phân biệt được lúc nào dùng Heartbeat và lúc nào mới Drop Slot |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | `2/2 passed`, commit `3d4ab42`, log [pytest-core.txt](../../lab/results/pytest-core.txt) | Đạt yêu cầu kỹ thuật; lưu ý không suy rộng bộ kiểm mô phỏng thành toàn bộ Schema Registry production |
| **Tổng điểm chính (tự ước lượng kỹ thuật)** | **100** | `FROZEN OK 17/17`, `10/10 core`, `18/18 edge+frozen`, `5/5 content_scope` | **Điểm chính thức phụ thuộc đánh giá code và vấn đáp trực tiếp của TA/Coach** |

### 6.2. Khai báo sử dụng AI (minh bạch)

- **Công cụ AI đã sử dụng:**
  - **Antigravity / Gemini:** Hỗ trợ khảo sát cấu trúc repository và quy định, triển khai 7 hàm TODO trong `lab/src/template.py`, chạy kiểm thử thật trong môi trường `.venv` (`check_frozen.py`, `autograder`, `test_edge_cases.py`, `test_frozen.py`, `test_content_scope.py`), lưu log thực tế, quản lý commit theo milestone, và hỗ trợ tổng hợp/hoàn thiện văn bản báo cáo này (sau khi học viên xác nhận đã trao đổi và được coach cho phép ngoại lệ).
  - **ChatGPT:** Hỗ trợ phân tích yêu cầu đề bài, giải thích khái niệm và lập bản nháp khung nội dung báo cáo ban đầu.
- **Tính trung thực của bằng chứng:** Mọi số liệu, mã băm SHA-256, commit SHA và nội dung hai file log [pytest-core.txt](../../lab/results/pytest-core.txt), [pytest-edge.txt](../../lab/results/pytest-edge.txt) đều xuất phát trực tiếp từ quá trình chạy chương trình thật trên máy, không tự tạo hay sửa tay kết quả kiểm thử, không chỉnh sửa bất kỳ file FROZEN nào.
- **Trách nhiệm tự kiểm chứng của học viên:** Học viên tự rà soát toàn bộ nội dung báo cáo này, đọc lại mã nguồn [lab/src/template.py](../../lab/src/template.py) và [lab/src/pipeline_engine.py](../../lab/src/pipeline_engine.py), tự chạy kiểm chứng lại trên máy trước khi nộp link lên LMS, và tự chịu trách nhiệm giải trình trực tiếp từng phần khi vấn đáp với TA/Coach.

---

## 7. Tài liệu tham khảo

1. [README.md](../../README.md) — Tổng quan và hướng dẫn thiết lập Lab 18.
2. [docs/student_guide.md](../../docs/student_guide.md) — Hướng dẫn thực hành chi tiết M1–M5 và Stretch S1.
3. [docs/CHECKPOINTS.md](../../docs/CHECKPOINTS.md) — Mô tả mục tiêu và tiêu chí tự kiểm CP0–CP5.
4. [docs/RUBRIC.md](../../docs/RUBRIC.md) — Thang điểm 100 và điều kiện đạt/FROZEN.
5. [docs/RULES.md](../../docs/RULES.md) — Quy định làm bài, bằng chứng và sử dụng AI.
6. [docs/SUBMISSION.md](../../docs/SUBMISSION.md) — Quy cách nộp bài và checklist trước khi nộp.
7. [docs/references/README.md](../../docs/references/README.md) và thư mục `docs/references/docker/` — Phạm vi mô phỏng và cấu hình Docker/Debezium/dbt tham khảo.
8. PostgreSQL Documentation — Logical Decoding Concepts: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
9. Debezium Documentation — Outbox Event Router SMT: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html
