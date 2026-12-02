# Báo cáo thực hành — Lab 18: Data Pipelines

## 1. Thông tin và phạm vi

- Họ và tên: Vũ Quang Dũng.
- MSSV: 2A202603486; lớp: L3A.
- Ngày lập báo cáo: 02/12/2026 (GMT+7).
- Repo: [K5-L3L4-Track2-DAY18-VuQuangDung-2A202603486-Data-Pipelines](https://github.com/qdung2003/K5-L3L4-Track2-DAY18-VuQuangDung-2A202603486-Data-Pipelines).
- Code được phân tích: [lab/src/template.py](../../lab/src/template.py), hoàn thiện M1–M5 tại commit `010c26f`.
- Mốc bằng chứng có sẵn: commit `bd3ff8f`, bổ sung log và báo cáo cá nhân.
- Môi trường tạo log trong `lab/results`: Windows 11 (10.0.26200), Python 3.13.15 cài trên máy (`D:\thuVien\python\python.exe`, không qua `.venv`), pytest 8.4.2, pluggy 1.7.0, theo header của [pytest-core-verbose.txt](../../lab/results/pytest-core-verbose.txt).
- Môi trường kiểm chứng lại: Windows 11, Python 3.13.15, pytest 8.4.2; chạy Python trực tiếp từ `.venv\Scripts\python.exe`.

Bài thực hành dùng dữ liệu vận đơn và tiền thu hộ (COD) tổng hợp của LogiX-VN. Mục tiêu là quan sát thay đổi dữ liệu bằng CDC, ghi nghiệp vụ cùng outbox trong một giao dịch, kiểm chứng tính đúng đắn sau consumer crash/replay, theo dõi WAL bị giữ bởi replication slot và kiểm tra tương thích schema BACKWARD.

## 2. Cách triển khai

Các chức năng được triển khai trong `template.py`, sử dụng engine SQLite và các lớp mô phỏng được cấp. Luồng CDC đọc thay đổi từ WAL theo thứ tự LSN, đưa sự kiện vào broker cục bộ rồi áp dụng vào sink. Nhánh transactional outbox ghi vận đơn và sự kiện trong cùng giao dịch, sau đó định tuyến sự kiện theo loại aggregate và mã vận đơn.

Consumer ghi sink trước khi commit offset để thực hiện cơ chế at-least-once. Nếu tiến trình lỗi sau khi ghi nhưng chưa commit, sự kiện sẽ được đọc lại. Sink merge dùng khóa `shipment_id` và thông tin LSN để xử lý việc đọc lại; sink append được dùng làm đối chứng vì mỗi lần xử lý đều chèn thêm dòng.

## 3. Kết quả theo milestone

### M1 — Delete Visibility

Hàm `run_delete_visibility_drill` tạo replication slot trước khi nạp dữ liệu, cập nhật vận đơn `LX-HOP-001` qua nhiều trạng thái và xóa cứng `LX-DEL-001`. Sau đó hàm so sánh ảnh chụp batch với các sự kiện CDC.

| Quan sát | Batch | CDC |
|---|---|---|
| Vận đơn `LX-DEL-001` bị xóa | Không còn dòng để nhận biết thao tác xóa | Có một sự kiện `op="d"`, `after=None` |
| Tombstone cho vận đơn bị xóa | Không có | Có một bản ghi với `value=None` |
| Trạng thái `DELIVERY_FAILED` | Không thấy | Có trong lịch sử thay đổi |
| Chuỗi trạng thái của `LX-HOP-001` | Chỉ thấy trạng thái cuối | `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` |

Batch trả về 9 vận đơn ở trạng thái hiện tại. Vì dòng bị xóa đã biến mất và trạng thái trung gian đã bị cập nhật, ảnh chụp hiện tại không đủ để suy ra hai thay đổi này. CDC giữ lịch sử thay đổi đã commit nên quan sát được cả thao tác xóa và trạng thái trung gian. Tombstone được kiểm tra riêng trước khi truy cập nội dung sự kiện để tránh xử lý `None` như một đối tượng dữ liệu.

Bằng chứng: hai test M1 trong [log core chi tiết](../../lab/results/pytest-core-verbose.txt) và kết quả gọi lại hàm trong lần kiểm chứng báo cáo.

### M2 — Transactional Outbox

Hàm `write_order_and_outbox_atomic` đặt thao tác ghi `cod_shipments` và `outbox_events` trong cùng `with db.transaction()`. Khi thành công, mỗi bảng có một dòng tương ứng. Khi bật `fail_after_order=True`, hàm phát sinh `RuntimeError` giữa hai lần ghi và giao dịch rollback; cả hai bảng đều rỗng.

Cách này xử lý khoảng hở dual write: nếu ghi vận đơn và phát sự kiện bằng hai thao tác độc lập, lỗi giữa chừng có thể để lại vận đơn không có sự kiện. Outbox bảo đảm dữ liệu nghiệp vụ và bản ghi sự kiện cùng commit hoặc cùng rollback trong cơ sở dữ liệu nguồn. Việc chuyển tiếp sự kiện đến broker vẫn cần cơ chế xử lý đọc lại ở phía sau.

Hàm `route_outbox_event` tạo topic `logix.outbox.event.Shipment`, dùng `aggregateid` làm key, phân tích payload JSON và gắn headers `event_id`, `event_type`. Ba sự kiện của `LX-KEY-99` vào cùng partition và giữ thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED` trong mô phỏng với số partition cố định. Bảo đảm này áp dụng cho cùng key, không tạo thứ tự toàn cục giữa mọi vận đơn.

Bằng chứng: ba test M2 trong [log core chi tiết](../../lab/results/pytest-core-verbose.txt), bao gồm commit, rollback và routing.

### M3 — Crash-and-Replay Proof

Hàm `consume_batch_with_sink` đọc các thông điệp chưa commit theo thứ tự LSN. Với `op` thuộc `c`, `u`, `r`, consumer gọi upsert hoặc append tùy chế độ sink; với `op="d"`, merge thực hiện xóa còn append bỏ qua. Tombstone không ghi vào sink nhưng vẫn được tính là thông điệp đã xử lý. Sau khi cả batch hoàn tất, consumer commit offset kế tiếp cho từng partition đã đọc.

Thí nghiệm dùng `crash_after_n=4`, gây lỗi sau thông điệp thứ tư và trước khi commit offset. Mỗi lượt chạy có broker và sink riêng để các kết quả độc lập. Sau lỗi, lượt replay dùng lại sink đã ghi dở và đọc từ các offset chưa commit.

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 của snapshot |
|---|---:|---:|---|
| Merge, không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge, crash + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append, không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append, crash + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp golden ở cả số dòng, tổng COD và checksum; `merge_matches_golden=True`. Engine upsert theo khóa vận đơn, chặn cập nhật có LSN cũ và lưu mốc LSN của thao tác xóa để ngăn sự kiện cũ làm sống lại dòng đã xóa. Vì vậy, đọc lại không tạo thêm bản ghi hoặc ghi đè trạng thái mới bằng trạng thái cũ trong thí nghiệm.

Append không biểu diễn trạng thái hiện tại của vận đơn: các lần tạo/cập nhật đều thành dòng mới và thao tác xóa không loại bỏ dòng trước đó. Ngay cả khi không crash, append đã nhiều hơn golden **7 dòng và 5.200.000 đồng**. Đây là chênh lệch do cách lưu append so với trạng thái cuối.

Tác động riêng của replay được đo bằng cách so hai lượt append: **16 − 12 = 4 dòng**, tương ứng **10.900.000 − 7.850.000 = 3.050.000 đồng** tăng thêm. Do đó, `append_corrupted=True` và `replay_extra_rows=4`. Lượt append không crash là đối chứng cần thiết để tách phần tăng thêm do replay khỏi chênh lệch vốn có của append.

Bằng chứng: [smoke-run.txt](../../lab/results/smoke-run.txt), hai test M3 trong [log core chi tiết](../../lab/results/pytest-core-verbose.txt), cùng các test biên `test_multiple_crashes_still_match_golden_checksum` và `test_append_control_isolates_replayed_rows` thuộc bộ [edge](../../lab/results/pytest-edge.txt). Các checksum đầy đủ trong bảng cũng được đối chiếu bằng cách gọi lại `run_crash_and_replay_proof()`.

### M4 — Replication Slot Hygiene

Hàm `run_slot_hygiene_drill(32768, 12)` tạo slot, dừng connector rồi sinh 12 lần ghi WAL ngoài luồng CDC. Slot chưa xác nhận tiến độ khiến WAL phải được giữ lại.

| Đại lượng | Kết quả |
|---|---:|
| Ngưỡng cảnh báo | 32.768 byte |
| Lag khi connector dừng | 50.918 byte |
| Cảnh báo vượt ngưỡng | `True` |
| Lag sau resume và heartbeat | 0 byte |
| WAL còn giữ sau drop slot và reclaim | 0 byte |

Khi connector tiếp tục hoạt động, heartbeat trên bảng thuộc publication giúp xác nhận tiến độ qua phần WAL đã phát sinh. Trong mô phỏng, thao tác này đưa lag về 0. Khi dừng đồng bộ lâu dài, drop slot rồi reclaim giải phóng WAL bị giữ; đổi lại, không còn vị trí tiếp tục CDC của slot cũ và cần kế hoạch khởi tạo lại nếu dùng tiếp.

Bằng chứng: test M4 trong [log core chi tiết](../../lab/results/pytest-core-verbose.txt) và lần gọi lại hàm để lấy đủ ba số liệu về lag, heartbeat và WAL retention.

### M5 — Schema Evolution BACKWARD

Hàm `check_schema_evolution_backward` so candidate schema với phiên bản mới nhất đã đăng ký. BACKWARD được hiểu là schema của consumer mới có thể đọc dữ liệu do producer cũ tạo ra.

| Schema | Kết quả | Giải thích |
|---|---|---|
| v1 | Chấp nhận, version 1 | Chưa có schema trước đó |
| v2 | Chấp nhận, version 2 | Thêm `cod_fee_vnd` có default `0` |
| v3 | Từ chối | Thêm trường bắt buộc `customs_clearance_code` không có default |
| v4 | Từ chối | Đổi `cod_amount_vnd` từ `int` sang `string` |

Default ở v2 giúp đọc bản ghi cũ chưa có trường phí. Ngược lại, v3 thiếu giá trị để điền cho trường bắt buộc mới; v4 làm kiểu dữ liệu cũ không còn phù hợp. Hai schema bị từ chối trả về `registered_version=None`, nêu rõ `breaking_fields` và lý do, không làm tăng phiên bản registry.

Bằng chứng: hai test M5 trong [log core chi tiết](../../lab/results/pytest-core-verbose.txt) và output v1–v4 trong [smoke-run.txt](../../lab/results/smoke-run.txt).

## 4. Kiểm chứng và khả năng tái hiện

Các lệnh sau đã được chạy lại từ thư mục gốc khi lập báo cáo:

```powershell
.venv\Scripts\python.exe lab/tools/check_frozen.py
.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
```

Kết quả: **FROZEN OK: 17/17 protected files match**, **10 test core passed** và **18 test edge/FROZEN passed**. Mỗi lượt pytest có một `PytestCacheWarning` do môi trường không cho ghi thư mục cache `.pytest_cache`; các test vẫn kết thúc thành công với exit code 0. Lần kiểm chứng này không ghi đè log có sẵn trong `lab/results`.

Các log đã lưu gồm [pytest-core.txt](../../lab/results/pytest-core.txt), [pytest-edge.txt](../../lab/results/pytest-edge.txt), [pytest-core-verbose.txt](../../lab/results/pytest-core-verbose.txt) và [smoke-run.txt](../../lab/results/smoke-run.txt). Log core chi tiết liệt kê từng test M1–M5; log edge dạng tóm tắt xác nhận kết quả của bộ kiểm thử biên và FROZEN.

## 5. Quyết định kỹ thuật và vấn đề cần xử lý

Quyết định chính là ghi sink trước khi commit offset và dùng merge có khả năng xử lý lặp. Nếu commit trước khi ghi sink, crash có thể khiến thông điệp bị bỏ qua dù dữ liệu chưa được lưu. Ghi trước cho phép đọc lại sau lỗi nhưng yêu cầu sink không tạo tác động trùng. Bốn lượt đối chứng M3 cho thấy sự khác biệt này bằng dữ liệu thực thi.

Ba vấn đề kỹ thuật cần chú ý trong code là phân biệt tombstone với delete envelope, commit offset riêng cho từng partition và ngăn sự kiện cũ khôi phục vận đơn đã xóa. Code lần lượt kiểm tra `msg.value is not None`, lưu offset lớn nhất của từng partition rồi commit `offset + 1`, và sử dụng upsert/delete có kiểm tra LSN của engine.

**Khó khăn thực tế: pytest không tạo được thư mục tạm.**

- Lỗi: khi chạy `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` (bước này chạy qua Claude Code), 12 test của `test_frozen.py` lỗi ở bước setup với `PermissionError: [WinError 5] Access is denied: 'C:\Users\LAPTOP\AppData\Local\Temp\pytest-of-LAPTOP'`. Các test này dùng fixture `tmp_path` để chép repo ra thư mục tạm. Thư mục `pytest-of-LAPTOP` có từ ngày 17/11/2026 và tài khoản hiện tại không còn quyền truy cập (không đọc được ACL), nên lỗi thuộc về máy, không do code bài làm. Chạy lại bằng PowerShell vẫn ra cùng lỗi.
- Cách tái hiện: chạy lệnh trên khi thư mục `pytest-of-LAPTOP` bị khóa quyền vẫn còn tồn tại.
- Cách xử lý: đặt biến môi trường `PYTEST_DEBUG_TEMPROOT` trỏ tới một thư mục ghi được trước khi chạy pytest; không sửa test, cấu hình hay file khóa. Cả hai log `pytest-core.txt` và `pytest-edge.txt` được tạo với thiết lập này. Cách xử lý triệt để là xóa thư mục `pytest-of-LAPTOP` bằng PowerShell quyền Administrator.
- Kiểm tra lại: cùng lệnh cho `18 passed`; `check_frozen.py` vẫn báo `FROZEN OK: 17/17`.

## 6. Tự đánh giá, giới hạn và sử dụng AI

Đối chiếu [rubric](../../docs/RUBRIC.md), code và kiểm thử có bằng chứng cho cả năm checkpoint: M1 quan sát delete/trạng thái trung gian; M2 commit/rollback nguyên tử và routing; M3 merge khớp golden đồng thời đo riêng sai lệch replay của append; M4 cảnh báo và giải phóng WAL; M5 chấp nhận/từ chối schema đúng các trường hợp được cấp. Kết quả test là cơ sở tự kiểm tra; điểm chính thức còn phụ thuộc việc giải thích code và đánh giá của TA.

Engine chỉ mô phỏng WAL, replication slot, Kafka và registry trên SQLite/bộ nhớ cục bộ. Kết quả chưa chứng minh phục hồi khi toàn bộ tiến trình hoặc máy chủ khởi động lại, độ bền metadata LSN qua restart, hành vi mạng hay thứ tự toàn cục giữa partition trên Kafka thật. Consumer dùng at-least-once với sink xử lý lặp; thí nghiệm không chứng minh một giao dịch exactly-once xuyên hệ thống. Bộ kiểm schema chỉ áp dụng các quy tắc BACKWARD giản lược được triển khai trong bài, không bao quát Schema Registry thực tế.

Phần Docker/dbt không nằm trong phạm vi kiểm chứng của báo cáo này; không có bằng chứng chạy hạ tầng đó được sử dụng.

## 7. Tài liệu và bằng chứng tham khảo

- [Hướng dẫn học viên](../../docs/student_guide.md), [bài tập](../../docs/exercises.md) và [checkpoint](../../docs/CHECKPOINTS.md): yêu cầu thực hành M1–M5.
- [Rubric](../../docs/RUBRIC.md) và [hướng dẫn nộp bài](../../docs/SUBMISSION.md): tiêu chí đánh giá và sản phẩm cần nộp.
- [Code triển khai](../../lab/src/template.py) và [engine được cấp](../../lab/src/pipeline_engine.py): cơ chế xử lý sự kiện, transaction, sink và schema.
- [Bộ kiểm thử core](../../lab/tests/autograder/test_lab.py), [test biên](../../lab/tests/test_edge_cases.py) và các log được dẫn ở trên: bằng chứng hành vi.

Không tra cứu hoặc sử dụng thêm nguồn bên ngoài repo trong lần soạn báo cáo này.
