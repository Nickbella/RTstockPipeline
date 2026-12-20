# RTstockPipeline

## Đối soát Gold theo ngày giao dịch Việt Nam

Chạy từ thư mục dự án trên máy đang vận hành Compose, với file .env hiện có và
dịch vụ db đang chạy. Chọn ngày đã kết thúc và chờ archiver ghi hết dữ liệu.
Thay 2026-10-23 và FPT bằng ngày và mã có dữ liệu. Các lệnh dùng Bash.

```bash
docker compose ps db
docker compose build app
docker compose run --rm --no-deps -v "$PWD/tools:/app/tools:ro" app python -m tools.validate_gold --date 2026-10-23 --symbol FPT
```

Bỏ --symbol FPT để quét tất cả mã trong ngày. Truy vấn toàn thị trường có thể
tốn tài nguyên, nên chạy ngoài giờ. Công cụ dùng DATABASE_URL từ service app,
mở một transaction REPEATABLE READ, READ ONLY. Các thư mục tools và tests
được gắn khi chạy vì Dockerfile hiện chưa sao chép chúng vào image.

```bash
docker compose run --rm --no-deps -v "$PWD/tools:/app/tools:ro" -v "$PWD/tests:/app/tests:ro" app python -m unittest discover -s tests -v
```

Có thể chạy trực tiếp với Python 3.13, psycopg[binary], tzdata và biến môi trường
DATABASE_URL trỏ tới PostgreSQL (ưu tiên tài khoản chỉ đọc).

```bash
python -m tools.validate_gold --date 2026-10-23 --symbol FPT
python -m unittest discover -s tests -v
```

### Đọc kết quả

Mã thoát 0 khi mọi kiểm tra đạt, 1 khi có chênh lệch, cảnh báo hoặc thiếu dữ liệu,
2 khi sai tham số, lỗi kết nối hay truy vấn. Xem mã bằng `echo $?` ngay sau lệnh.
Mỗi loại lỗi có tối đa ba ví dụ theo giờ Việt Nam. Top symbols đếm lượt cảnh báo
chi tiết, một phút có thể có nhiều lỗi.

- **Thời gian**. Kiểm tra kiểu timestamptz trong Silver/Gold, ngày Việt Nam,
  bucket tròn phút và thời gian dự phòng của collector. offset_7h đếm độ lệch
  tuyệt đối giữa giờ nhận và sự kiện khoảng 7 giờ (±5 phút). Kiểm tra payload
  DNSE gốc để xác nhận quy ước transactTime. received_after_grace đếm trade
  nhận sau cuối phút hơn 10 giây. Số bị loại thực tế phụ thuộc watermark trong RAM.
- **OHLCV**. Mẫu số là hợp các khóa mã/phút của nến DNSE, Gold và order flow.
  Chọn bản DNSE có last_updated mới nhất, sau đó ưu tiên giờ nhận và khóa Kafka.
  So sánh chính xác 5 trường theo phút bắt đầu, cùng đơn vị đã lưu. Trade đã
  nhân 10 trong normalizer. Nếu lệch có hệ thống, xác minh đơn vị, nhãn phút và
  phiên ATO/ATC trước khi sửa. max_abs và max_pct là sai số lớn nhất trên các
  cặp có số liệu, bỏ mẫu số 0 khi tính phần trăm theo DNSE.
- **Order flow**. Kiểm tra buy + sell + unknown = volume, delta = buy − sell
  và CVD cộng dồn delta theo mã từ đầu ngày. Kiểm tra này dùng phân loại đã lưu.
- **Khối ngoại**. So snapshot cuối phút theo mã và investorType với Gold,
  kiểm tra chênh lệch lũy kế và net trong view. JSON giả định các khóa dạng
  totalBuyVolume, totalSellVolume, totalBuyAmount, totalSellAmount hoặc snake_case.
  foreign_unmapped báo thiếu khóa hoặc giá trị không đọc được. foreign_null báo
  trường Gold trống. Hiện config/schema.json chưa khai báo foreign_trading nên
  Silver giữ JSON và Gold có thể thiếu số liệu. View lấy mốc đầu bằng 0.
  foreign_late_start (sau 09:15) và foreign_gap (cách hơn một phút) cần xem
  lại vì có thể do nghỉ trưa hoặc không có cập nhật. Chênh lệch khi đó phản ánh
  cả khoảng giữa hai snapshot. Không suy ra mất dữ liệu chỉ từ cảnh báo này.
