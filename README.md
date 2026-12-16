# int3105-5-pubsub

| Chương trình | Vai trò | Queue mặc định | Mô tả |
|---|---|---|---|
| `dang_ky.py` | Publisher | *(gửi vào exchange `dang_ky_mon`)* | Gửi thông báo đăng ký môn mới hoặc gửi lại thông báo cũ (giữ nguyên `ma_thong_bao`). |
| `email_service.py` | Subscriber | `q_email` | Nhận thông báo và in `"Đã gửi email cho SV..."`. |
| `hoc_phi.py` | Subscriber | `q_hoc_phi` | Cộng `số tín chỉ × đơn giá` (mặc định `500,000 VNĐ/TC`), lưu trạng thái và in tổng tiền. |
| `thoi_khoa_bieu.py` | Subscriber | `q_thoi_khoa_bieu` | Thêm môn vào danh sách của sinh viên và in toàn bộ danh sách môn. |
| `thong_ke.py` | Subscriber | `q_thong_ke` | Thống kê sĩ số từng môn mà **không cần sửa** `dang_ky.py`. |

### Cấu trúc thông báo

Mỗi thông báo được gửi với `delivery_mode = Persistent` tới fanout exchange `dang_ky_mon` (`durable=True`):

```json
{
  "ma_thong_bao": "TB-20261216-235000-a1b2",
  "ma_sv": "SV001",
  "ma_mon": "INT1434",
  "so_tin_chi": 3
}
```

---

## 1. Cài đặt và khởi chạy

### Bước 1: Bật Docker Compose
```powershell
docker compose up -d
```

- AMQP port: `localhost:5672` (`guest` / `guest`)
- Giao diện quản trị RabbitMQ Management: `http://localhost:15672` (`guest` / `guest`)
![img.png](media/img.png)
### Bước 2: Chạy bằng môi trường ảo `.venv`
Môi trường ảo Python đã được tạo sẵn tại `.venv` với thư viện `pika`. 
Nếu cần tạo lại trên máy khác:

```powershell
pip install -r requirements.txt
```

Chạy kiểm thử đơn vị (không cần RabbitMQ):

```powershell
.\.venv\Scripts\python.exe -m unittest -v test_logic.py
```

---

## 2. Trả lời câu hỏi
### Câu 1: Đăng ký 1 môn: Email, Học phí, Thời khóa biểu có đều nhận được thông báo không?
Mở 4 terminal:
- Terminal 1: `.\.venv\Scripts\python.exe email_service.py`
- Terminal 2: `.\.venv\Scripts\python.exe hoc_phi.py --reset`
- Terminal 3: `.\.venv\Scripts\python.exe thoi_khoa_bieu.py --reset`
- Terminal 4: `.\.venv\Scripts\python.exe dang_ky.py --sv SV001 --mon INT1434 --tin-chi 3`

Cả 3 chương trình đều nhận được thông báo.
Vì `dang_ky.py` gửi thông báo lên `dang_ky_mon`, 
còn mỗi chương trình (`Email`, `Học phí`, `Thời khóa biểu`) 
khai báo một **queue riêng** (`q_email`, `q_hoc_phi`, `q_thoi_khoa_bieu`)
bind vào exchange này, nên RabbitMQ sao chép thông báo tới cả 3 queue.
![img.png](media/q1_1.png)
![img.png](media/q1_2.png)
![img.png](media/q1_3.png)
![img.png](media/q1_4.png)
---

### Câu 2: Nếu cả 3 chương trình cùng đọc một hàng đợi thì chuyện gì xảy ra? Vì sao?
Dừng 3 consumer ở Câu 1 (`Ctrl+C`), sau đó khởi động lại cả 3 với cờ `--shared-queue` (cùng đọc `q_chung`):
- Terminal 1: `.\.venv\Scripts\python.exe email_service.py --shared-queue`
- Terminal 2: `.\.venv\Scripts\python.exe hoc_phi.py --shared-queue`
- Terminal 3: `.\.venv\Scripts\python.exe thoi_khoa_bieu.py --shared-queue`
- Terminal 4 (gửi 3 thông báo liên tiếp):
  ```powershell
  .\.venv\Scripts\python.exe dang_ky.py --batch 3 --sv SV001
  ```
Mỗi thông báo chỉ được 1 trong 3 chương trình nhận, 2 chương trình còn lại bị mất thông báo đó. Nguyên nhân là trong RabbitMQ, nhiều consumer cùng lắng nghe một queue sẽ trở thành mô hình **Work Queue / Competing Consumers**: mỗi message trong queue chỉ được giao cho đúng 1 consumer xử lý rồi xóa khỏi queue sau khi ack.
![img.png](media/q2_1.png)
![img.png](media/q2_2.png)
![img.png](media/q2_3.png)
![img.png](media/q2_4.png)
---

### Câu 3: Tắt Học phí, đăng ký 5 môn rồi bật lại: Học phí có nhận đủ 5 không? Nếu mất thì sửa thế nào?

#### Minh họa trường hợp BỊ MẤT (dùng queue tạm `--temp-queue`):
1. Chạy `hoc_phi.py --temp-queue --reset`, rồi nhấn `Ctrl+C` để tắt `hoc_phi.py`. *(Khi consumer ngắt kết nối, queue tạm `exclusive=True, auto_delete=True` bị RabbitMQ xóa ngay lập tức.)*
2. Ở terminal khác, gửi 5 môn:
   ```powershell
   .\.venv\Scripts\python.exe dang_ky.py --batch 5 --sv SV002
   ```
3. Bật lại `hoc_phi.py --temp-queue` → **Kết quả: không nhận được môn nào (mất cả 5).**

#### Sửa để NHẬN ĐỦ 5 (mặc định của `hoc_phi.py`):
1. Chạy `hoc_phi.py --reset` ít nhất 1 lần để queue bền vững `q_hoc_phi` được tạo và bind sẵn vào exchange `dang_ky_mon`.
2. Nhấn `Ctrl+C` để tắt `hoc_phi.py`.
3. Ở terminal khác, gửi 5 môn:
   ```powershell
   .\.venv\Scripts\python.exe dang_ky.py --batch 5 --sv SV002
   ```
4. Bật lại `.\.venv\Scripts\python.exe hoc_phi.py` → `hoc_phi.py` nhận và cộng tiền đủ cả 5 môn.

Nếu dùng queue tạm (`exclusive`/`auto-delete`), khi tắt `Học phí` thì queue biến mất nên sẽ mất cả 5 thông báo. 
Để không mất khi tắt chương trình (hoặc khi RabbitMQ khởi động lại), cần kết hợp 3 cơ chế đã cài đặt mặc định: 
(1) Queue có tên cố định và bền vững (`durable=True`) đã bind sẵn với exchange, 
(2) Message đánh dấu `persistent` (`delivery_mode=2`), 
(3) Ack thủ công (`auto_ack=False` + `basic_ack`) sau khi xử lý xong.
![img.png](media/q3_1.png)
![img.png](media/q3_2.png)
---

### Câu 4: Muốn thêm chương trình Thống kê sĩ số từng môn, có phải sửa chương trình Đăng ký không?

Giữ nguyên `dang_ky.py`, mở thêm Terminal 5 chạy:
```powershell
.\.venv\Scripts\python.exe thong_ke.py --reset
```
Sau đó từ `dang_ky.py` gửi thêm 1–2 đăng ký mới (ví dụ `--sv SV003 --mon INT1434 --tin-chi 3`). 
Cả các chương trình cũ lẫn `thong_ke.py` đều tự động nhận được.

Không cần sửa `dang_ky.py`. Nhờ mô hình Pub/Sub, producer chỉ biết gửi thông báo lên exchange `dang_ky_mon` mà không phụ thuộc danh sách người nhận; chương trình `thong_ke.py` chỉ cần tự tạo queue riêng (`q_thong_ke`) và bind vào exchange đó.
![img.png](media/q4_1.png)
---

### Câu 5: Một thông báo bị gửi 2 lần: học phí có bị cộng 2 lần không? Sửa thế nào?
#### Minh họa trường hợp BỊ CỘNG 2 LẦN (`--no-dedup`):
1. Chạy `.\.venv\Scripts\python.exe hoc_phi.py --reset --no-dedup`
2. Gửi 1 môn rồi gửi lại đúng thông báo đó (giữ nguyên `ma_thong_bao`):
   ```powershell
   .\.venv\Scripts\python.exe dang_ky.py --sv SV001 --mon INT1434 --tin-chi 3
   .\.venv\Scripts\python.exe dang_ky.py --resend-last
   ```
   → **Kết quả:** Học phí bị cộng 2 lần (3,000,000 VNĐ thay vì 1,500,000 VNĐ).
#### Sửa để KHÔNG CỘNG 2 LẦN (mặc định bật chống trùng):
1. Chạy `.\.venv\Scripts\python.exe hoc_phi.py --reset` (mặc định có kiểm tra `ma_thong_bao`)
2. Gửi 1 môn rồi gửi lại đúng thông báo đó:
   ```powershell
   .\.venv\Scripts\python.exe dang_ky.py --sv SV001 --mon INT1434 --tin-chi 3
   .\.venv\Scripts\python.exe dang_ky.py --resend-last
   ```
   → **Kết quả:** Lần 2 in `[BỎ QUA TRÙNG]` và giữ nguyên tổng tiền 1,500,000 VNĐ.

Nếu consumer không kiểm tra trùng lặp, khi cùng một thông báo bị gửi 2 lần (hoặc giao lại ở mức *at-least-once*), 
**học phí sẽ bị cộng 2 lần**. Cách sửa là làm consumer có tính idempotent: gắn cho mỗi thông báo một `ma_thong_bao` 
duy nhất, lưu các `ma_thong_bao` đã xử lý (trong `data/hoc_phi_state.json`), 
và bỏ qua** nếu `ma_thong_bao` đã tồn tại trước khi cộng tiền.
![img.png](media/q5_1.png)