a

## Trang sắp xếp bài đăng

`/ig_folder_schedule` gửi vào Discord một link `…/sap-xep/?batch=…&k=…`. Trang này do chính bot phục vụ:

- Lưới 3 cột đúng khung cắt của trang cá nhân Instagram, hiện đúng **ảnh bìa** (video thì lấy khung hình đầu). Kéo để đổi thứ tự, × để bỏ bài.
- Bấm vào bài: xem lớn, chọn ảnh / video khác làm bìa, soi đường cắt, đánh dấu đồ thuỷ tinh, đặt màu nền riêng.
- Màu nền: nền gốc, cùng màu, hoặc so le 2 đến 4 màu. **Chỉ ảnh bìa được đổi nền**, các ảnh sau giữ nguyên. Bóng đổ thật của ảnh được giữ lại.
- Bài chỉ được đăng sau khi bấm **Lên lịch**. Sửa lại được cho tới 2 phút trước giờ đăng.

Thứ tự mặc định trong một bài: ảnh đầu tiên → video → các ảnh còn lại.

| Biến môi trường | Để làm gì |
|---|---|
| `POSTER_APP_PASSWORD` | Mật khẩu của tool poster, để xin đường cắt nền. Thiếu thì tắt phần đổi màu, phần còn lại vẫn chạy. |
| `DRIVE_SAVE_URL` | Link Apps Script để cất ảnh đã đổi nền vào folder riêng trên Drive (xem dưới). Thiếu thì ảnh chỉ nằm tạm trên máy của bot: bot khởi động lại là mất, bài sẽ dừng và báo Discord. |
| `POSTER_BASE_URL`, `RENDER_DIR` | Không bắt buộc: đổi địa chỉ tool poster / thư mục tạm. |

### Folder ảnh đổi nền trên Drive

Tài khoản dịch vụ của bot không có dung lượng Drive nên không tự tạo file được. `apps-script/luu-anh-drive.gs` chạy bằng tài khoản của chủ Drive để tạo hộ:

1. Đăng nhập bằng tài khoản **chủ** folder `1. Ảnh / NỘI THẤT`. script.google.com → New project → dán cả file → Save.
2. Deploy → New deployment → Web app. Execute as: **Me**. Who has access: **Anyone**. Deploy, rồi cho phép quyền Drive.
3. Mở link kết thúc bằng `/exec` trên trình duyệt: phải hiện "OK. Ảnh sẽ được lưu vào…". Rồi dán link đó vào biến `DRIVE_SAVE_URL`. Coi link này như mật khẩu.

Mở link lần đầu là script tạo folder `1. Ảnh / NỘI THẤT / ảnh thay nền` (hoặc dùng folder trùng tên đã có); lần lên lịch đầu nó tự chia sẻ folder cho bot. Đừng tạo folder con đặt tên theo SKU trong đó: website lấy ảnh theo tên folder. Đổi tên hay dời folder đều được. Bot không tự xoá ảnh trong đó; đừng xoá ảnh của bài chưa đăng.

Lựa chọn của từng bài nằm ở cột R (`media_plan`) của sheet QUEUE; bot tự thêm cột này ở lần lên lịch đầu tiên.

Sửa giao diện: mã nguồn ở `web/`, bản dựng ở `sorter-dist/` được cất vào git vì Railway không dựng giao diện.

```bash
cd web && pnpm install
node dev/bot-gia.cjs <thư mục ảnh thử>   # chạy trang với Drive / Sheet / tool poster giả
pnpm test && pnpm build                  # dựng lại sorter-dist, nhớ commit cả thư mục đó
node ../sorter.test.js                   # test phía bot
```

Ảnh bề mặt trong `web/public/van` lấy từ Poly Haven (CC0). Phông chữ Be Vietnam Pro (OFL 1.1).
