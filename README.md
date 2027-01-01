a

## Trang sắp xếp bài đăng

`/ig_folder_schedule` gửi vào Discord một link `…/sap-xep/?batch=…&k=…`. Trang này do chính bot phục vụ:

- Lưới 3 cột đúng khung cắt của trang cá nhân Instagram, hiện đúng **ảnh bìa** (video thì lấy khung hình đầu). Kéo để đổi thứ tự, × để bỏ bài.
- Bấm vào bài: xem lớn, chọn ảnh / video khác làm bìa, soi đường cắt, đánh dấu đồ thuỷ tinh, đặt màu nền riêng, lấy màu nền từ một ảnh khác của bài hoặc ảnh tải lên từ máy (ảnh này chỉ nằm trong trình duyệt). Bảng Màu nền chung (Cùng màu, So le) cũng lấy màu từ ảnh được.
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

## Flash sale 24 giờ (Màu Mè)

Báo cáo 11h đề xuất món vào thứ 2, 4, 6 → trạm `discord-relay` gọi `POST /flash-sale` → bot soát kho, vẽ tối đa **3 phương án** story với món khác nhau, gửi vào Discord một ảnh đặt cạnh nhau kèm nút **Đăng phương án 1 / 2 / 3** và **Bỏ qua** → có người chọn thì (đổi lại được tới giờ đăng) đúng **18:30** bot soát kho lần nữa, bỏ món đã bán hoặc vừa đổi, rồi đăng story (không đăng bài). Chọn xong thì bot gửi thêm **video từng món** (chạy tối đa 10 ảnh trong folder của món, 0,8 giây một ảnh) để xem trước; khoảng một phút sau story chung, mỗi video lên thành một story riêng. Video lỗi không ảnh hưởng tới story chung. Bot không nhắc sửa giá trong kho: bán được thì nhân viên tự điền giá. 17:30 chưa ai duyệt thì bot nhắc (có người chọn thì tự gỡ tin nhắc), 18:30 vẫn chưa thì không đăng. Instagram lỗi thì thử lại tới 19:00. Bot chỉ đọc kho, không ghi. Đổi ngày giờ: hằng `SLOT` trong `src/flash-sale.js`, và ngày trong tuần ở báo cáo 11h.

| Biến môi trường | Để làm gì |
|---|---|
| `FLASH_SALE_TOKEN` | Mã bí mật giữa trạm và bot. **Thiếu thì cả tính năng tắt.** |
| `FLASH_SALE_CHANNEL_ID` | Kênh gửi bản xem trước. Thiếu thì dùng kênh đầu tiên trong `ALLOWED_CHANNEL_IDS`. |
| `FLASH_SALE_SHOP` | `TEST` để đăng thử lên tài khoản Test (sổ riêng). Thiếu thì là `MAUME`. |
| `FLASH_SALE_FONT_URL` | Không bắt buộc: nơi tải phông chữ, mặc định `https://maume.asia/fonts`. |

Sổ nằm ở tab `FLASH_SALE` của sheet hàng đợi, bot tự tạo. Trạng thái **KHÔNG RÕ** = mất liên lạc với Instagram đúng lúc đăng: mở Instagram xem, bot không tự đăng lại.

```bash
node flash-sale.test.js   # thử không cần mạng
```

## Bài giới thiệu từng món (Màu Mè)

Mỗi sáng trạm `discord-relay` gửi 4 bài vào kênh marketing, mỗi bài một nội dung tiếng Việt kèm bản dịch tiếng Anh. Trạm gọi `POST /bai-viet` để bot cất bài vào tab `BAI_VIET`, rồi gắn vào tin Discord một link riêng của bài đó. Bấm link mở trang `sua-chu`: sửa chữ, sửa ảnh, chọn kênh, chọn giờ, bấm **Chốt**. Lịch nằm chung tab `BAI_CHU_DE` với bài theo chủ đề nên hai loại tự né nhau và cùng né drop. Tới giờ bot soát kho, món đã bán thì không đăng, rồi báo kết quả vào Discord.

- **Không ai bấm Chốt thì không có gì được đăng.**
- Instagram và Facebook đăng cả hai thứ tiếng, giống hệt nhau. Threads chỉ đăng tiếng Việt; dài hơn 500 ký tự thì bot đăng phần đầu kèm ảnh, rồi tự viết phần sau thành bình luận nối tiếp (`src/tach-threads.js`). Việc này cần mã Threads có quyền `threads_manage_replies`; thiếu quyền thì bài vẫn lên, bot nhắn phần còn lại vào Discord để dán tay.
- Ai có link trong tin Discord là sửa và chốt được bài đó, giống nút duyệt flash sale. Chốt hay huỷ đều báo vào kênh. Bài quá 30 ngày thì không chốt được nữa.
- Chìa khoá trong link tính từ `FLASH_SALE_TOKEN`, không cần đặt thêm biến nào. Thiếu mã đó thì tính năng tắt; đổi mã thì link cũ hết dùng.

```bash
node bai-viet.test.js   # thử không cần mạng
```
