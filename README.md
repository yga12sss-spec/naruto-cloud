# Ninja Rebirth Cloud (Render Free + Hugging Face LFS Auto-Save)

Kiến trúc chạy 24/7 miễn phí trên **Render.com Free Web Service (512MB RAM)** kết hợp **Hugging Face Private Dataset (Git LFS)** lưu code & auto-save người chơi.

## Biến môi trường cần đặt trên Render (Environment Variables)
- `HF_REPO`: `yvippro11/naruto-save`
- `HF_TOKEN`: Token Hugging Face (có quyền Write)
- `ADMIN_KEY`: Mật khẩu trang `/pay/admin` và `/gm` (đặt trong Environment Variables của Render)
- `PUBLIC_PORT`: `443`

## Endpoints
- `/pay/ping` — Health check nhẹ
- `/pay/diag` — Xem RAM, cổng, trạng thái backup HF và log
- `/pay/admin` — Bảng điều khiển Admin (xem tài khoản, tạo Giftcode, bấm lưu Save lên HF khẩn cấp)
- `/gm` — Web GM cấp đồ, cấp tướng, max VIP
- `/rpc` — WebSocket game server
