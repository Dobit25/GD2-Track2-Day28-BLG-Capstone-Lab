# Định nghĩa tầng Gold & chỉ số kinh doanh (Gold Definition)

Theo [docs/DATA-SPEC.md](DATA-SPEC.md), nhóm thống nhất định nghĩa nhất quán trên toàn bộ pipeline (`gold`), bảng phục vụ (`serving.account_features`) và câu trả lời của agent:

## 1. `gold/account_facts`
Mỗi dòng tương ứng với một khách hàng còn tồn tại trong `silver/accounts`:
- `account_id`: mã khách hàng (`C-xxxx`)
- `display_name`, `region`, `segment`, `status`, `credit_vnd`: lấy từ `silver/accounts`
- `confirmed_orders_count`: số lượng đơn hàng của khách hàng trong `silver/orders` có `status IN ('confirmed', 'paid')`
- `confirmed_total_vnd`: tổng `amount_vnd` của các đơn hàng có `status IN ('confirmed', 'paid')` (bằng `0` nếu chưa có đơn)
- `open_credit_requests`: số lượng yêu cầu hạn mức trong `silver/credit_requests` có `status = 'submitted'`

## 2. `gold/region_summary`
Tổng hợp theo từng `region` từ `gold/account_facts`:
- `region`: tên vùng
- `accounts_count`: số khách hàng trong vùng
- `total_credit_vnd`: tổng hạn mức tín dụng cấp cho các khách hàng trong vùng
- `confirmed_orders_count`: tổng số đơn `confirmed` + `paid`
- `confirmed_total_vnd`: tổng doanh thu xác nhận (`confirmed` + `paid`)

## 3. Tính nhất quán
- Cả bảng Delta `gold/account_facts` (trên MinIO), bảng `serving.account_features` (trong Postgres), endpoint `GET /facts/{account_id}` của `pipeline`, tool `query_gold`, và system prompt của `agent-api` đều dùng chung định nghĩa `status IN ('confirmed', 'paid')` và gắn kèm `gold_version`.

