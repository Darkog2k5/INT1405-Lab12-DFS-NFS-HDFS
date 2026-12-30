# Báo cáo thiết kế — Distributed File System (NFS/HDFS) Simulator

## 1. Kiến trúc tổng thể
Hệ thống mô phỏng kiến trúc lai giữa **NFS** (quản lý định danh tệp phi trạng thái và bộ nhớ đệm phía client) và **HDFS** (lưu trữ phân mảnh theo khối, nhân bản dữ liệu và chịu lỗi nút lưu trữ):

```mermaid
flowchart TD
    Client["DFSClient\n(Local TTL Cache + Failover Reader)"]
    Meta["MetadataServer\n(NFS LOOKUP/GETATTR + HDFS NameNode)"]
    DN1["DataNode_1"]
    DN2["DataNode_2"]
    DN3["DataNode_3"]

    Client -->|"LOOKUP / GETATTR / Write Metadata"| Meta
    Client -->|"Read / Write Chunks (SHA-256)"| DN1
    Client -->|"Read / Write Chunks (SHA-256)"| DN2
    Client -->|"Read / Write Chunks (SHA-256)"| DN3
```

- **`MetadataServer`**: Không lưu phiên mở file của client (*stateless*). Quản lý ánh xạ `path -> FileHandle`, bảng metadata (`version`, `mtime`, danh sách `ChunkMetadata`), và điều phối đặt bản sao chunk theo chiến lược Round-Robin trên các `DataNode` đang hoạt động.
- **`DataNode` (`DataNode_1..3`)**: Lưu trữ nội dung từng chunk theo `chunk_id`, hỗ trợ mô phỏng trạng thái `crash()` và `recover()`.
- **`DFSClient`**: Quản lý cache cục bộ theo TTL, thực thi nhất quán Close-to-Open, đọc chunk kèm kiểm tra SHA-256 và tự động chuyển hướng (failover) khi DataNode chính bị sập.

---

## 2. Định dạng Stateless File Handle
Mỗi tệp được định danh bằng **Stateless File Handle** có cấu trúc:

```text
volume_id:inode:generation
```

- **`volume_id`**: Định danh phân vùng lưu trữ (ví dụ `vol1`).
- **`inode`**: Số định danh tệp duy nhất trong phân vùng (ví dụ `1001`).
- **`generation`**: Số thế hệ tăng dần mỗi khi một `inode` được cấp phát lại sau khi xóa tệp.

**Ý nghĩa:** Vì server không giữ trạng thái phiên client, client gửi trực tiếp `FileHandle` trong mọi yêu cầu `GETATTR` / đọc metadata. Nếu tệp đã bị xóa và `inode` bị tái sử dụng cho tệp mới, `generation` sẽ không khớp và server lập tức từ chối bằng `StaleFileHandleError`, tránh đọc nhầm dữ liệu.

---

## 3. Luồng Client Caching (TTL) & Close-to-Open Consistency
1. **Ghi dữ liệu (`write_and_close`)**: Khi client đóng tệp sau khi ghi, toàn bộ dữ liệu mới được đẩy xuống `MetadataServer` và các `DataNode`, tăng `version` và cập nhật `mtime`.
2. **Đọc trong hạn TTL (`age < cache_ttl`)**: Client trả về ngay từ bộ nhớ đệm cục bộ (`CACHE_HIT_TTL`), **0 lượt đọc DataNode**, giúp giảm độ trễ và tải mạng.
3. **Hết TTL hoặc mở lại tệp (Close-to-Open)**:
   - Client gửi yêu cầu nhẹ `GETATTR(handle)` lên `MetadataServer`.
   - Nếu `(version, mtime)` không đổi → làm mới thời điểm cache (`CACHE_REVALIDATED`), không tải lại chunk.
   - Nếu `(version, mtime)` thay đổi → đánh dấu `CACHE_MISS_STALE`, tải lại các chunk mới nhất từ DataNode và cập nhật cache.

---

## 4. Luồng 2x Chunk Replication, SHA-256 & Failover Recovery
1. **Chia chunk & tính checksum**: Dữ liệu được cắt thành các khối kích thước cố định (`chunk_size`). Mỗi chunk và toàn bộ tệp đều được tính mã băm **SHA-256**.
2. **Nhân bản 2x (2x Replication)**: `MetadataServer` chọn **2 DataNode độc lập** đang hoạt động theo Round-Robin để ghi cùng một chunk, đảm bảo không có chunk nào chỉ nằm trên 1 nút.
3. **Phục hồi lỗi (Failover)**:
   - Khi đọc từng chunk, client thử lần lượt danh sách `replicas` của chunk đó.
   - Nếu DataNode đầu tiên bị sập (`DataNodeUnavailableError`) hoặc dữ liệu sai checksum (`ChecksumMismatchError`), client tự động chuyển sang DataNode bản sao kế tiếp.
   - Sau khi ghép đủ các chunk, client kiểm tra lại **SHA-256 toàn tệp** để đảm bảo toàn vẹn 100%. Nếu tất cả bản sao của một chunk đều hỏng/sập, hệ thống báo lỗi rõ ràng bằng `ChunkUnavailableError`.
