# INT1405 — Bài tập Chương 12: Distributed File System (NFS/HDFS) Simulator

## Thông tin chung (Nhóm A)
- **Trường:** Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh
- **Môn học phần:** INT1405 — Hệ thống Phân tán (Distributed Systems)
- **Họ và tên sinh viên:** Phạm Tuấn Kiệt
- **Mã sinh viên:** N23DCCN034
- **Email trường cung cấp:** n23dccn034@student.ptithcm.edu.vn
- **Lưu ý tài khoản Git:** Repo được tạo bằng email cá nhân; mọi liên lạc học vụ sử dụng email trường nêu trên theo đúng quy định.

---

## Mô tả bài tập (Nhóm B)
- **Chương học:** Lecture 12 — Distributed File Systems (NFS & HDFS).
- **Đề bài chính thức:** *Distributed File System (NFS/HDFS) Simulator* — Xây dựng trình mô phỏng hệ thống tệp phân tán kết hợp các cơ chế cốt lõi của **NFS** (Stateless File Handle, Client Caching với TTL và ngữ nghĩa Close-to-Open consistency) và **HDFS** (chia tệp thành chunk kích thước cố định, kiểm tra toàn vẹn bằng SHA-256, nhân bản 2x trên nhiều DataNode độc lập và tự động Failover khi node gặp sự cố).
- **Các yêu cầu kỹ thuật theo rubric:**
  1. **Stateless File Handle & Caching Logic (35%):**
     - Metadata Server cấp **Stateless File Handle** theo định dạng `volume_id:inode:generation` (phát hiện Stale File Handle khi file bị xóa hoặc tái sử dụng inode).
     - Client duy trì cache cục bộ theo **TTL** và ngữ nghĩa **Close-to-Open consistency**: trả về trực tiếp từ cache khi còn hạn TTL, gọi `GETATTR` đối chiếu `(version, mtime)` khi hết TTL hoặc mở lại file, và chỉ tải lại chunk khi file thực sự thay đổi.
  2. **2x Chunk Replication & Failover Recovery (40%):**
     - Chia tệp thành các chunk kích thước cố định kèm mã băm **SHA-256** cho từng chunk và toàn tệp.
     - Nhân bản mỗi chunk tối thiểu **2 bản sao (2x replication)** trên các DataNode độc lập (`DataNode_1`, `DataNode_2`, `DataNode_3`).
     - Giả lập **1 DataNode bị sập (crash)** → Client tự động **failover** sang DataNode giữ bản sao còn lại, ghép tệp hoàn chỉnh và xác thực SHA-256 khớp 100%.
  3. **Clean Design Report (25%):**
     - Tài liệu thiết kế ngắn gọn, rõ ràng tại [DESIGN_REPORT.md](DESIGN_REPORT.md).

---

## Cấu trúc thư mục & Kiến trúc hệ thống

```text
INT1405-Lab12-DFS-NFS-HDFS/
├── dfs_core.py          # Lõi mô phỏng: FileHandle, MetadataServer, DataNode, DFSClient
├── run_demo.py          # Kịch bản demo CLI cho NFS (handle/cache) và HDFS (2x/failover)
├── test_dfs.py          # Bộ kiểm thử đơn vị (unittest) xác minh toàn bộ yêu cầu
├── DESIGN_REPORT.md     # Báo cáo thiết kế kiến trúc hệ thống
├── screenshots/         # Ảnh chụp màn hình minh chứng kết quả chạy thực tế
│   ├── 01_nfs_handle_and_cache.png
│   └── 02_hdfs_replication_failover.png
└── README.md            # Tài liệu tổng quan & hướng dẫn chạy demo
```

```mermaid
flowchart LR
    C[DFSClient\nTTL Cache + Close-to-Open] -- "1. LOOKUP / GETATTR\n(Stateless FileHandle)" --> M[MetadataServer\nNFS Metadata + HDFS NameNode]
    C -- "2. Read / Write Chunks\n(2x Replication + SHA-256)" --> D1[DataNode_1]
    C -. "Failover khi node sập" .-> D2[DataNode_2]
    C --> D3[DataNode_3]
    M --- D1
    M --- D2
    M --- D3
```

---

## Hướng dẫn cài đặt & Kịch bản demo thủ công từng bước

### Yêu cầu môi trường
- **Python 3.10+** (chỉ dùng thư viện chuẩn — *zero external dependencies*, không cần `pip install`).

### Bước 1: Chạy bộ kiểm thử tự động (Unit Tests)
Mở PowerShell / Terminal tại thư mục gốc của repo và chạy:
```powershell
python test_dfs.py
```
**Kết quả mong đợi:** Cả 4 test case đều `OK` (Stateless FileHandle & Stale detection, TTL Cache & Close-to-Open, 2x Replication & single-node failover, và lỗi `ChunkUnavailableError` khi sập đồng thời 2 DataNode cùng giữ 1 chunk).

### Bước 2: Chạy kịch bản Demo 1 — NFS Stateless File Handle & Client Caching
```powershell
python run_demo.py --scenario nfs
```
**Diễn biến quan sát được:**
1. `Client_A` ghi file `/docs/lecture12_notes.txt` → Server cấp Stateless File Handle `vol1:1001:1`.
2. `Client_A` đọc lại trong thời gian TTL (`1.0s`) → **CACHE HIT** (`0` lượt đọc DataNode).
3. Chờ hết TTL (`1.1s`) khi file không đổi → Client gọi `GETATTR`, nhận trạng thái **CACHE REVALIDATED** (`0` lượt đọc DataNode).
4. `Client_B` cập nhật file lên `v2`; `Client_A` mở lại file (Close-to-Open) → phát hiện **STALE CACHE** và tải dữ liệu mới.
5. Xóa và tạo lại file với cùng `inode` (tăng `generation`) → handle cũ `vol1:1001:1` bị từ chối bởi `StaleFileHandleError`.

### Bước 3: Chạy kịch bản Demo 2 — HDFS Chunking, 2x Replication & Failover
```powershell
python run_demo.py --scenario hdfs
```
**Diễn biến quan sát được:**
1. Tải tệp `/data/telemetry_log.bin` với `chunk_size=48B`, hệ thống chia thành nhiều chunk và in bảng phân bố **2x replication** trên `DataNode_1`, `DataNode_2`, `DataNode_3`.
2. Giả lập sự cố **CRASH** trên `DataNode_2`.
3. Client đọc lại tệp từ cụm DataNode → mọi chunk đặt trên `DataNode_2` tự động **FAILOVER** sang bản sao còn lại.
4. Xác thực **SHA-256** từng chunk và toàn tệp đạt **PASS (100% match)**, sau đó khôi phục `DataNode_2` về trạng thái `ONLINE`.

### Chạy toàn bộ cả 2 kịch bản cùng lúc
```powershell
python run_demo.py
```

---

## Ảnh chụp màn hình minh chứng

### 1. NFS Stateless File Handle, TTL Cache & Close-to-Open Revalidation
![NFS Stateless File Handle và Client Caching](screenshots/01_nfs_handle_and_cache.png)

### 2. HDFS Chunking, 2x Replication & Failover khi sập 1 DataNode
![HDFS 2x Replication và Failover](screenshots/02_hdfs_replication_failover.png)
