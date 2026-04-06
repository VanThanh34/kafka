# Tổng quan về Apache Kafka

Apache Kafka là một nền tảng phân phối luồng sự kiện phi tập trung mã nguồn mở (open-source distributed event streaming platform), được sử dụng cho các luồng dữ liệu hiệu suất cao, phân tích luồng, tích hợp dữ liệu và các ứng dụng quan trọng.

## 1. Các thành phần chính của Kafka

- **Message (Tin nhắn):** Đơn vị dữ liệu cơ bản trong Kafka (giống như một dòng dữ liệu (row) tự do).
- **Topic (Chủ đề):** Nơi/Luồng lưu trữ các tin nhắn. Ví dụ: `order_events`, `user_logs`.
- **Partition (Phân vùng):** Một topic có thể được chia thành nhiều partition để tăng hiệu suất xử lý đồng thời. Các tin nhắn trong một partition được sắp xếp có thứ tự và được gán một ID duy nhất gọi là **Offset**.
- **Broker (Máy chủ):** Giữ vai trò lưu trữ và xử lý dữ liệu. Một cụm Kafka (Kafka Cluster) bao gồm nhiều Brokers (Server).
- **Producer (Người gửi):** Ứng dụng/dịch vụ đẩy (publish) dữ liệu/tin nhắn vào một topic trong Kafka.
- **Consumer (Người nhận):** Ứng dụng/dịch vụ đọc (subscribe) dữ liệu từ topic để xử lý.
- **Consumer Group (Nhóm người nhận):** Một nhóm các Consumers cùng đọc dữ liệu chung từ một topic. Mục đích là để cân bằng tải (load balancing) - mỗi partition trong topic chỉ được đọc bởi TỐI ĐA một consumer trong cùng một group.
- **Zookeeper / KRaft:** Zookeeper (trước đây) hoặc KRaft (Kafka Raft - hiện tại/tương lai) dùng để quản lý metadata (thông tin cụm) và điều phối các Brokers (bầu chọn Leader).

## 2. Quy trình và Luồng đi của Kafka (Data Flow)

**Bước 1: Gửi dữ liệu (Produce)**
- **Producer** tạo ra một *Message* và chỉ định gửi vào *Topic* nào.
- Nếu Topic có nhiều Partitions, Producer có thể gán cho tin nhắn một "Key" (Khóa định danh). Kafka sử dụng thuật toán hash Key này để đưa tin nhắn vào một Partition cố định. Nếu không có Key, tin nhắn được phân phối vòng tròn (round-robin) đều ra nhiều Partitions.
- **Broker** nhận tin nhắn, gán một **Offset** (số thứ tự tự tăng dần) và ghi vào đĩa cứng lưu trữ dữ liệu theo cơ chế "append-only" (chỉ ghi nối tiếp) để tối ưu tốc độ.

**Bước 2: Lưu trữ và Nhân bản (Replication)**
- Để tránh mất dữ liệu, hệ thống tự động nhân bản (replicate) các partitions sang các Broker dự phòng khác.
- Trong các cụm nhân bản, có một Broker đóng vai trò `Leader`, và các Broker khác là `Follower`. Producer và Consumer chỉ tương tác trực tiếp với Leader Partition.

**Bước 3: Đọc dữ liệu (Consume)**
- **Consumer** đăng ký (subscribe) lấy dữ liệu từ một hoặc nhiều *Topic*.
- **Consumer Group** sẽ được phân công sao cho các Consumers trong nhóm chia nhau đọc các Partitions riêng biệt.
- Consumer sẽ chủ động kéo (pull) dữ liệu từ Kafka Leader Broker về nhánh của mình để xử lý thông tin. Tốc độ đọc phụ thuộc vào tốc độ của chính Consumer, không bị ép buộc từ Kafka.
- Sau khi xử lý xong (hoặc trong khi xử lý), Consumer thông báo lại cho Kafka bằng cách nộp (commit) **Offset** lên để đánh dấu tin nhắn tại số đó đã xử lý xong. Lần sau nếu Consumer bị crash và khởi động lại, nó sẽ lấy đúng Offset đã commit để tiếp tục duyệt tiếp mà không bị trùng hay xót dủ liệu.

---
### Tóm tắt luồng đi tổng quan

`Ứng dụng A (Producer)` ---> Gửi Message vào ---> `Broker: Topic X (Partition 0, 1...)` <--- `Consumer Group` kéo về đọc <--- `Ứng dụng B (Consumer)`

Kafka đóng vai trò là "chóp" trung tâm đứng giữa giúp điều hòa tốc độ (buffer) và cho phép nhiều ứng dụng (nhiều hệ thống Consumer khác nhau) cùng đọc 1 luồng dữ liệu mà không ảnh hưởng lẫn nhau.
