# Giải thích chi tiết mã nguồn Demo Kafka

Dưới đây là phần giải thích chi tiết cách hoạt động của 2 file code `producer.js` và `consumer.js`, đồng thời làm rõ mục đích của file cấu hình `docker-compose.yml`.

---

## 1. Phân tích luồng hoạt động của Producer (`producer.js`)
File này đóng vai trò là "Người gửi" (Giống như ứng dụng Web ghi nhận hành động click chuột của người dùng).

```javascript
// 1. Import thư viện kafkajs
const { Kafka } = require('kafkajs');

// 2. Khởi tạo đối tượng kết nối máy chủ Kafka
const kafka = new Kafka({
  clientId: 'my-first-kafka-app', // Tên định danh của ứng dụng đang kết nối
  brokers: ['localhost:9092'],    // Địa chỉ của máy chủ Kafka Broker
});

// 3. Tạo ra một Producer
const producer = kafka.producer();

const run = async () => {
  try {
    // 4. Mở kết nối đến Broker
    await producer.connect();
    
    // 5. Khai báo Topic sẽ gửi tới (Topic giống như một Danh mục / Bảng)
    const topic = 'test-topic';
    
    // 6. Gửi dữ liệu (producer.send)
    const result = await producer.send({
      topic: topic,
      messages: [
        // Message 1: Không gắn Key, Kafka sẽ dùng thuật toán "round-robin" ngẫu nhiên phân bổ nó vào một partition (phân vùng) đang rảnh.
        { value: 'Xin chào, đây là message 1 không có key!' },
        
        // Message 2: Gắn Key 'user-01'. Khi một Message có Key, Kafka sẽ dùng Hash Key để đưa 
        // toàn bộ các message có KEY GIỐNG NHAU vào chung 1 Partition cố định để đảm bảo thứ tự.
        { key: 'user-01', value: 'Xin chào, message 2 này được gán cho user-01!' },
        
        // Message 3: Data thực thế thường liên quan tới Object.
        // Ta dùng JSON.stringify để chuyển dữ liệu phức tạp thành Text trước khi đẩy vào Kafka.
        { value: JSON.stringify({ userId: 2, action: 'login', time: new Date() }) },
      ],
    });

    console.log(`[Producer] Gửi dữ liệu thành công.`, result);

    // 7. Ngắt kết nối một cách an toàn
    await producer.disconnect();
    
  } catch (error) {
    console.error(error);
  }
};

run();
```

---

## 2. Phân tích luồng hoạt động của Consumer (`consumer.js`)
File này đóng vai trò là "Người nhận" (Ví dụ: Server chịu trách nhiệm gửi Email, hay lưu Log).

```javascript
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'my-first-kafka-app',
  brokers: ['localhost:9092'],
});

// 1. Tạo ra Consumer và BẮT BUỘC KHAI BÁO Consumer Group ('demo-group')
// - Các consumer có cùng groupId sẽ chia sẻ và chia rải công việc để đọc chung topic.
// - Kafka tự lưu lại "demo-group này đã đọc đến tin nhắn Offset số mấy rồi".
const consumer = kafka.consumer({ groupId: 'demo-group' });

const run = async () => {
  try {
    // 2. Mở kết nối
    await consumer.connect();

    // 3. Đăng ký nhận tin từ Topic
    // Thuộc tính fromBeginning: true (Rất quan trọng):
    // - true: Báo cho Kafka biết Consumer này muốn đọc LẠI TỪ ĐẦU toàn bộ tin nhắn từ lúc Topic được tạo.
    // - false: Chỉ đọc những tin nhắn được gửi từ GIỜ PHÚT NÀY trở đi.
    await consumer.subscribe({ topic: 'test-topic', fromBeginning: true });

    // 4. Dựng và chạy vòng lặp lắng nghe liên tục (chạy 24/7)
    await consumer.run({
      // Hàm eachMessage tự động thực thi mỗi khi Kafka Broker rót 1 message về.
      eachMessage: async ({ topic, partition, message }) => {
        // message.value nhận về mặc định là mã Nhị phân (Buffer Byte) của Kafka để tối ưu băng thông.
        // Cần phải parse bằng .toString() để nhìn được chuỗi ban đầu.
        console.log(`- Value: ${message.value.toString()}`);
      },
    });

  } catch (error) {
    console.error(error);
  }
};

run();
```

---

## 3. Phân tích cấu hình Docker Compose (`docker-compose.yml`)

Việc ta viết file `docker-compose.yml` để chạy ở localhost dưới máy tính **thực chất chính là ta đang tự dựng một máy chủ Kafka Cluster thu nhỏ** (cụm gồm 1 node). 

Để Kafka hoạt động trơn tru trong Docker, file phải có 2 Thành phần (Services) không thể thiếu:

### A. Zookeeper (Cổng 2181)
Mọi cụm Kafka truyền thống đều yêu cầu ứng dụng "người quản lý" là Zookeeper đứng ra quản lý danh sách Broker, bầu chọn Leader.
```yaml
  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181 # Mở cổng tiêu chuẩn 2181
```

### B. Kafka Broker (Cổng 9092)
Đây là kho chứa Data đích thực. Nơi Producer bắn nội dung vào và Consumer vào móc data ra.
```yaml
  kafka:
    image: confluentinc/cp-kafka:7.4.0
    depends_on:
      - zookeeper  # Phải chờ zookeeper bật lên xong nó mới chạy
    ports:
      - 29092:29092
      - 9092:9092  # Mở cổng cho ứng dụng NodeJs ở ngoài Window đâm thẳng vào Docker
    environment:
      # ID Của máy chủ Broker này (trong 1 cụm nhiều Server thì ID không được trùng nhau)
      KAFKA_BROKER_ID: 1                        
      
      # Liên lạc với sếp Zookeeper qua đường truyền mạng nội bộ Docker
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181   
      
      # [QUAN TRỌNG NHẤT]: Cấu hình 2 Cửa vào (Listeners) cho Kafka:
      # Cửa 1: PLAINTEXT://kafka:29092 (Để các container Docker khác đi vào)
      # Cửa 2: PLAINTEXT_HOST://localhost:9092 (Để file .js đang chạy trên máy Window của bạn đi vào)
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      
      # Kafka có cơ chế Copy dữ liệu ra nhiêu máy phòng trường hợp cháy nổ.
      # Vì cụm máy nghèo nàn của mình có vỏn vẹn 1 máy tính xử lý. Nên phải cài hệ sống Copy Backup (Replication = 1). 
      # Nếu để mặc định, Kafka đòi 3 máy... nó sẽ báo lỗi văng vách cớ sao cụm thiếu máy.
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

*(Ghi chú: Nếu công ty của bạn mua dịch vụ lưu trữ Kafka Cloud ngoài mạng (vd Confluent Cloud) và cấp cho bạn URL thì bạn sẽ không phải viết file Docker này nữa.)*
