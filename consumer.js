const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'my-first-kafka-app',
  brokers: ['localhost:9092'],
});

// Khai báo một Consumer Group có tên 'demo-group'
const consumer = kafka.consumer({ groupId: 'demo-group' });

const run = async () => {
  try {
    // 1. Kết nối với Broker
    await consumer.connect();
    console.log('[Consumer] Kết nối thành công tới Kafka!');

    // 2. Đăng ký nhận dữ liệu từ chủ đề 
    // fromBeginning: true có nghĩa là nếu có dữ liệu cũ chưa đọc, nó sẽ đọc từ đầu
    await consumer.subscribe({ topic: 'dat-ve-xem-phim', fromBeginning: true });

    // 3. Khởi đọng vòng lặp để lắng nghe tin nhắn mới
    console.log('[Consumer] Đang chờ nhận tin nhắn...');
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        // message.value là Buffer nên cần gọi toString() để chuyển thành chuỗi
        console.log(`\n--- Nhận được tin nhắn từ Topic: ${topic} ---`);
        console.log(`- Partition: ${partition}`);
        console.log(`- Offset: ${message.offset}`);
        console.log(`- Key: ${message.key ? message.key.toString() : 'Không có (null)'}`);
        console.log(`- Value: ${message.value.toString()}`);
        console.log(`-----------------------------------------------`);
      },
    });

  } catch (error) {
    console.error(`[Consumer] Lỗi xảy ra: `, error);
  }
};

run();
