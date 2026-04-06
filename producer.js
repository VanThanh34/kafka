const { Kafka } = require('kafkajs');

// Phân biệt broker chạy ở cổng 9092
const kafka = new Kafka({
  clientId: 'my-first-kafka-app',
  brokers: ['localhost:9092'],
});

const producer = kafka.producer();

const run = async () => {
  try {
    // 1. Kết nối với Broker
    await producer.connect();
    console.log('[Producer] Kết nối thành công tới Kafka!');

    // 2. Gửi dữ liệu vào Topic
    const topic = 'dat-ve-xem-phim';
    
    const result = await producer.send({
      topic: topic,
      messages: [
        { value: 'Người dùng 001 đặt vé 12 không có key' },
        { key: 'user-002', value: 'Người dùng 002 đặt vé 13' },
        { value: JSON.stringify({ userId: 3, action: 'login', time: new Date() }) },
      ],
    });

    console.log(`[Producer] Gửi dữ liệu thành công. Kết quả trả về:`, result);

    // 3. Đóng kết nối
    await producer.disconnect();
    console.log('[Producer] Đã ngắt kết nối.');
    
  } catch (error) {
    console.error(`[Producer] Lỗi xảy ra: `, error);
  }
};

run();
