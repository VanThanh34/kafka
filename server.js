const express = require('express');
const { Kafka } = require('kafkajs');
const path = require('path');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// Cấu hình Kafka
const kafka = new Kafka({
  clientId: 'kafka-webapp',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'webapp-group' });

// Danh sách các trình duyệt đang stream chờ dữ liệu
let clients = [];

// ==========================================
// KAFKA INITIALIZATION
// ==========================================
const initKafka = async () => {
  try {
    await producer.connect();
    console.log('[Kafka] Producer connected');

    await consumer.connect();
    console.log('[Kafka] Consumer connected');
    
    // Subscribe từ partition sau cùng để không bị lặp tin nhắn quá khứ trên Web (fromBeginning: false)
    await consumer.subscribe({ topic: 'test-topic', fromBeginning: false });
    
    await consumer.run({
      eachMessage: async ({ message }) => {
        const value = message.value.toString();
        console.log(`[Kafka] Received: ${value}`);
        
        // Bắn dữ liệu (Live trigger) cho mọi khách truy cập web
        clients.forEach(client => client.res.write(`data: ${JSON.stringify({ value })}\n\n`));
      },
    });
  } catch (err) {
    console.error('[Kafka] Error:', err);
  }
};
initKafka();

// ==========================================
// API ENDPOINTS
// ==========================================
app.post('/api/message', async (req, res) => {
  const { content } = req.body;
  if (!content) return res.status(400).json({ error: 'Nội dung trống!' });

  try {
    await producer.send({
      topic: 'test-topic',
      messages: [{ value: content }],
    });
    res.json({ success: true, message: 'Đã gửi thành công vào Kafka!' });
  } catch (err) {
    res.status(500).json({ error: 'Lỗi gửi tin nhắn' });
  }
});

// SSE (Server-Sent Events) Endpoint
app.get('/api/stream', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');

  const newClient = { id: Date.now(), res };
  clients.push(newClient);

  req.on('close', () => {
    clients = clients.filter(client => client.id !== newClient.id);
  });
});

const PORT = 3000;
app.listen(PORT, () => {
  console.log(`Web App đang chạy tại http://localhost:${PORT}`);
});
