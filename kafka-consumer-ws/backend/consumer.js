// consumer.js
const { Kafka } = require('kafkajs');
const WebSocket = require('ws');

const kafka = new Kafka({
  clientId: 'crypto-visualizer',
  brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'crypto-group' });
const wss = new WebSocket.Server({ port: 3002 });

const clients = new Set();
wss.on('connection', (ws) => {
  clients.add(ws);
  ws.on('close', () => clients.delete(ws));
});

(async () => {
  await consumer.connect();
  await consumer.subscribe({ topic: 'scraped-data', fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const data = JSON.parse(message.value.toString());

      // Envoyer à tous les clients WebSocket
      for (const client of clients) {
        if (client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify(data));
        }
      }

      console.log("📡 Data envoyée au frontend :", data);
    }
  });
})();
