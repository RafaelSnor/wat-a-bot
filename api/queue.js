// api/queue.js
const { Queue } = require("bullmq");
const redis = require("./redis-conexion.js");

const recordatoriosQueue = new Queue("recordatorios", {
  connection: redis
});

module.exports = recordatoriosQueue;

