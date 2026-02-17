// api/redis-conexion.js
const IORedis = require("ioredis");

const redis = new IORedis({
  host: "redis-bot", // nombre del contenedor redis
  port: 6379,
  maxRetriesPerRequest: null,
});

redis.on("connect", () => console.log("✅ Redis conectado"));
redis.on("error", (err) => console.error("❌ Error Redis:", err));

module.exports = redis;

