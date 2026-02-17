const { Worker, Queue } = require("bullmq");
const IORedis = require("ioredis");
const axios = require("axios");
const http = require("http");
const https = require("https");
const { buildApiUrl, getRedisConfig } = require("../src/config");

const workerConnection = new IORedis({ ...getRedisConfig(), maxRetriesPerRequest: null });
const queueConnection = new IORedis({ ...getRedisConfig(), maxRetriesPerRequest: null });
const queue = new Queue("notificaciones-outgoing-messages", { connection: queueConnection });
const botUrl = process.env.BOT_HTTP_URL || 'http://localhost:3002';

const marcarRecordatorio = async (id, estado) => {
  try {
    await axios.put(buildApiUrl(`/marcar-${estado}/${id}`));
  } catch (err) {
    console.error(`❌ Error marcando recordatorio como ${estado}:`, err.message);
  }
};

const processJob = async (job) => {
  const { to, text, recordatorioId } = job.data;
  
  try {
    const url = `${botUrl}/enviar-mensaje`;
    console.log(`📤 [WORKER] Enviando petición a Baileys: ${url} (para: ${to})`);
    const res = await axios.post(url, { to, text }, {
      timeout: 5000,
      httpAgent: new http.Agent({ keepAlive: false }),
      httpsAgent: new https.Agent({ keepAlive: false })
    });
    if (res.status !== 200) throw new Error(`API error: ${res.status}`);
    
    if (recordatorioId) await marcarRecordatorio(recordatorioId, 'enviado');
  } catch (error) {
    const msg = error.response?.data?.error || error.message;
    if (recordatorioId) await marcarRecordatorio(recordatorioId, 'fallido');
    throw new Error(msg);
  }
};

const outgoingWorker = new Worker("notificaciones-outgoing-messages", processJob, {
  connection: workerConnection,
  concurrency: 1,
  useWorkerTimers: false
});

outgoingWorker.on('active', (job) => console.log(`🔄 [WORKER] Job ${job.id} activo`));
outgoingWorker.on('completed', (job) => console.log(`✅ [WORKER] Job ${job.id} completado`));
outgoingWorker.on('failed', (job, err) => console.error(`❌ [WORKER] Job ${job?.id} falló:`, err.message));
outgoingWorker.on('stalled', (jobId) => console.error(`⚠️ [WORKER] Job ${jobId} estancado`));
outgoingWorker.on('error', (err) => console.error(`❌ [WORKER] Error:`, err.message));

setInterval(async () => {
  try {
    const [waiting, delayed, active] = await Promise.all([
      queue.getWaiting(), queue.getDelayed(), queue.getActive()
    ]);
    console.log(`📊 [WORKER] waiting=${waiting.length}, delayed=${delayed.length}, active=${active.length}`);
    
    for (const job of delayed) {
      const delay = job.opts?.delay || 0;
      if (delay <= 10000) { // menor o igual a 10s
        try {
          const state = await job.getState();
          if (state !== 'delayed') continue;
          
          const diff = job.timestamp + delay - Date.now();
          if (diff <= 0) {
            console.warn(`⚠️ [WORKER] Job ${job.id} atascado (${diff}ms), promoviendo...`);
            
            try {
              await job.promote();
              // Esperar un momento para que BullMQ procese el cambio
              await new Promise(resolve => setTimeout(resolve, 200));
              const newState = await job.getState();
              
              if (newState === 'waiting') {
                console.log(`✅ [WORKER] Job ${job.id} promovido exitosamente a waiting`);
              } else if (newState === 'delayed') {
                // Si sigue en delayed después de promover, el job está en estado inconsistente
                // Intentar remover y recrear el job
                console.warn(`⚠️ [WORKER] Job ${job.id} sigue en delayed, recreando job...`);
                try {
                  const jobData = job.data;
                  const jobOpts = { ...job.opts, delay: 0 }; // Sin delay para procesar inmediatamente
                  await job.remove();
                  await queue.add(job.name || 'send-recordatorio', jobData, jobOpts);
                  console.log(`✅ [WORKER] Job ${job.id} recreado sin delay`);
                } catch (recreateErr) {
                  console.error(`❌ [WORKER] Error recreando job ${job.id}:`, recreateErr.message);
                }
              } else {
                console.warn(`⚠️ [WORKER] Job ${job.id} en estado ${newState} después de promover`);
              }
            } catch (promoteErr) {
              if (!/not in delayed|not found/i.test(promoteErr.message)) {
                console.error(`❌ [WORKER] Error promoviendo job ${job.id}:`, promoteErr.message);
              }
            }
          }
        } catch (err) {
          console.error(`❌ [WORKER] Error procesando job ${job.id}:`, err.message);
        }
      }
    }
  } catch (error) {
    console.error(`❌ [WORKER] Error verificando cola:`, error.message);
  }
}, 5000);

let isClosing = false;
const cerrarWorker = async () => {
  if (isClosing) return;
  isClosing = true;
  
  try {
    await outgoingWorker.close();
    for (let i = 0; i < 30 && (await queue.getActive()).length > 0; i++) {
      await new Promise(resolve => setTimeout(resolve, 1000));
    }
    await queue.close();
    await workerConnection.quit();
    await queueConnection.quit();
    process.exit(0);
  } catch (error) {
    console.error("❌ [WORKER] Error cerrando:", error.message);
    process.exit(1);
  }
};

process.on('SIGTERM', cerrarWorker);
process.on('SIGINT', cerrarWorker);

workerConnection.ping().then(() => {
  console.log("✅ [WORKER] Iniciado (cola: notificaciones-outgoing-messages)");
}).catch(err => {
  console.error("❌ [WORKER] Error:", err.message);
  process.exit(1);
});

module.exports = { queue };
