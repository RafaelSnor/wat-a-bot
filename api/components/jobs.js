const mysql = require('mysql2');

// Pool de conexiones MySQL (se pasará desde el archivo principal)
let pool;
let outgoingQueue;

// Función para inicializar el pool de conexiones y la cola
function initializeJobs(dbPool, queue) {
  pool = dbPool;
  outgoingQueue = queue;
}

// Función para deshabilitar automáticamente recordatorios vencidos
async function deshabilitarRecordatoriosVencidos() {
  try {
    const query = `
      UPDATE recordatorios 
      SET disabled = 1, estado = 'vencido', updated_at = NOW() 
      WHERE disabled = 0 
      AND estado = 'pendiente' 
      AND fecha < NOW() 
      AND enviado = 0
    `;
    
    const [results] = await pool.promise().query(query);
    
    if (results.affectedRows > 0) {
      console.log(`🕐 ${results.affectedRows} recordatorios vencidos deshabilitados automáticamente`);
      
      // Obtener los IDs de los recordatorios deshabilitados para limpiar Redis
      const [vencidos] = await pool.promise().query(`
        SELECT id FROM recordatorios 
        WHERE disabled = 1 AND estado = 'vencido' AND updated_at > DATE_SUB(NOW(), INTERVAL 1 MINUTE)
      `);
      
      // Limpiar jobs de Redis para recordatorios vencidos
      for (const recordatorio of vencidos) {
        try {
          await outgoingQueue.removeRepeatableByKey(`recordatorio-${recordatorio.id}-15min`);
          await outgoingQueue.removeRepeatableByKey(`recordatorio-${recordatorio.id}-exacto`);
          console.log(`🗑️ Jobs de Redis eliminados para recordatorio vencido ID ${recordatorio.id}`);
        } catch (redisError) {
          console.error(`❌ Error eliminando jobs de Redis para ID ${recordatorio.id}:`, redisError);
        }
      }
    }
    
    return results.affectedRows;
  } catch (error) {
    console.error('❌ Error deshabilitando recordatorios vencidos:', error);
    return 0;
  }
}

// Función para limpiar jobs huérfanos en Redis
async function limpiarJobsHuerfanos() {
  try {
    // Obtener todos los recordatorios activos
    const [recordatoriosActivos] = await pool.promise().query(`
      SELECT id FROM recordatorios 
      WHERE disabled = 0 AND estado = 'pendiente'
    `);
    
    const idsActivos = new Set(recordatoriosActivos.map(r => r.id));
    
    // Obtener todos los jobs de recordatorios en Redis
    const waitingJobs = await outgoingQueue.getJobs(['waiting', 'delayed']);
    const activeJobs = await outgoingQueue.getJobs(['active']);
    const recordatorioJobs = [...waitingJobs, ...activeJobs].filter(job => 
      job.data.recordatorioId || job.name === 'send-recordatorio'
    );
    
    let jobsHuerfanosEliminados = 0;
    
    for (const job of recordatorioJobs) {
      if (job.data.recordatorioId && !idsActivos.has(parseInt(job.data.recordatorioId))) {
        try {
          await job.remove();
          jobsHuerfanosEliminados++;
          console.log(`🗑️ Job huérfano eliminado: ${job.id} (recordatorio ${job.data.recordatorioId})`);
        } catch (error) {
          console.error(`❌ Error eliminando job huérfano ${job.id}:`, error.message);
        }
      }
    }
    
    if (jobsHuerfanosEliminados > 0) {
      console.log(`🧹 ${jobsHuerfanosEliminados} jobs huérfanos eliminados automáticamente`);
    }
    
    return jobsHuerfanosEliminados;
  } catch (error) {
    console.error('❌ Error limpiando jobs huérfanos:', error);
    return 0;
  }
}

// Función para inicializar todos los jobs programados
function inicializarJobs() {
  // Las limpiezas programadas han sido eliminadas ya que se usa limpieza inmediata
  // en eliminaciones y ediciones, que es más eficiente
  console.log('⚡ Limpieza inmediata activada en eliminaciones y ediciones');
}

// Función para limpiar manualmente recordatorios vencidos
async function limpiarRecordatoriosVencidosManual() {
  return await deshabilitarRecordatoriosVencidos();
}

module.exports = {
  initializeJobs,
  inicializarJobs,
  deshabilitarRecordatoriosVencidos,
  limpiarRecordatoriosVencidosManual,
  limpiarJobsHuerfanos
};
