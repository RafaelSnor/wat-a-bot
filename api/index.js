require('dotenv').config({ path: '../.env' });
const express = require('express');
const mysql = require('mysql2');
const { Queue } = require('bullmq');
const IORedis = require('ioredis');
const crypto = require('crypto');

// Importar rutas de usuarios
const { router: userRoutes, initializePool: initUserPool, crearTablaUsuarios } = require('./components/userRoutes');

// Importar rutas de pendientes
const { router: pendingsRoutes, initializePool: initPendingsPool } = require('./components/pendings');

// Importar jobs
const { initializeJobs, inicializarJobs, limpiarRecordatoriosVencidosManual, limpiarJobsHuerfanos } = require('./components/jobs');

// Importar scraping
const { runScraping } = require('./components/scraping_elperuano');
const { scrapeAndSave } = require('./components/mapear_instituciones');
const { 
    initializeScrapingScheduler,
    enviarNotificacionResumenScraping,
    enviarNotificacionErrorScraping
} = require('./components/scrapingJobs');
const { 
    procesarNotificacionesSector2042, 
    suscribirUsuarioElPeruano, 
    desuscribirUsuarioElPeruano,
    obtenerUsuariosNotificacionesElPeruano 
} = require('./components/notificacionesSector');

// Importar búsqueda de publicaciones
const { 
    initializePool: initPublicacionesPool,
    buscarPublicaciones,
    obtenerEstadisticasPublicaciones,
    obtenerSectoresDisponibles
} = require('./components/publicacionesSearch');


// Conexión a Redis para usar la misma que el bot
const connection = new IORedis({
    host: process.env.REDIS_HOST || 'redis-bot',
    port: process.env.REDIS_PORT || 6379,
    maxRetriesPerRequest: null,
});

// Usar la cola de salida de la API (diferente a la del bot)
const outgoingQueue = new Queue('notificaciones-outgoing-messages', { connection });



// Pool de conexiones MySQL (mejor que createConnection)
const pool = mysql.createPool({
  host: process.env.DB_HOST,
  user: process.env.DB_USER,
  password: process.env.DB_PASSWORD,
  database: process.env.DB_NAME,
  port: process.env.DB_PORT,
  charset: 'utf8mb4',
  waitForConnections: true,
  connectionLimit: 10,
  queueLimit: 0
});

// Configuración de Express
const app = express();
app.use(express.json());

// Función utilitaria para formatear fechas de manera amigable
function formatDateForUser(dateString) {
  if (!dateString) return null;
  
  const date = new Date(dateString);
  
  // Verificar si la fecha es válida
  if (isNaN(date.getTime())) return dateString;
  
  // Formatear manualmente para evitar el problema de "24:03"
  const year = date.getFullYear();
  const month = String(date.getMonth() + 1).padStart(2, '0');
  const day = String(date.getDate()).padStart(2, '0');
  const hour = String(date.getHours()).padStart(2, '0');
  const minute = String(date.getMinutes()).padStart(2, '0');
  
  return `${day}/${month}/${year}, ${hour}:${minute}`;
}

// Inicializar el pool de conexiones para las rutas de usuarios
initUserPool(pool);

// Inicializar el pool de conexiones para las rutas de pendientes
initPendingsPool(pool);

// Inicializar el pool de conexiones para búsqueda de publicaciones
initPublicacionesPool(pool);

// Debug conexión
pool.getConnection((err, conn) => {
  if (err) {
    console.error('❌ Error conectando a MySQL:', err);
  } else {
    console.log('✅ Conectado a MySQL');
    conn.release();
  }
});


// Función helper para agregar recordatorio a Redis para envío automático
async function scheduleRecordatorio(recordatorioData) {
  const { id, fecha, telefono_usuario, titulo, descripcion, tipo, prioridad } = recordatorioData;
  
  // Calcular delay en milisegundos desde ahora hasta la fecha del recordatorio
  const now = new Date();
  
  // La fecha ya viene ajustada para MySQL (hora local de Perú)
  // Interpretar como hora local directamente
  let alarmDate;
  if (typeof fecha === 'string' && fecha.includes(' ')) {
    // Formato: "2025-10-05 07:28:00" - interpretar como hora local
    const [datePart, timePart] = fecha.split(' ');
    const [year, month, day] = datePart.split('-').map(Number);
    const [hour, minute, second] = timePart.split(':').map(Number);
    alarmDate = new Date(year, month - 1, day, hour, minute, second); // month es 0-indexado
  } else {
    alarmDate = new Date(fecha);
  }
  
  console.log(`🔍 DEBUG - Fecha recibida: ${fecha}`);
  console.log(`🔍 DEBUG - Fecha interpretada: ${alarmDate.toISOString()}`);
  console.log(`🔍 DEBUG - Hora actual: ${now.toISOString()}`);
  
  const delay = alarmDate.getTime() - now.getTime();
  
  console.log(`🔍 DEBUG - Delay calculado: ${delay}ms (${delay / 1000 / 60} minutos)`);
  
  // Solo programar si la fecha es en el futuro
  if (delay > 0) {
    // Mostrar información de fechas para debug
    const timezone = Intl.DateTimeFormat().resolvedOptions().timeZone;
    const localTimeString = alarmDate.toLocaleString('es-ES', {
      timeZone: timezone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit'
    });
    
    // Calcular fecha para recordatorio de 15 minutos antes
    const alarmDate15MinBefore = new Date(alarmDate.getTime() - (30 * 60 * 1000));
    const delay15MinBefore = alarmDate15MinBefore.getTime() - now.getTime();
    
    console.log(`⏰ Agregando recordatorios ID ${id} a Redis:`);
    console.log(`📅 Fecha programada: ${localTimeString} (${timezone})`);
    console.log(`🕐 Hora actual: ${now.toLocaleString('es-ES', { timeZone: timezone })}`);
    
    // Formatear mensaje para recordatorio de 15 minutos antes
    const message15MinBefore = `⏰ *Recordatorio en 30 minutos: ${titulo}*\n\n📋 *Detalles:*\n${descripcion}\n\n⏰ *Hora programada:* ${fecha}\n🏷️ *Tipo:* ${tipo}\n⚡ *Prioridad:* ${prioridad}`;
    
    // Formatear mensaje para recordatorio a la hora exacta
    const messageExactTime = `🔔 *¡Hey! Llegó la hora de: ${titulo}*\n\n📋 *Detalles:*\n${descripcion}\n\n⏰ *Hora:* ${fecha}\n🏷️ *Tipo:* ${tipo}\n⚡ *Prioridad:* ${prioridad}`;
    
    let recordatoriosAgregados = 0;
    
    // Los jobs se crean con jobId único, no deberían duplicarse
    
    // Agregar recordatorio de 15 minutos antes (solo si es en el futuro)
    if (delay15MinBefore > 0) {
      await outgoingQueue.add("send-recordatorio", {
        to: `${telefono_usuario}@s.whatsapp.net`,
        text: message15MinBefore,
        recordatorioId: id,
        tipo: 'aviso_15min'
      }, {
        delay: delay15MinBefore,
        jobId: `recordatorio-${id}-15min`, // ID único para el aviso de 15 min
        attempts: 5,
        backoff: {
          type: 'exponential',
          delay: 10000 // 10s, 20s, 40s, 80s, 160s
        },
        removeOnComplete: 10,
        removeOnFail: 5
      });
      
      console.log(`✅ Recordatorio ID ${id} (aviso 15min) agregado a Redis para envío en ${delay15MinBefore}ms`);
      recordatoriosAgregados++;
    } else {
      console.log(`⚠️ Recordatorio ID ${id} (aviso 15min) tiene fecha en el pasado, no se agrega`);
    }
    
    // Agregar recordatorio a la hora exacta
    await outgoingQueue.add("send-recordatorio", {
      to: `${telefono_usuario}@s.whatsapp.net`,
      text: messageExactTime,
      recordatorioId: id,
      tipo: 'hora_exacta'
    }, {
      delay: delay,
      jobId: `recordatorio-${id}-exacto`, // ID único para el recordatorio exacto
      attempts: 5,
      backoff: {
        type: 'exponential',
        delay: 10000 // 10s, 20s, 40s, 80s, 160s
      },
      removeOnComplete: 10,
      removeOnFail: 5
    });
    
    console.log(`✅ Recordatorio ID ${id} (hora exacta) agregado a Redis para envío en ${delay}ms`);
    recordatoriosAgregados++;
    
    console.log(`✅ Total de recordatorios agregados para ID ${id}: ${recordatoriosAgregados}`);
    return true;
  } else {
    console.log(`⚠️ Recordatorio ID ${id} tiene fecha en el pasado, no se agrega a Redis`);
    console.log(`📅 Fecha recibida: ${fecha}`);
    console.log(`🕐 Hora actual: ${now.toLocaleString('es-ES')}`);
    return false;
  }
}

// Usar las rutas de usuarios
app.use('/api', userRoutes);

// Usar las rutas de pendientes
app.use('/', pendingsRoutes);

// Endpoint de prueba
app.get('/', (req, res) => {
  res.send('API funcionando 🚀');
});

// Endpoint para ejecutar scraping manualmente
app.post('/scraping-elperuano', async (req, res) => {
  try {
    // Manejar caso cuando req.body es undefined o vacío
    const body = req.body || {};
    const { fechaIni, fechaFin, tipoPublicacion, ci } = body;
    
    console.log('🚀 Iniciando scraping de El Peruano desde API...');
    if (fechaIni || fechaFin) {
      console.log(`📅 Fechas personalizadas: ${fechaIni || 'actual'} - ${fechaFin || 'actual'}`);
    }
    
    let scrapingResult = null;
    
    try {
      // 1. Ejecutar mapeo de instituciones para el día actual (ANTES del scraping)
      const { getCurrentDateString } = require('./components/scraping_elperuano');
      const fechaActual = getCurrentDateString();
      console.log(`🏢 Iniciando mapeo de instituciones para ${fechaActual}...`);
      try {
        await scrapeAndSave(fechaActual);
        console.log('✅ Mapeo de instituciones completado');
      } catch (mappingError) {
        console.error('⚠️ Error en mapeo de instituciones (no crítico):', mappingError.message);
      }
      
      // 2. Ejecutar scraping
      scrapingResult = await runScraping({
        fechaIni,
        fechaFin,
        tipoPublicacion,
        ci
      });
      console.log(`✅ Scraping completado: ${scrapingResult.totalResults} documentos`);
      
      // 3. Ejecutar notificaciones de todos los sectores (no crítico si falla)
      try {
        console.log('🔔 Iniciando procesamiento de notificaciones por sector...');
        const resultadoNotificaciones = await procesarNotificacionesSector2042();
        if (resultadoNotificaciones && resultadoNotificaciones.totalNotificaciones > 0) {
          console.log(`✅ Procesamiento completado: ${resultadoNotificaciones.totalNotificaciones} notificaciones agregadas a la cola`);
        } else {
          console.log('ℹ️ Procesamiento completado: No se agregaron notificaciones (no hay usuarios suscritos o no hay registros nuevos)');
        }
      } catch (notificationError) {
        console.error('⚠️ Error procesando notificaciones (no crítico):', notificationError.message);
      }
      
      // 4. SIEMPRE enviar notificación resumen al administrador (crítico)
      console.log('📤 Enviando notificación resumen al administrador...');
      await enviarNotificacionResumenScraping(scrapingResult);
      console.log('✅ Notificación resumen enviada al administrador');
      
      res.json({
        success: true,
        message: 'Scraping ejecutado correctamente',
        data: {
          totalResults: scrapingResult.totalResults,
          fechaIni: fechaIni || 'actual',
          fechaFin: fechaFin || 'actual',
          timestamp: new Date().toISOString()
        }
      });
    } catch (error) {
      console.error('❌ Error crítico en scraping manual:', error);
      
      // Si hay error en el scraping, intentar enviar notificación de error al admin
      if (scrapingResult === null) {
        try {
          console.log('📤 Enviando notificación de error al administrador...');
          await enviarNotificacionErrorScraping(error);
        } catch (adminError) {
          console.error('❌ Error enviando notificación de error al admin:', adminError);
        }
      }
      
      throw error;
    }
  } catch (error) {
    console.error('❌ Error en scraping desde API:', error);
    res.status(500).json({
      success: false,
      message: 'Error ejecutando scraping',
      error: error.message
    });
  }
});

// Endpoint para ejecutar notificaciones manualmente
app.post('/notificaciones-sector-2042', async (req, res) => {
  try {
    console.log('🔔 Ejecutando notificaciones manualmente...');
    const resultado = await procesarNotificacionesSector2042();
    
    res.json({
      success: true,
      message: resultado && resultado.totalNotificaciones > 0 
        ? `Procesamiento completado: ${resultado.totalNotificaciones} notificaciones agregadas a la cola`
        : 'Procesamiento completado: No se agregaron notificaciones (no hay usuarios suscritos o no hay registros nuevos)',
      data: resultado || {
        totalNotificaciones: 0,
        totalSectores: 0,
        sectoresConRegistros: 0,
        sectoresConUsuarios: 0,
        registrosMarcados: 0
      },
      timestamp: new Date().toISOString()
    });
  } catch (error) {
    console.error('❌ Error en notificaciones desde API:', error);
    res.status(500).json({
      success: false,
      message: 'Error ejecutando notificaciones',
      error: error.message
    });
  }
});

// Endpoint para agregar job a la cola de notificaciones (llamado desde FastAPI)
app.post('/agregar-job-notificacion', async (req, res) => {
  try {
    const { to, text, jobName, options } = req.body;
    
    if (!to || !text) {
      return res.status(400).json({
        success: false,
        message: 'to y text son requeridos'
      });
    }
    
    const jobData = {
      to,
      text,
      timestamp: new Date().toISOString(),
      ...(req.body.usuario_id && { usuario_id: req.body.usuario_id })
    };
    
    const jobNameFinal = jobName || 'notificacion-generica';
    const jobOptions = options || {};
    
    try {
      const job = await outgoingQueue.add(jobNameFinal, jobData, jobOptions);
      
      console.log(`✅ Job agregado a la cola: ${job.id} para ${to}`);
      
      res.json({
        success: true,
        jobId: job.id,
        message: 'Job agregado exitosamente a la cola'
      });
    } catch (error) {
      console.error(`❌ Error agregando job a la cola para ${to}:`, error);
      throw error;
    }
  } catch (error) {
    console.error('❌ Error en agregar-job-notificacion:', error);
    res.status(500).json({
      success: false,
      message: 'Error agregando job a la cola',
      error: error.message
    });
  }
});

// Endpoint para suscribir usuario a notificaciones de El Peruano
app.post('/suscribir-elperuano', async (req, res) => {
  try {
    const { phoneNumber } = req.body;
    
    if (!phoneNumber) {
      return res.status(400).json({
        success: false,
        message: 'phoneNumber es requerido'
      });
    }
    
    const resultado = await suscribirUsuarioElPeruano(phoneNumber);
    
    res.json({
      success: resultado,
      message: resultado ? 'Usuario suscrito correctamente' : 'Error al suscribir usuario',
      phoneNumber
    });
  } catch (error) {
    console.error('❌ Error en suscripción:', error);
    res.status(500).json({
      success: false,
      message: 'Error en suscripción',
      error: error.message
    });
  }
});

// Endpoint para desuscribir usuario de notificaciones de El Peruano
app.post('/desuscribir-elperuano', async (req, res) => {
  try {
    const { phoneNumber } = req.body;
    
    if (!phoneNumber) {
      return res.status(400).json({
        success: false,
        message: 'phoneNumber es requerido'
      });
    }
    
    const resultado = await desuscribirUsuarioElPeruano(phoneNumber);
    
    res.json({
      success: resultado,
      message: resultado ? 'Usuario desuscrito correctamente' : 'Error al desuscribir usuario',
      phoneNumber
    });
  } catch (error) {
    console.error('❌ Error en desuscripción:', error);
    res.status(500).json({
      success: false,
      message: 'Error en desuscripción',
      error: error.message
    });
  }
});

// Endpoint para ver usuarios suscritos
app.get('/usuarios-suscritos-elperuano', async (req, res) => {
  try {
    const usuarios = await obtenerUsuariosNotificacionesElPeruano();
    
    res.json({
      success: true,
      total: usuarios.length,
      usuarios: usuarios.map(u => u.phone_number)
    });
  } catch (error) {
    console.error('❌ Error obteniendo usuarios suscritos:', error);
    res.status(500).json({
      success: false,
      message: 'Error obteniendo usuarios suscritos',
      error: error.message
    });
  }
});

// Endpoint para probar zona horaria
app.get('/test-timezone', (req, res) => {
  const now = new Date();
  const timezone = Intl.DateTimeFormat().resolvedOptions().timeZone;
  
  // Probar diferentes formatos de fecha
  const testDate1 = new Date('2025-10-05 07:28:00'); // String sin T
  const testDate2 = new Date(2025, 9, 5, 7, 28, 0); // Constructor local
  
  res.json({
    success: true,
    message: 'Test de zona horaria',
    data: {
      timezone: timezone,
      hora_actual: now.toLocaleString('es-ES', { timeZone: timezone }),
      test_string: '2025-10-05 07:28:00',
      test_date1_utc: testDate1.toISOString(),
      test_date1_local: testDate1.toLocaleString('es-ES', { timeZone: timezone }),
      test_date2_utc: testDate2.toISOString(),
      test_date2_local: testDate2.toLocaleString('es-ES', { timeZone: timezone }),
      offset_minutes: now.getTimezoneOffset()
    }
  });
});


// Endpoint de prueba para recordatorios
app.post('/recordatorio', async (req, res) => {
  const { to, message, delay } = req.body;

  await outgoingQueue.add("send-reminder", 
    { to, message }, 
    { delay: delay || 0 } // se puede programar en ms
  );

  res.json({ success: true, msg: "Recordatorio agendado 🚀" });
});

// Endpoint de prueba para crear recordatorio inmediato (1 minuto)
app.post('/test-recordatorio-inmediato', async (req, res) => {
  const { telefono_usuario } = req.body;
  
  if (!telefono_usuario) {
    return res.status(400).json({
      error: 'Teléfono requerido',
      message: 'Se requiere telefono_usuario'
    });
  }
  
  // Crear recordatorio para 1 minuto en el futuro
  const fechaFutura = new Date();
  fechaFutura.setMinutes(fechaFutura.getMinutes() + 1);
  
  const recordatorioTest = {
    id: 999,
    titulo: 'Test Recordatorio',
    descripcion: 'Este es un recordatorio de prueba',
    fecha: fechaFutura.toISOString().slice(0, 19).replace('T', ' '),
    tipo: 'Test',
    prioridad: 'alta',
    telefono_usuario: telefono_usuario
  };
  
  try {
    await scheduleRecordatorio(recordatorioTest);
    res.json({
      success: true,
      message: 'Recordatorio de prueba programado para 1 minuto',
      fecha_programada: fechaFutura.toISOString()
    });
  } catch (error) {
    res.status(500).json({
      error: 'Error programando recordatorio de prueba',
      message: error.message
    });
  }
});


// Endpoint para verificar estructura de tabla y datos
app.get('/debug-recordatorios', (req, res) => {
  pool.query('DESCRIBE recordatorios', (err, results) => {
    if (err) {
      return res.status(500).json({
        error: 'Error de base de datos',
        message: err.message
      });
    }
    
    // También obtener algunos datos de ejemplo
    pool.query('SELECT * FROM recordatorios LIMIT 5', (err2, data) => {
      res.json({
        success: true,
        estructura: results,
        datos_ejemplo: data || [],
        total_registros: data ? data.length : 0
      });
    });
  });
});

// Insertar recordatorio
app.post('/agregar-recordatorio', (req, res) => {
  const { titulo, descripcion, fecha, tipo, prioridad, telefono_usuario } = req.body;

  console.log('📤 RECIBIENDO CREACIÓN DE RECORDATORIO:');
  console.log('📋 Título:', titulo);
  console.log('📄 Descripción:', descripcion);
  console.log('📅 Fecha recibida:', fecha);
  console.log('🏷️ Tipo:', tipo);
  console.log('⚡ Prioridad:', prioridad);
  console.log('📱 Teléfono:', telefono_usuario);

  // Validar que se proporcionen los datos necesarios
  if (!titulo || !descripcion || !fecha || !tipo || !prioridad || !telefono_usuario) {
    console.log('❌ Datos incompletos recibidos');
    return res.status(400).json({
      error: 'Datos incompletos',
      message: 'Se requieren titulo, descripcion, fecha, tipo, prioridad y telefono_usuario'
    });
  }

  // Convertir fecha ISO a formato MySQL DATETIME (ajustar zona horaria -5 horas)
  let fechaMySQL = fecha;
  try {
    const fechaObj = new Date(fecha);
    if (isNaN(fechaObj.getTime())) {
      throw new Error('Fecha inválida');
    }
    // Restar 5 horas para compensar la zona horaria de Perú (UTC-5)
    fechaObj.setHours(fechaObj.getHours() - 5);
    // Convertir a formato MySQL: YYYY-MM-DD HH:MM:SS
    fechaMySQL = fechaObj.toISOString().slice(0, 19).replace('T', ' ');
    console.log('📅 Fecha convertida para MySQL (ajustada -5h):', fechaMySQL);
  } catch (error) {
    console.log('❌ Error convirtiendo fecha:', error.message);
    return res.status(400).json({
      error: 'Fecha inválida',
      message: 'El formato de fecha no es válido'
    });
  }

  pool.query(
    'INSERT INTO recordatorios (titulo, descripcion, fecha, tipo, prioridad, telefono_usuario) VALUES (?, ?, ?, ?, ?, ?)',
    [titulo, descripcion, fechaMySQL, tipo, prioridad, telefono_usuario],
    (err, results) => {
      if (err) {
        return res.status(500).json({
          error: 'Error de base de datos',
          message: err.message
        });
      }
      
      // Obtener los datos completos del recordatorio recién creado
      pool.query(
        'SELECT id, titulo, descripcion, fecha, tipo, prioridad, telefono_usuario, enviado, fecha_envio, estado, created_at FROM recordatorios WHERE id = ? AND disabled = 0',
        [results.insertId],
        async (err2, recordatorio) => {
          if (err2) {
            return res.status(500).json({
              error: 'Error obteniendo datos del recordatorio',
              message: err2.message
            });
          }
          
          // Agregar recordatorio a Redis para envío automático
          try {
            await scheduleRecordatorio(recordatorio[0]);
          } catch (scheduleError) {
            console.error('❌ Error agregando recordatorio a Redis:', scheduleError);
            // No fallar la respuesta, solo loguear el error
          }
          
          // Optimizar respuesta para IA - solo campos esenciales
          const optimizedRecordatorio = {
            id: recordatorio[0].id,
            titulo: recordatorio[0].titulo,
            descripcion: recordatorio[0].descripcion,
            fecha: formatDateForUser(recordatorio[0].fecha),
            tipo: recordatorio[0].tipo,
            prioridad: recordatorio[0].prioridad
          };
          
          res.json({
            id: results.insertId,
            recordatorio: optimizedRecordatorio
          });
        }
      );
    }
  );
});

// Leer recordatorios
app.get('/leer-recordatorios', (req, res) => {
  const { filtro, telefono_usuario } = req.query;
  
  console.log('📤 RECIBIENDO CONSULTA DE RECORDATORIOS:');
  console.log('📱 Teléfono:', telefono_usuario);
  console.log('🔍 Filtro:', filtro);
  
  // Validar que se proporcione el teléfono del usuario
  if (!telefono_usuario) {
    console.log('❌ Teléfono no proporcionado');
    return res.status(400).json({
      error: 'Teléfono requerido',
      message: 'Se requiere el parámetro telefono_usuario'
    });
  }
  
  let query = 'SELECT * FROM recordatorios WHERE telefono_usuario = ? AND disabled = 0';
  let params = [telefono_usuario];
  
  // Filtros por fecha
  if (filtro === 'hoy') {
    // Para "hoy", mostrar todos los recordatorios del día (pasados y futuros)
    query += ' AND DATE(fecha) = DATE(CONVERT_TZ(NOW(), \'UTC\', \'America/Lima\'))';
  } else if (filtro === 'semana') {
    // Para "semana", mostrar recordatorios futuros de la próxima semana
    query += ' AND fecha BETWEEN CONVERT_TZ(NOW(), \'UTC\', \'America/Lima\') AND DATE_ADD(DATE(CONVERT_TZ(NOW(), \'UTC\', \'America/Lima\')), INTERVAL 7 DAY)';
  } else if (filtro === 'mes') {
    // Para "mes", mostrar recordatorios futuros del mes actual
    query += ' AND fecha >= CONVERT_TZ(NOW(), \'UTC\', \'America/Lima\') AND MONTH(fecha) = MONTH(CONVERT_TZ(NOW(), \'UTC\', \'America/Lima\')) AND YEAR(fecha) = YEAR(CONVERT_TZ(NOW(), \'UTC\', \'America/Lima\'))';
  } else if (filtro === 'pasados') {
    // Para consultas de recordatorios pasados, mostrar solo los que ya pasaron su fecha
    query += ' AND fecha < CONVERT_TZ(NOW(), \'UTC\', \'America/Lima\')';
  } else {
    // Para consultas normales (todos, sin filtro), mostrar solo recordatorios futuros
    // Usar CONVERT_TZ para manejar correctamente la zona horaria de Perú
    query += ' AND fecha >= CONVERT_TZ(NOW(), \'UTC\', \'America/Lima\')';
  }
  
  query += ' ORDER BY fecha ASC, prioridad DESC';
  
  console.log('🔍 Query ejecutada:', query);
  console.log('📋 Parámetros:', params);
  
  pool.query(query, params, (err, results) => {
    if (err) {
      console.log('❌ Error en consulta:', err.message);
      return res.status(500).json({
        error: 'Error de base de datos',
        message: err.message
      });
    }
    
    console.log('📊 Resultados encontrados:', results.length);
    console.log('📋 Datos:', results);
    
    // Optimizar respuesta para IA - solo campos esenciales
    const optimizedData = results.map(record => ({
      id: record.id,
      titulo: record.titulo,
      descripcion: record.descripcion,
      fecha: formatDateForUser(record.fecha),
      tipo: record.tipo,
      prioridad: record.prioridad
    }));
    
    res.json({
      total: results.length,
      recordatorios: optimizedData
    });
  });
});

// Endpoint para editar un recordatorio específico
app.put('/editar-recordatorio/:id', (req, res) => {
  const { id } = req.params;
  const { titulo, descripcion, fecha, tipo, prioridad, telefono_usuario } = req.body;
  
  // Validar que se proporcione el teléfono del usuario (obligatorio)
  if (!telefono_usuario) {
    return res.status(400).json({
      error: 'Datos incompletos',
      message: 'Se requiere telefono_usuario'
    });
  }
  
  // Convertir fecha ISO a formato MySQL DATETIME si se proporciona
  let fechaMySQL = fecha;
  if (fecha) {
    try {
      const fechaObj = new Date(fecha);
      if (isNaN(fechaObj.getTime())) {
        throw new Error('Fecha inválida');
      }
      // Restar 5 horas para compensar la zona horaria de Perú (UTC-5)
      fechaObj.setHours(fechaObj.getHours() - 5);
      // Convertir a formato MySQL: YYYY-MM-DD HH:MM:SS
      fechaMySQL = fechaObj.toISOString().slice(0, 19).replace('T', ' ');
      console.log('📅 Fecha convertida para MySQL (edición, ajustada -5h):', fechaMySQL);
    } catch (error) {
      console.log('❌ Error convirtiendo fecha (edición):', error.message);
      return res.status(400).json({
        error: 'Fecha inválida',
        message: 'El formato de fecha no es válido'
      });
    }
  }

  // Validar que al menos un campo a modificar esté presente
  const camposModificables = { titulo, descripcion, fecha: fechaMySQL, tipo, prioridad };
  const tieneCamposModificables = Object.values(camposModificables).some(valor => valor !== undefined && valor !== null && valor !== '');
  
  if (!tieneCamposModificables) {
    return res.status(400).json({
      error: 'Datos incompletos',
      message: 'Se requiere al menos un campo a modificar: titulo, descripcion, fecha, tipo, prioridad'
    });
  }
  
  // Primero verificar que el recordatorio pertenece al usuario
  pool.query(
    'SELECT id FROM recordatorios WHERE id = ? AND telefono_usuario = ?',
    [id, telefono_usuario],
    (err, results) => {
      if (err) {
        return res.status(500).json({
          error: 'Error de base de datos',
          message: err.message
        });
      }
      
      if (results.length === 0) {
        return res.status(403).json({
          error: 'Acceso denegado',
          message: 'No tienes permisos para modificar este recordatorio'
        });
      }
      
      // Construir la consulta UPDATE dinámicamente con solo los campos proporcionados
      const camposUpdate = [];
      const valoresUpdate = [];
      
      if (titulo !== undefined && titulo !== null && titulo !== '') {
        camposUpdate.push('titulo = ?');
        valoresUpdate.push(titulo);
      }
      if (descripcion !== undefined && descripcion !== null && descripcion !== '') {
        camposUpdate.push('descripcion = ?');
        valoresUpdate.push(descripcion);
      }
      if (fecha !== undefined && fecha !== null && fecha !== '') {
        camposUpdate.push('fecha = ?');
        valoresUpdate.push(fechaMySQL);
      }
      if (tipo !== undefined && tipo !== null && tipo !== '') {
        camposUpdate.push('tipo = ?');
        valoresUpdate.push(tipo);
      }
      if (prioridad !== undefined && prioridad !== null && prioridad !== '') {
        camposUpdate.push('prioridad = ?');
        valoresUpdate.push(prioridad);
      }
      
      // Agregar ID y telefono_usuario al final para la condición WHERE
      valoresUpdate.push(id, telefono_usuario);
      
      const queryUpdate = `UPDATE recordatorios SET ${camposUpdate.join(', ')} WHERE id = ? AND telefono_usuario = ?`;
      
      // Actualizar el recordatorio
      pool.query(
        queryUpdate,
        valoresUpdate,
        (err2, results2) => {
          if (err2) {
            return res.status(500).json({
              error: 'Error de base de datos',
              message: err2.message
            });
          }
          
          // Obtener los datos completos del recordatorio actualizado
          pool.query(
            'SELECT id, titulo, descripcion, fecha, tipo, prioridad, telefono_usuario, enviado, fecha_envio, estado, created_at FROM recordatorios WHERE id = ?',
            [id],
            async (err3, recordatorio) => {
              if (err3) {
                return res.status(500).json({
                  error: 'Error obteniendo datos del recordatorio',
                  message: err3.message
                });
              }
              
              // Si se actualizó la fecha, actualizar en Redis
              if (fecha !== undefined && fecha !== null && fecha !== '') {
                try {
                  // Eliminar jobs anteriores si existen (tanto el de 15min como el exacto)
                  const job15min = await outgoingQueue.getJob(`recordatorio-${id}-15min`);
                  const jobExacto = await outgoingQueue.getJob(`recordatorio-${id}-exacto`);
                  
                  if (job15min) {
                    await job15min.remove();
                    console.log(`🗑️ Job 15min anterior eliminado para recordatorio ID ${id}`);
                  }
                  if (jobExacto) {
                    await jobExacto.remove();
                    console.log(`🗑️ Job exacto anterior eliminado para recordatorio ID ${id}`);
                  }
                  
                  // También intentar eliminar por removeRepeatableByKey como respaldo
                  await outgoingQueue.removeRepeatableByKey(`recordatorio-${id}-15min`);
                  await outgoingQueue.removeRepeatableByKey(`recordatorio-${id}-exacto`);
                  
                  // Agregar nuevos jobs con la nueva fecha
                  await scheduleRecordatorio(recordatorio[0]);
                  
                  // Ejecutar limpieza inmediata de jobs huérfanos
                  try {
                    const jobsEliminados = await limpiarJobsHuerfanos();
                    if (jobsEliminados > 0) {
                      console.log(`🧹 Limpieza inmediata tras edición: ${jobsEliminados} jobs huérfanos eliminados`);
                    }
                  } catch (cleanupError) {
                    console.error('❌ Error en limpieza inmediata tras edición:', cleanupError);
                  }
                  
                } catch (scheduleError) {
                  console.error('❌ Error actualizando recordatorio en Redis:', scheduleError);
                  // No fallar la respuesta, solo loguear el error
                }
              }
              
              // Optimizar respuesta para IA - solo campos esenciales
              const optimizedRecordatorio = {
                id: recordatorio[0].id,
                titulo: recordatorio[0].titulo,
                descripcion: recordatorio[0].descripcion,
                fecha: formatDateForUser(recordatorio[0].fecha),
                tipo: recordatorio[0].tipo,
                prioridad: recordatorio[0].prioridad
              };
              
              res.json({
                id: id,
                recordatorio: optimizedRecordatorio
              });
            }
          );
        }
      );
    }
  );
});

// Endpoint para eliminar un recordatorio
app.delete('/eliminar-recordatorio/:id', (req, res) => {
  const { id } = req.params;
  const { telefono_usuario } = req.query;
  
  // Validar que se proporcione el teléfono del usuario
  if (!telefono_usuario) {
    return res.status(400).json({
      error: 'Teléfono requerido',
      message: 'Se requiere el parámetro telefono_usuario'
    });
  }
  
  // Primero verificar que el recordatorio pertenece al usuario
  pool.query(
    'SELECT id FROM recordatorios WHERE id = ? AND telefono_usuario = ?',
    [id, telefono_usuario],
    (err, results) => {
      if (err) {
        return res.status(500).json({
          error: 'Error de base de datos',
          message: err.message
        });
      }
      
      if (results.length === 0) {
        return res.status(403).json({
          error: 'Acceso denegado',
          message: 'No tienes permisos para eliminar este recordatorio'
        });
      }
      
      // Marcar el recordatorio como deshabilitado (soft delete)
      pool.query(
        'UPDATE recordatorios SET disabled = 1, estado = "cancelado", updated_at = NOW() WHERE id = ? AND telefono_usuario = ?',
        [id, telefono_usuario],
        async (err2, results2) => {
          if (err2) {
            return res.status(500).json({
              error: 'Error de base de datos',
              message: err2.message
            });
          }
          
          // Eliminar jobs de Redis si existen (tanto el de 15min como el exacto)
          try {
            // Intentar eliminar por jobId directo primero
            const job15min = await outgoingQueue.getJob(`recordatorio-${id}-15min`);
            const jobExacto = await outgoingQueue.getJob(`recordatorio-${id}-exacto`);
            
            if (job15min) {
              await job15min.remove();
              console.log(`🗑️ Job 15min eliminado para recordatorio ID ${id}`);
            }
            if (jobExacto) {
              await jobExacto.remove();
              console.log(`🗑️ Job exacto eliminado para recordatorio ID ${id}`);
            }
            
            // También intentar eliminar por removeRepeatableByKey como respaldo
            await outgoingQueue.removeRepeatableByKey(`recordatorio-${id}-15min`);
            await outgoingQueue.removeRepeatableByKey(`recordatorio-${id}-exacto`);
            
            console.log(`✅ Jobs eliminados de Redis para recordatorio ID ${id} (15min y exacto)`);
            
            // Ejecutar limpieza inmediata de jobs huérfanos después de eliminar
            try {
              const jobsEliminados = await limpiarJobsHuerfanos();
              if (jobsEliminados > 0) {
                console.log(`🧹 Limpieza inmediata: ${jobsEliminados} jobs huérfanos adicionales eliminados`);
              }
            } catch (cleanupError) {
              console.error('❌ Error en limpieza inmediata de jobs huérfanos:', cleanupError);
            }
            
          } catch (removeError) {
            console.error('❌ Error eliminando jobs de Redis:', removeError);
            // No fallar la respuesta, solo loguear el error
          }
          
          res.json({
            id: id,
            deshabilitado: true
          });
        }
      );
    }
  );
});

// Endpoint para obtener recordatorios pendientes de envío
app.get('/recordatorios-pendientes', (req, res) => {
  const { telefono_usuario } = req.query;
  
  // Si se especifica un teléfono, obtener solo los de ese usuario
  let query = 'SELECT * FROM recordatorios WHERE estado = "pendiente" AND enviado = 0 AND disabled = 0';
  let params = [];
  
  if (telefono_usuario) {
    query += ' AND telefono_usuario = ?';
    params.push(telefono_usuario);
  }
  
  query += ' ORDER BY fecha ASC, prioridad DESC';
  
  pool.query(query, params, (err, results) => {
    if (err) {
      return res.status(500).json({
        error: 'Error de base de datos',
        message: err.message
      });
    }
    
    // Optimizar respuesta para IA - solo campos esenciales
    const optimizedData = results.map(record => ({
      id: record.id,
      titulo: record.titulo,
      descripcion: record.descripcion,
      fecha: formatDateForUser(record.fecha),
      tipo: record.tipo,
      prioridad: record.prioridad
    }));
    
    res.json({
      total: results.length,
      recordatorios: optimizedData
    });
  });
});

// Endpoint para marcar recordatorio como enviado
app.put('/marcar-enviado/:id', (req, res) => {
  const { id } = req.params;
  
  pool.query(
    'UPDATE recordatorios SET enviado = 1, fecha_envio = NOW(), estado = "enviado" WHERE id = ?',
    [id],
    (err, results) => {
      if (err) {
        return res.status(500).json({
          error: 'Error de base de datos',
          message: err.message
        });
      }
      
      if (results.affectedRows === 0) {
        return res.status(404).json({
          error: 'Recordatorio no encontrado',
          message: `No se encontró un recordatorio con ID ${id}`
        });
      }
      
      res.json({
        success: true,
        message: 'Recordatorio marcado como enviado',
        id: id
      });
    }
  );
});

// Endpoint para limpiar manualmente recordatorios vencidos
app.post('/limpiar-recordatorios-vencidos', async (req, res) => {
  try {
    const recordatoriosDeshabilitados = await limpiarRecordatoriosVencidosManual();
    
    res.json({
      success: true,
      message: `Limpieza completada`,
      recordatorios_deshabilitados: recordatoriosDeshabilitados
    });
  } catch (error) {
    console.error('❌ Error en limpieza manual:', error);
    res.status(500).json({
      error: 'Error en limpieza',
      message: error.message
    });
  }
});

// Endpoint para limpiar jobs huérfanos manualmente
app.post('/limpiar-jobs-huerfanos', async (req, res) => {
  try {
    const jobsEliminados = await limpiarJobsHuerfanos();
    
    res.json({
      success: true,
      message: `Limpieza de jobs huérfanos completada`,
      jobs_eliminados: jobsEliminados
    });
  } catch (error) {
    console.error('❌ Error en limpieza de jobs huérfanos:', error);
    res.status(500).json({
      error: 'Error en limpieza de jobs huérfanos',
      message: error.message
    });
  }
});

// Endpoint para buscar publicaciones de El Peruano
app.get('/buscar-publicaciones', buscarPublicaciones);

// Endpoint para obtener estadísticas de publicaciones
app.get('/estadisticas-publicaciones', obtenerEstadisticasPublicaciones);

// Endpoint para obtener sectores disponibles
app.get('/sectores-disponibles', obtenerSectoresDisponibles);


// Endpoint para obtener recordatorios en Redis
app.get('/recordatorios-redis', async (req, res) => {
  try {
    const waitingJobs = await outgoingQueue.getWaiting();
    const delayedJobs = await outgoingQueue.getDelayed();
    const activeJobs = await outgoingQueue.getActive();
    
    const allJobs = [...waitingJobs, ...delayedJobs, ...activeJobs];
    
    // Filtrar solo los jobs de recordatorios
    const recordatorioJobs = allJobs.filter(job => 
      job.data.recordatorioId && job.name === 'send-recordatorio'
    );
    
    const programados = recordatorioJobs.map(job => ({
      id: job.id,
      recordatorioId: job.data.recordatorioId,
      telefono_usuario: job.data.to?.replace('@s.whatsapp.net', ''),
      titulo: job.data.text?.split('\n')[1]?.replace('*', '').replace('*', '') || 'Sin título',
      fecha_programada: new Date(job.timestamp + job.delay).toISOString(),
      delay: job.delay,
      estado: job.opts.delay > 0 ? 'programado' : 'listo',
      tipo_recordatorio: job.data.tipo || 'desconocido' // 'aviso_15min' o 'hora_exacta'
    }));
    
    res.json({
      success: true,
      message: 'Recordatorios en Redis obtenidos correctamente',
      total: programados.length,
      data: programados
    });
  } catch (error) {
    res.status(500).json({
      error: 'Error obteniendo recordatorios de Redis',
      message: error.message
    });
  }
});


// Función para crear tabla de recordatorios si no existe
function crearTablaRecordatorios() {
  const createTableQuery = `
    CREATE TABLE IF NOT EXISTS recordatorios (
      id INT AUTO_INCREMENT PRIMARY KEY,
      titulo VARCHAR(255) NOT NULL,
      descripcion TEXT,
      fecha DATETIME NOT NULL,
      tipo VARCHAR(100) NOT NULL,
      prioridad ENUM('alta', 'media', 'baja') DEFAULT 'media',
      telefono_usuario VARCHAR(20) NOT NULL,
      enviado TINYINT(1) DEFAULT 0,
      fecha_envio TIMESTAMP NULL,
      estado ENUM('pendiente', 'enviado', 'cancelado') DEFAULT 'pendiente',
      disabled TINYINT(1) DEFAULT 0,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
    )
  `;
  
  pool.query(createTableQuery, (err, results) => {
    if (err) {
      console.error('❌ Error creando tabla recordatorios:', err);
    } else {
      console.log('✅ Tabla recordatorios verificada/creada');
    }
  });
}


// Crear tablas al iniciar
crearTablaRecordatorios();
crearTablaUsuarios();

// Inicializar jobs
initializeJobs(pool, outgoingQueue);
inicializarJobs();

// Inicializar programador de scraping
initializeScrapingScheduler();

// Endpoint temporal para probar envío de mensaje simple
app.post('/test-enviar-mensaje', async (req, res) => {
  try {
    const { to, text } = req.body;
    const numeroDestino = to || '51991893321@s.whatsapp.net'; // Admin por defecto
    const mensaje = text || 'Hola, este es un mensaje de prueba';
    
    console.log(`🧪 [TEST] Agregando mensaje de prueba a la cola...`);
    console.log(`🧪 [TEST] Para: ${numeroDestino}`);
    console.log(`🧪 [TEST] Mensaje: ${mensaje}`);
    
    const job = await outgoingQueue.add('test-mensaje', {
      to: numeroDestino,
      text: mensaje,
      timestamp: new Date().toISOString()
    }, {
      attempts: 3,
      backoff: {
        type: 'exponential',
        delay: 2000
      }
    });
    
    console.log(`✅ [TEST] Mensaje agregado a la cola (Job ID: ${job.id})`);
    
    res.json({
      success: true,
      message: 'Mensaje de prueba agregado a la cola',
      jobId: job.id,
      to: numeroDestino,
      text: mensaje
    });
  } catch (error) {
    console.error('❌ [TEST] Error:', error);
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

// Arrancar servidor
// Puerto de la API Express (usar variable de entorno o default 3001)
const PORT = process.env.API_PORT || 3001;
app.listen(PORT, () => {
  console.log(`🚀 Servidor corriendo en http://localhost:${PORT}`);
});
