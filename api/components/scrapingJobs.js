const { Queue, Worker } = require('bullmq');
const IORedis = require('ioredis');
const axios = require('axios');
const { runScraping } = require('./scraping_elperuano');
const { procesarNotificacionesSector2042 } = require('./notificacionesSector');
const { scrapeAndSave } = require('./mapear_instituciones');
const { config } = require('../../src/config');

// Usar la misma conexión Redis que el bot
const connection = new IORedis({
    host: process.env.REDIS_HOST || 'redis-bot',
    port: process.env.REDIS_PORT || 6379,
    maxRetriesPerRequest: null,
});

// Crear cola para scraping
const scrapingQueue = new Queue('scraping-elperuano', { connection });

// Crear cola para notificaciones
const outgoingQueue = new Queue('notificaciones-outgoing-messages', { connection });

// Función para obtener fecha actual en formato YYYYMMDD
function getCurrentDateString() {
    const now = new Date();
    const year = now.getFullYear();
    const month = String(now.getMonth() + 1).padStart(2, '0');
    const day = String(now.getDate()).padStart(2, '0');
    return `${year}${month}${day}`;
}

// Función para obtener fecha actual en formato YYYY-MM-DD (para endpoints)
function getCurrentDateISO() {
    const now = new Date();
    const year = now.getFullYear();
    const month = String(now.getMonth() + 1).padStart(2, '0');
    const day = String(now.getDate()).padStart(2, '0');
    return `${year}-${month}-${day}`;
}

// Función para obtener resumen de documentos por sectores del día actual
async function obtenerResumenPorSectores() {
    try {
        const fechaActual = getCurrentDateISO(); // Formato YYYY-MM-DD para el endpoint
        const fastApiBaseUrl = process.env.FASTAPI_BASE_URL || 'http://localhost:8000';
        const url = `${fastApiBaseUrl}/publicaciones?fecha=${fechaActual}`;
        
        console.log(`🔍 Obteniendo resumen por sectores desde endpoint: ${url}`);
        
        const response = await axios.get(url);
        const { publicaciones } = response.data;
        
        if (!publicaciones || !Array.isArray(publicaciones)) {
            console.warn('⚠️ Respuesta del endpoint no contiene publicaciones válidas');
            return [];
        }
        
        // Eliminar duplicados basándose en la URL (url_pdf) para evitar contar la misma publicación múltiples veces
        const urlsVistas = new Set();
        const publicacionesUnicas = publicaciones.filter(pub => {
            const url = (pub.url_pdf || '').trim().toLowerCase();
            if (!url) {
                // Si no tiene URL, usar id como identificador alternativo
                const id = pub.id;
                if (id && urlsVistas.has(`id:${id}`)) {
                    return false;
                }
                if (id) {
                    urlsVistas.add(`id:${id}`);
                }
                return true;
            }
            if (urlsVistas.has(url)) {
                return false; // Duplicado, excluir
            }
            urlsVistas.add(url);
            return true; // Única, incluir
        });
        
        console.log(`📊 Total de publicaciones recibidas: ${publicaciones.length}, únicas: ${publicacionesUnicas.length}`);
        
        // Agrupar por nombre_institucion y contar solo publicaciones únicas
        const resumenPorSectores = {};
        publicacionesUnicas.forEach(pub => {
            const nombreInstitucion = pub.nombre_institucion || 'Sin institución';
            resumenPorSectores[nombreInstitucion] = (resumenPorSectores[nombreInstitucion] || 0) + 1;
        });
        
        // Convertir a array y ordenar por cantidad descendente
        const resultado = Object.entries(resumenPorSectores)
            .map(([nombre_institucion, cantidad]) => ({ nombre_institucion, cantidad }))
            .sort((a, b) => b.cantidad - a.cantidad);
        
        // Calcular el total real sumando las cantidades
        const totalReal = resultado.reduce((sum, sector) => sum + sector.cantidad, 0);
        
        console.log(`🔍 Resumen por sectores obtenido:`, resultado);
        console.log(`📊 Total de documentos únicos: ${totalReal}`);
        
        return {
            resumen: resultado,
            total: totalReal
        };
    } catch (error) {
        console.error('❌ Error obteniendo resumen por sectores:', error.message);
        if (error.response) {
            console.error('❌ Respuesta del servidor:', error.response.status, error.response.data);
        }
        return [];
    }
}

// Función para obtener usuarios con resumen_activo=true desde el endpoint /api/usuarios-suscritos
async function obtenerUsuariosResumenActivo() {
    try {
        const fastApiBaseUrl = process.env.FASTAPI_BASE_URL || 'http://localhost:8000';
        const url = `${fastApiBaseUrl}/api/usuarios-suscritos`;
        
        console.log(`🔍 Obteniendo usuarios con resumen activo desde endpoint: ${url}`);
        
        const response = await axios.get(url);
        const { usuarios } = response.data;
        
        if (!usuarios || !Array.isArray(usuarios)) {
            console.warn('⚠️ Respuesta del endpoint no contiene usuarios válidos');
            return [];
        }
        
        // Filtrar solo usuarios con resumen_activo=true
        const usuariosResumen = usuarios.filter(usuario => usuario.resumen_activo === true);
        
        console.log(`👥 Usuarios con resumen activo encontrados: ${usuariosResumen.length}`);
        
        // Formatear números de teléfono para WhatsApp
        return usuariosResumen.map(usuario => {
            let telefono = usuario.telefono || '';
            // Agregar sufijo de WhatsApp si no lo tiene
            if (telefono && !telefono.includes('@')) {
                telefono = `${telefono}@s.whatsapp.net`;
            }
            return {
                id: usuario.usuario_id,
                nombre: usuario.nombre,
                email: usuario.email,
                telefono: telefono
            };
        });
    } catch (error) {
        console.error('❌ Error obteniendo usuarios con resumen activo:', error.message);
        if (error.response) {
            console.error('❌ Respuesta del servidor:', error.response.status, error.response.data);
        }
        return [];
    }
}

// Función para generar slugs antes del resumen
async function generarSlugsInstituciones() {
    try {
        const fastApiBaseUrl = process.env.FASTAPI_BASE_URL || 'http://localhost:8000';
        const url = `${fastApiBaseUrl}/generar-slugs-instituciones`;
        
        console.log(`🔄 Generando slugs de instituciones antes del resumen: ${url}`);
        
        const response = await axios.post(url);
        
        if (response.data && response.data.success) {
            console.log(`✅ Slugs generados: ${response.data.resumen.actualizados} actualizados, ${response.data.resumen.sin_cambios} sin cambios`);
            return true;
        } else {
            console.warn('⚠️ La generación de slugs no fue exitosa');
            return false;
        }
    } catch (error) {
        console.error('⚠️ Error generando slugs (no crítico, continuando con resumen):', error.message);
        if (error.response) {
            console.error('⚠️ Respuesta del servidor:', error.response.status, error.response.data);
        }
        // No lanzar el error para evitar que crashee el proceso de resumen
        return false;
    }
}

// Función para enviar notificación resumen del scraping
async function enviarNotificacionResumenScraping(result) {
    try {
        const fastApiBaseUrl = process.env.FASTAPI_BASE_URL || 'http://localhost:8000';
        const url = `${fastApiBaseUrl}/enviar-resumen-diario`;
        
        console.log(`📤 Enviando resumen diario usando endpoint: ${url}`);
        
        const response = await axios.post(url);
        
        if (response.data && response.data.success) {
            console.log(`✅ Resumen enviado exitosamente: ${response.data.usuarios_notificados} usuarios notificados`);
            console.log(`📊 Total documentos: ${response.data.resumen.total_documentos}`);
            return;
        } else {
            console.warn('⚠️ El endpoint no retornó éxito');
        }
    } catch (error) {
        console.error('❌ Error enviando notificación resumen desde endpoint:', error.message);
        if (error.response) {
            console.error('❌ Respuesta del servidor:', error.response.status, error.response.data);
        }
    }
}

// Función para enviar notificación de error al administrador
async function enviarNotificacionErrorScraping(error) {
    try {
        const ADMIN_PHONE = config.whatsapp.adminPhone;
        
        // Formatear mensaje de error
        const fechaActual = new Date().toLocaleString('es-PE', {
            timeZone: 'America/Lima',
            year: 'numeric',
            month: 'long',
            day: 'numeric',
            hour: '2-digit',
            minute: '2-digit'
        });
        
        let mensajeError = `❌ *ERROR EN SCRAPING EL PERUANO*\n\n`;
        mensajeError += `🕐 *Fecha:* ${fechaActual}\n`;
        mensajeError += `📄 *Estado:* Error en la ejecución\n`;
        mensajeError += `🔍 *Error:* ${error.message}\n\n`;
        mensajeError += `⚠️ *Acción requerida:* Revisar logs del sistema\n`;
        mensajeError += `📊 *Próxima ejecución:* Según horarios programados`;
        
        // Enviar notificación de error a la cola
        console.log(`📤 Agregando notificación de error a la cola para ${ADMIN_PHONE}...`);
        
        const job = await outgoingQueue.add('notificacion-error-scraping', {
            to: ADMIN_PHONE,
            text: mensajeError,
            timestamp: new Date().toISOString()
        }, {
            attempts: 5,
            backoff: {
                type: 'exponential',
                delay: 10000 // 10s, 20s, 40s, 80s, 160s
            }
        });
        
        console.log(`✅ Notificación de error agregada a la cola (Job ID: ${job.id}) para ${ADMIN_PHONE}`);
        
    } catch (notificationError) {
        console.error('❌ Error enviando notificación de error:', notificationError);
    }
}

// Worker para procesar jobs de scraping
const scrapingWorker = new Worker('scraping-elperuano', async (job) => {
    const { scheduledTime, peruHour, peruMinute } = job.data;
    const horaPeru = peruHour !== undefined 
        ? `${String(peruHour).padStart(2, '0')}:${String(peruMinute).padStart(2, '0')}`
        : scheduledTime;
    console.log(`🕐 Ejecutando scraping programado para hora Perú: ${horaPeru} (job ID: ${job.id})`);
    
    let scrapingResult = null;
    
    try {
        // 1. Ejecutar mapeo de instituciones para el día actual (ANTES del scraping)
        const fechaActual = getCurrentDateString();
        console.log(`🏢 Iniciando mapeo de instituciones para ${fechaActual}...`);
        try {
            await scrapeAndSave(fechaActual);
            console.log('✅ Mapeo de instituciones completado');
        } catch (mappingError) {
            console.error('⚠️ Error en mapeo de instituciones (no crítico):', mappingError.message);
            // No lanzar el error para evitar que crashee el worker
        }
        
        // 2. Ejecutar scraping
        scrapingResult = await runScraping();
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
        
        return scrapingResult;
        
    } catch (error) {
        console.error('❌ Error crítico en scraping programado:', error);
        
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
}, { connection });

// Función para obtener hora actual en zona horaria de Perú
function getPeruTime() {
    return new Date();
}

// Función para convertir hora de Perú a UTC (necesario si el servidor está en UTC)
function peruHourToUTC(hour, minute) {
    // Perú está en UTC-5, así que sumamos 5 horas
    let utcHour = hour + 5;
    let utcMinute = minute;
    
    if (utcHour >= 24) {
        utcHour = utcHour - 24;
    }
    
    return { hour: utcHour, minute: utcMinute };
}

// Función para programar scraping
async function scheduleScraping() {
    const now = getPeruTime();
    const serverTimezone = Intl.DateTimeFormat().resolvedOptions().timeZone;
    console.log(`🌍 Zona horaria del servidor: ${serverTimezone}`);
    console.log(`🕐 Hora actual en Perú: ${now.toLocaleString('es-PE', { timeZone: 'America/Lima' })}`);
    
    // Horarios: 8:00, 13:00, 17:00, 23:55 (hora de Perú - America/Lima)
    const schedulesPeru = [
        { hour: 8, minute: 0, name: '08:00 AM' },
        { hour: 13, minute: 0, name: '1:00 PM' },
        { hour: 17, minute: 26, name: '5:26 PM' },
        { hour: 23, minute: 55, name: '11:55 PM' }
    ];
    
    // Si el servidor está en UTC, convertir los horarios
    let schedules = schedulesPeru;
    if (serverTimezone === 'UTC' || serverTimezone.includes('UTC')) {
        console.log('⚠️ Servidor en UTC, ajustando horarios para hora de Perú...');
        schedules = schedulesPeru.map(s => {
            const utc = peruHourToUTC(s.hour, s.minute);
            return { ...s, hour: utc.hour, minute: utc.minute, originalHour: s.hour, originalMinute: s.minute };
        });
    }
    
    // Primero, eliminar todos los jobs repetitivos existentes para evitar duplicados
    try {
        const repeatableJobs = await scrapingQueue.getRepeatableJobs();
        console.log(`🔍 Encontrados ${repeatableJobs.length} jobs repetitivos existentes`);
        for (const repeatableJob of repeatableJobs) {
            await scrapingQueue.removeRepeatableByKey(repeatableJob.key);
            console.log(`🗑️ Job repetitivo eliminado: ${repeatableJob.key}`);
        }
    } catch (error) {
        console.error('⚠️ Error eliminando jobs repetitivos existentes:', error.message);
    }
    
    for (const schedule of schedules) {
        const cronPattern = `${schedule.minute} ${schedule.hour} * * *`;
        const repeatKey = `scraping-${schedule.hour}-${schedule.minute}`;
        
        // Programar job repetitivo con key única
        try {
            await scrapingQueue.add(
                'scraping-elperuano',
                { 
                    scheduledTime: new Date().toISOString(),
                    peruHour: schedule.originalHour || schedule.hour,
                    peruMinute: schedule.originalMinute || schedule.minute
                },
                {
                    repeat: {
                        pattern: cronPattern,
                        key: repeatKey
                    },
                    jobId: `${repeatKey}-${Date.now()}` // ID único para el primer job
                }
            );
            
            const horaPeru = schedule.originalHour !== undefined 
                ? `${String(schedule.originalHour).padStart(2, '0')}:${String(schedule.originalMinute).padStart(2, '0')}`
                : schedule.name;
            
            console.log(`✅ Scraping programado para ${schedule.name} (hora Perú: ${horaPeru}) - Cron: ${cronPattern} (${serverTimezone})`);
        } catch (error) {
            console.error(`❌ Error programando scraping para ${schedule.name}:`, error.message);
        }
    }
    
    console.log(`📅 Total de ${schedules.length} horarios programados`);
}

// Función para limpiar jobs antiguos
async function cleanupOldJobs() {
    const jobs = await scrapingQueue.getJobs(['completed', 'failed']);
    const oneDayAgo = Date.now() - (24 * 60 * 60 * 1000);
    
    for (const job of jobs) {
        if (job.timestamp < oneDayAgo) {
            await job.remove();
        }
    }
}

// Inicializar programación
async function initializeScrapingScheduler() {
    try {
        console.log('🚀 Inicializando programador de scraping...');
        
        // Verificar conexión a Redis
        try {
            await connection.ping();
            console.log('✅ Conexión a Redis verificada');
        } catch (redisError) {
            console.error('❌ Error conectando a Redis:', redisError.message);
            throw redisError;
        }
        
        // Limpiar jobs antiguos
        console.log('🧹 Limpiando jobs antiguos...');
        await cleanupOldJobs();
        console.log('✅ Limpieza de jobs antiguos completada');
        
        // Programar scraping
        console.log('📅 Programando horarios de scraping...');
        await scheduleScraping();
        
        // Verificar que los jobs se crearon correctamente
        const repeatableJobs = await scrapingQueue.getRepeatableJobs();
        console.log(`✅ Programador de scraping inicializado correctamente`);
        console.log(`📊 Total de jobs repetitivos activos: ${repeatableJobs.length}`);
        repeatableJobs.forEach(job => {
            console.log(`   - ${job.key}: ${job.pattern}`);
        });
    } catch (error) {
        console.error('❌ Error inicializando programador de scraping:', error);
        console.error('❌ Stack trace:', error.stack);
    }
}

// Manejar eventos del worker
scrapingWorker.on('completed', (job) => {
    console.log(`✅ Job de scraping completado: ${job.id}`);
});

scrapingWorker.on('failed', (job, err) => {
    console.error(`❌ Job de scraping falló: ${job.id}`, err.message);
    console.error(`❌ Stack trace:`, err.stack);
});

scrapingWorker.on('active', (job) => {
    console.log(`🔄 Job de scraping activo: ${job.id}`);
});

scrapingWorker.on('error', (err) => {
    console.error(`❌ Error en worker de scraping:`, err.message);
    console.error(`❌ Stack trace:`, err.stack);
});

module.exports = {
    scrapingQueue,
    scrapingWorker,
    scheduleScraping,
    initializeScrapingScheduler,
    enviarNotificacionResumenScraping,
    enviarNotificacionErrorScraping
};
