const mysql = require('mysql2/promise');
const { Queue } = require('bullmq');
const IORedis = require('ioredis');
const axios = require('axios');

// Usar la misma conexión Redis que el bot
const connection = new IORedis({
    host: process.env.REDIS_HOST || 'redis-bot',
    port: process.env.REDIS_PORT || 6379,
    maxRetriesPerRequest: null,
});

// Usar la cola de salida existente del bot
const outgoingQueue = new Queue('notificaciones-outgoing-messages', { connection });

// Pool de conexiones MySQL
const pool = mysql.createPool({
    host: process.env.DB_HOST,
    user: process.env.DB_USER,
    password: process.env.DB_PASSWORD,
    database: process.env.DB_NAME,
    port: process.env.DB_PORT,
    waitForConnections: true,
    connectionLimit: 10,
    queueLimit: 0
});

// Función para obtener nuevos registros de un sector
async function obtenerNuevosRegistrosSector(sector) {
    try {
        const query = `
            SELECT A.id, A.fecha_publicacion, A.tipo_dispositivo, A.sumilla, A.url_pdf, A.fecha_registro, B.nombre_institucion
            FROM publicaciones_peruano AS A
            INNER JOIN vw_instituciones_unicas AS B ON A.sector = B.sector
            WHERE A.sector = ? 
            AND A.notificado = FALSE 
            AND DATE(A.fecha_publicacion) = CURDATE()
            ORDER BY A.fecha_registro DESC;
        `;
        
        const [rows] = await pool.execute(query, [sector]);
        return rows;
    } catch (error) {
        console.error(`❌ Error obteniendo registros del sector ${sector}:`, error.message);
        return [];
    }
}

// Función para obtener nuevos registros del sector 2042 (compatibilidad)
async function obtenerNuevosRegistrosSector2042() {
    return await obtenerNuevosRegistrosSector(2042);
}

// Función para obtener usuarios suscritos a un sector específico desde el endpoint /api/usuarios-suscritos
async function obtenerUsuariosPorSector(sector) {
    try {
        const fastApiBaseUrl = process.env.FASTAPI_BASE_URL || 'http://localhost:8000';
        const url = `${fastApiBaseUrl}/api/usuarios-suscritos`;
        
        console.log(`🔍 Obteniendo usuarios del sector ${sector} desde endpoint: ${url}`);
        
        const response = await axios.get(url);
        const { usuarios } = response.data;
        
        if (!usuarios || !Array.isArray(usuarios)) {
            console.warn('⚠️ Respuesta del endpoint no contiene usuarios válidos');
            return [];
        }
        
        // Filtrar usuarios que tienen una suscripción activa al sector especificado
        // Y que también tengan resumen_activo o notif_peruano activo (para recibir notificaciones durante el día)
        const usuariosSector = usuarios.filter(usuario => {
            // Verificar que tenga suscripción activa al sector
            const tieneSuscripcionSector = usuario.suscripciones && Array.isArray(usuario.suscripciones) &&
                usuario.suscripciones.some(
                    suscripcion => suscripcion.sector === sector && suscripcion.activa === true
                );
            
            // Verificar que tenga resumen_activo o notif_peruano activo para recibir notificaciones durante el día
            const esAdmin = usuario.admin === true || usuario.admin === 1;
            const tieneResumenActivo = usuario.resumen_activo === true || usuario.resumen_activo === 1;
            const tieneNotifPeruano = usuario.notif_peruano === true || usuario.notif_peruano === 1;
            
            // Para el sector 2042 (compatibilidad hacia atrás): Si tiene notif_peruano activo, incluirlo aunque no tenga suscripción explícita
            // Para otros sectores: Requiere suscripción explícita en usuarios_suscripciones_temas
            if (sector === 2042) {
                // Para sector 2042: Incluir si tiene suscripción explícita O si tiene notif_peruano activo (compatibilidad)
                if (tieneSuscripcionSector || tieneNotifPeruano) {
                    return esAdmin || tieneResumenActivo || tieneNotifPeruano;
                }
                return false;
            } else {
                // Para otros sectores: Requiere suscripción explícita
                if (!tieneSuscripcionSector) {
                    return false;
                }
                return esAdmin || tieneResumenActivo || tieneNotifPeruano;
            }
        });
        
        console.log(`👥 Usuarios encontrados para sector ${sector}: ${usuariosSector.length}`);
        
        // Formatear números de teléfono para WhatsApp
        return usuariosSector.map(usuario => {
            let telefono = usuario.telefono || '';
            // Agregar sufijo de WhatsApp si no lo tiene
            if (telefono && !telefono.includes('@')) {
                telefono = `${telefono}@s.whatsapp.net`;
            }
            return {
                phone_number: telefono
            };
        });
    } catch (error) {
        console.error(`❌ Error obteniendo usuarios del sector ${sector}:`, error.message);
        if (error.response) {
            console.error('❌ Respuesta del servidor:', error.response.status, error.response.data);
        }
        return [];
    }
}

// Función para obtener usuarios suscritos a notificaciones de El Peruano (compatibilidad)
async function obtenerUsuariosNotificacionesElPeruano() {
    return await obtenerUsuariosPorSector(2042);
}

// Función para marcar registros como notificados
async function marcarComoNotificados(ids) {
    if (ids.length === 0) return;
    
    try {
        const placeholders = ids.map(() => '?').join(',');
        const query = `UPDATE publicaciones_peruano SET notificado = TRUE WHERE id IN (${placeholders})`;
        await pool.execute(query, ids);
        console.log(`✅ Marcados como notificados: ${ids.length} registros`);
    } catch (error) {
        console.error('❌ Error marcando registros como notificados:', error.message);
    }
}

// Función para formatear fecha sin hora
function formatearFecha(fecha) {
    if (!fecha) return '';
    const fechaObj = new Date(fecha);
    return fechaObj.toLocaleDateString('es-PE', {
        year: 'numeric',
        month: '2-digit',
        day: '2-digit'
    });
}

// Función para formatear mensaje de notificación
function formatearMensajeNotificacion(registros) {
    if (registros.length === 0) return null;
    
    const hora = new Date().toLocaleTimeString('es-PE', { 
        hour: '2-digit', 
        minute: '2-digit',
        timeZone: 'America/Lima'
    });
    
    // Obtener el nombre de la institución del primer registro (todos deberían ser del mismo sector)
    const nombreInstitucion = registros[0].nombre_institucion || 'Sector 2042';
    
    let mensaje = `📢 *Nuevas publicaciones de ${nombreInstitucion} - ${hora}*\n\n`;
    
    if (registros.length === 1) {
        mensaje += `📄 *${registros[0].tipo_dispositivo}*\n`;
        mensaje += `🏢 *Institución:* ${registros[0].nombre_institucion || 'No especificada'}\n`;
        mensaje += `${registros[0].sumilla}\n`;
        mensaje += `📅 ${formatearFecha(registros[0].fecha_publicacion)}\n`;
        mensaje += `🔗 [Ver PDF](${registros[0].url_pdf})\n`;
    } else {
        mensaje += `Se encontraron *${registros.length} nuevas publicaciones*:\n\n`;
        
        registros.forEach((registro, index) => {
            mensaje += `${index + 1}. *${registro.tipo_dispositivo}*\n`;
            mensaje += `   🏢 *Institución:* ${registro.nombre_institucion || 'No especificada'}\n`;
            mensaje += `   ${registro.sumilla.substring(0, 100)}${registro.sumilla.length > 100 ? '...' : ''}\n`;
            mensaje += `   📅 ${formatearFecha(registro.fecha_publicacion)}\n`;
            mensaje += `   🔗 [Ver PDF](${registro.url_pdf})\n\n`;
        });
    }
    
    return mensaje;
}

// Función principal para procesar notificaciones
async function procesarNotificacionesSector2042() {
    // Estadísticas globales
    let totalSectoresProcesados = 0;
    let totalSectoresConRegistros = 0;
    let totalSectoresConUsuarios = 0;
    let totalNotificacionesAgregadas = 0;
    let totalRegistrosMarcados = 0;
    
    try {
        // Obtener sectores únicos con usuarios suscritos activos
        const querySectores = `
            SELECT DISTINCT sector 
            FROM usuarios_suscripciones_temas 
            WHERE activo = TRUE
        `;
        const [sectores] = await pool.execute(querySectores);
        
        if (sectores.length === 0) {
            console.log('ℹ️ No hay sectores con usuarios suscritos activos');
            return { totalNotificaciones: 0, totalSectores: 0 };
        }
        
        console.log(`🔍 Procesando ${sectores.length} sectores con suscripciones activas...`);
        
        // Procesar cada sector
        for (const { sector } of sectores) {
            totalSectoresProcesados++;
            console.log(`🔍 Verificando nuevos registros del sector ${sector}...`);
            
            const nuevosRegistros = await obtenerNuevosRegistrosSector(sector);
            
            if (nuevosRegistros.length === 0) {
                console.log(`ℹ️ No hay nuevos registros del sector ${sector} para notificar`);
                continue;
            }
            
            totalSectoresConRegistros++;
            console.log(`📊 Encontrados ${nuevosRegistros.length} nuevos registros del sector ${sector}`);
            
            // Formatear mensaje
            const mensaje = formatearMensajeNotificacion(nuevosRegistros);
            
            if (!mensaje) {
                console.log(`⚠️ No se pudo formatear el mensaje de notificación para el sector ${sector}`);
                continue;
            }
            
            // Obtener usuarios suscritos a este sector (incluye admin si está en la tabla)
            const usuariosNotificaciones = await obtenerUsuariosPorSector(sector);
            
            console.log(`👥 Usuarios encontrados para sector ${sector}: ${usuariosNotificaciones.length}`);
            if (usuariosNotificaciones.length > 0) {
                usuariosNotificaciones.forEach(u => console.log(`   - ${u.phone_number}`));
            }
            
            if (usuariosNotificaciones.length === 0) {
                console.log(`⚠️ Sector ${sector}: Hay ${nuevosRegistros.length} registros nuevos pero NO hay usuarios suscritos para recibir notificaciones`);
                continue;
            }
            
            totalSectoresConUsuarios++;
            
            // Guardar los IDs de los registros antes de agregar a la cola
            const ids = nuevosRegistros.map(registro => registro.id);
            
            // Contar cuántas notificaciones se enviarán
            const totalNotificaciones = usuariosNotificaciones.length;
            console.log(`📤 Agregando ${totalNotificaciones} notificaciones a la cola para el sector ${sector}...`);
            
            // Agregar todos los jobs a la cola de una vez, sin delay
            // El worker con concurrency: 1 los procesará secuencialmente
            const jobs = [];
            let notificacionesAgregadasSector = 0;
            
            for (let i = 0; i < usuariosNotificaciones.length; i++) {
                const usuario = usuariosNotificaciones[i];
                console.log(`📤 Agregando notificación a la cola para: ${usuario.phone_number}`);
                try {
                    const jobData = {
                        to: usuario.phone_number,
                        text: mensaje,
                        timestamp: new Date().toISOString(),
                        sectorId: sector,
                        registroIds: ids,
                        totalNotificaciones: totalNotificaciones,
                        indiceNotificacion: i + 1
                    };
                    
                    const job = await outgoingQueue.add('notificacion-sector', jobData);
                    jobs.push(job);
                    notificacionesAgregadasSector++;
                    totalNotificacionesAgregadas++;
                    console.log(`✅ Notificación agregada a la cola (Job ID: ${job.id}) para ${usuario.phone_number}`);
                } catch (error) {
                    console.error(`❌ Error agregando notificación a la cola para ${usuario.phone_number}:`, error);
                    throw error;
                }
            }
            
            console.log(`✅ Sector ${sector}: ${notificacionesAgregadasSector} notificaciones agregadas a la cola (${nuevosRegistros.length} registros)`);
            
            // Esperar un tiempo para que se procesen todos los jobs
            await new Promise(resolve => setTimeout(resolve, totalNotificaciones * 3000));
            
            // Marcar registros como notificados
            await marcarComoNotificados(ids);
            totalRegistrosMarcados += ids.length;
            console.log(`✅ Sector ${sector}: ${ids.length} registros marcados como notificados`);
        }
        
        // Resumen final
        console.log('\n📊 ===== RESUMEN DE NOTIFICACIONES =====');
        console.log(`📋 Sectores procesados: ${totalSectoresProcesados}`);
        console.log(`📄 Sectores con registros nuevos: ${totalSectoresConRegistros}`);
        console.log(`👥 Sectores con usuarios suscritos: ${totalSectoresConUsuarios}`);
        console.log(`📤 Notificaciones agregadas a la cola: ${totalNotificacionesAgregadas}`);
        console.log(`✅ Registros marcados como notificados: ${totalRegistrosMarcados}`);
        console.log('========================================\n');
        
        return {
            totalNotificaciones: totalNotificacionesAgregadas,
            totalSectores: totalSectoresProcesados,
            sectoresConRegistros: totalSectoresConRegistros,
            sectoresConUsuarios: totalSectoresConUsuarios,
            registrosMarcados: totalRegistrosMarcados
        };
        
    } catch (error) {
        console.error('❌ Error procesando notificaciones:', error.message);
        console.error('❌ Stack:', error.stack);
        throw error;
    }
}

// Función para extraer solo el número de teléfono
function extraerNumeroTelefono(phoneNumber) {
    // Remover @s.whatsapp.net y otros sufijos
    return phoneNumber.replace(/@.*$/, '');
}

// Función para verificar si el usuario ya está suscrito a notificaciones de El Peruano
async function verificarSuscripcionElPeruano(phoneNumber) {
    try {
        const numeroLimpio = extraerNumeroTelefono(phoneNumber);
        
        // Verificar en la tabla genérica de suscripciones
        const query = `
            SELECT activo FROM usuarios_notificaciones_elperuano 
            WHERE phone_number = ?
        `;
        
        const [rows] = await pool.execute(query, [numeroLimpio]);
        
        if (rows.length === 0) {
            return { suscrito: false, activo: false };
        }
        
        return { suscrito: true, activo: rows[0].activo };
    } catch (error) {
        console.error('❌ Error verificando suscripción:', error.message);
        return { suscrito: false, activo: false };
    }
}

// Función para suscribir usuario a notificaciones de El Peruano
async function suscribirUsuarioElPeruano(phoneNumber) {
    try {
        const numeroLimpio = extraerNumeroTelefono(phoneNumber);
        
        // Verificar si ya está suscrito y activo
        const estadoSuscripcion = await verificarSuscripcionElPeruano(phoneNumber);
        
        if (estadoSuscripcion.suscrito && estadoSuscripcion.activo) {
            console.log(`ℹ️ Usuario ${numeroLimpio} ya está suscrito a notificaciones de El Peruano`);
            return { success: false, alreadySubscribed: true };
        }
        
        // Usar API FastAPI para suscribir usuario usando el endpoint de Usuarios
        const fastApiBaseUrl = process.env.FASTAPI_BASE_URL || 'http://localhost:8000';
        
        // Primero obtener el usuario por teléfono
        const usuarioResponse = await axios.get(`${fastApiBaseUrl}/api/usuarios/telefono/${numeroLimpio}`);
        
        if (usuarioResponse.data && usuarioResponse.data.success && usuarioResponse.data.usuario) {
            const userId = usuarioResponse.data.usuario.id;
            
            // Actualizar suscripción usando el endpoint de usuarios
            const updateResponse = await axios.put(`${fastApiBaseUrl}/api/usuarios/${userId}/suscripciones`, {
                notif_peruano: true
            });
            
            if (updateResponse.data && updateResponse.data.success) {
                console.log(`✅ Usuario ${numeroLimpio} suscrito a notificaciones de El Peruano (via API FastAPI)`);
                return { success: true, alreadySubscribed: false };
            } else {
                console.log(`⚠️ Respuesta inesperada de API FastAPI:`, updateResponse.data);
                return { success: false, alreadySubscribed: false };
            }
        } else {
            console.log(`⚠️ Usuario ${numeroLimpio} no encontrado en la base de datos`);
            return { success: false, alreadySubscribed: false };
        }
    } catch (error) {
        console.error('❌ Error suscribiendo usuario:', error.message);
        if (error.response) {
            console.error('❌ Respuesta de error de API:', error.response.data);
        }
        return { success: false, alreadySubscribed: false };
    }
}

// Función para desuscribir usuario de notificaciones de El Peruano
async function desuscribirUsuarioElPeruano(phoneNumber) {
    try {
        const numeroLimpio = extraerNumeroTelefono(phoneNumber);
        console.log(`🔍 Desuscribiendo usuario: ${phoneNumber} -> ${numeroLimpio}`);
        
        // Usar API FastAPI para desuscribir usuario usando el endpoint de Usuarios
        const fastApiBaseUrl = process.env.FASTAPI_BASE_URL || 'http://localhost:8000';
        
        try {
            // Primero obtener el usuario por teléfono
            const usuarioResponse = await axios.get(`${fastApiBaseUrl}/api/usuarios/telefono/${numeroLimpio}`);
            
            if (usuarioResponse.data && usuarioResponse.data.success && usuarioResponse.data.usuario) {
                const userId = usuarioResponse.data.usuario.id;
                
                // Actualizar suscripción usando el endpoint de usuarios
                const updateResponse = await axios.put(`${fastApiBaseUrl}/api/usuarios/${userId}/suscripciones`, {
                    notif_peruano: false
                });
                
                if (updateResponse.data && updateResponse.data.success) {
                    console.log(`✅ Usuario ${numeroLimpio} desuscrito de notificaciones de El Peruano (via API FastAPI)`);
                    return true;
                } else {
                    console.log(`⚠️ Respuesta inesperada de API FastAPI:`, updateResponse.data);
                    return false;
                }
            } else {
                // Si el usuario no estaba registrado, no es un error crítico
                console.log(`ℹ️ Usuario ${numeroLimpio} no estaba registrado o ya estaba desuscrito`);
                return false;
            }
        } catch (error) {
            if (error.response && error.response.status === 404) {
                // Usuario no encontrado, no es un error crítico
                console.log(`ℹ️ Usuario ${numeroLimpio} no encontrado`);
                return false;
            }
            throw error;
        }
    } catch (error) {
        console.error('❌ Error desuscribiendo usuario:', error.message);
        if (error.response) {
            console.error('❌ Respuesta de error de API:', error.response.data);
            // Si el usuario no existe, la API puede retornar 404 o success: false
            if (error.response.status === 404 || (error.response.data && !error.response.data.success)) {
                return false; // No es un error crítico, solo el usuario no estaba suscrito
            }
        }
        console.error('❌ Stack trace:', error.stack);
        return false;
    }
}

module.exports = {
    procesarNotificacionesSector2042,
    obtenerNuevosRegistrosSector2042,
    marcarComoNotificados,
    verificarSuscripcionElPeruano,
    suscribirUsuarioElPeruano,
    desuscribirUsuarioElPeruano,
    obtenerUsuariosNotificacionesElPeruano
};
