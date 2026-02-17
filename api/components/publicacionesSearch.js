const mysql = require('mysql2');

// Función para inicializar el pool de conexiones
function initializePool(dbPool) {
  pool = dbPool;
}

// Variable para almacenar el pool
let pool;

// Función utilitaria para formatear fechas de manera amigable (con hora)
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

// Función utilitaria para formatear solo fecha (sin hora)
function formatDateOnly(dateString) {
  if (!dateString) return null;
  
  const date = new Date(dateString);
  
  // Verificar si la fecha es válida
  if (isNaN(date.getTime())) return dateString;
  
  // Formatear solo la fecha
  const year = date.getFullYear();
  const month = String(date.getMonth() + 1).padStart(2, '0');
  const day = String(date.getDate()).padStart(2, '0');
  
  return `${year}-${month}-${day}`;
}

// Función helper para construir consultas de múltiples palabras
function buildMultiWordSearch(fieldName, searchTerm, params) {
  if (!searchTerm) return '';
  
  // Dividir el término de búsqueda en palabras individuales
  const words = searchTerm.trim().split(/\s+/).filter(word => word.length > 0);
  
  if (words.length === 0) return '';
  
  // Si es una sola palabra, usar LIKE simple
  if (words.length === 1) {
    params.push(`%${words[0]}%`);
    return ` AND ${fieldName} LIKE ?`;
  }
  
  // Si son múltiples palabras, usar AND para que todas las palabras estén presentes
  const conditions = words.map(() => {
    params.push(`%${words[0]}%`); // Usar la primera palabra para cada condición
    return `${fieldName} LIKE ?`;
  });
  
  // Actualizar los parámetros con todas las palabras
  params.splice(params.length - words.length, words.length);
  words.forEach(word => params.push(`%${word}%`));
  
  return ` AND (${conditions.join(' AND ')})`;
}

// Función para buscar publicaciones de El Peruano
function buscarPublicaciones(req, res) {
  const { 
    fecha_publicacion, 
    tipo_dispositivo, 
    sumilla, 
    nombre_institucion,
    sector,
    limit = 50,
    offset = 0
  } = req.query;
  
  console.log('🔍 RECIBIENDO BÚSQUEDA DE PUBLICACIONES:');
  console.log('📅 Fecha publicación:', fecha_publicacion);
  console.log('📄 Tipo dispositivo:', tipo_dispositivo);
  console.log('📝 Sumilla:', sumilla);
  console.log('🏢 Nombre institución:', nombre_institucion);
  console.log('🏛️ Sector:', sector);
  console.log('📊 Límite:', limit);
  console.log('📊 Offset:', offset);
  
  // Construir la consulta base con JOIN
  let query = `
    SELECT 
      p.id,
      p.fecha_publicacion,
      p.tipo_dispositivo,
      p.sector,
      p.sumilla,
      p.url_pdf,
      p.notificado,
      p.fecha_registro,
      i.nombre_institucion
    FROM publicaciones_peruano p
    LEFT JOIN vw_instituciones_unicas i ON p.sector = i.sector
    WHERE 1=1
  `;
  
  const params = [];
  
  // Agregar filtros dinámicamente
  if (fecha_publicacion) {
    query += ' AND DATE(p.fecha_publicacion) = ?';
    params.push(fecha_publicacion);
  }
  
  // Usar búsqueda de múltiples palabras para tipo_dispositivo
  if (tipo_dispositivo) {
    query += buildMultiWordSearch('p.tipo_dispositivo', tipo_dispositivo, params);
  }
  
  // Usar búsqueda de múltiples palabras para sumilla
  if (sumilla) {
    query += buildMultiWordSearch('p.sumilla', sumilla, params);
  }
  
  // Usar búsqueda de múltiples palabras para nombre_institucion
  if (nombre_institucion) {
    query += buildMultiWordSearch('i.nombre_institucion', nombre_institucion, params);
  }
  
  if (sector) {
    query += ' AND p.sector = ?';
    params.push(sector);
  }
  
  // Agregar ordenamiento y paginación
  query += ' ORDER BY p.fecha_publicacion DESC, p.fecha_registro DESC';
  query += ' LIMIT ? OFFSET ?';
  params.push(parseInt(limit), parseInt(offset));
  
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
    
    // Formatear fechas para respuesta amigable
    const formattedResults = results.map(record => ({
      fecha_publicacion: formatDateOnly(record.fecha_publicacion),
      tipo_dispositivo: record.tipo_dispositivo,
      sumilla: record.sumilla,
      url_pdf: record.url_pdf,
      notificado: record.notificado,
      nombre_institucion: record.nombre_institucion
    }));
    
    res.json({
      success: true,
      total: results.length,
      limit: parseInt(limit),
      offset: parseInt(offset),
      publicaciones: formattedResults
    });
  });
}

// Función para obtener estadísticas de publicaciones
function obtenerEstadisticasPublicaciones(req, res) {
  const query = `
    SELECT 
      COUNT(*) as total_publicaciones,
      COUNT(DISTINCT p.sector) as total_sectores,
      COUNT(DISTINCT DATE(p.fecha_publicacion)) as total_fechas,
      MIN(p.fecha_publicacion) as fecha_mas_antigua,
      MAX(p.fecha_publicacion) as fecha_mas_reciente,
      COUNT(CASE WHEN p.notificado = 1 THEN 1 END) as publicaciones_notificadas
    FROM publicaciones_peruano p
  `;
  
  pool.query(query, (err, results) => {
    if (err) {
      console.log('❌ Error obteniendo estadísticas:', err.message);
      return res.status(500).json({
        error: 'Error de base de datos',
        message: err.message
      });
    }
    
    res.json({
      success: true,
      estadisticas: results[0]
    });
  });
}

// Función para obtener sectores disponibles
function obtenerSectoresDisponibles(req, res) {
  const query = `
    SELECT 
      p.sector,
      i.nombre_institucion,
      COUNT(*) as total_publicaciones
    FROM publicaciones_peruano p
    LEFT JOIN vw_instituciones_unicas i ON p.sector = i.sector
    WHERE p.sector IS NOT NULL
    GROUP BY p.sector, i.nombre_institucion
    ORDER BY total_publicaciones DESC
  `;
  
  pool.query(query, (err, results) => {
    if (err) {
      console.log('❌ Error obteniendo sectores:', err.message);
      return res.status(500).json({
        error: 'Error de base de datos',
        message: err.message
      });
    }
    
    res.json({
      success: true,
      total_sectores: results.length,
      sectores: results
    });
  });
}

module.exports = {
  initializePool,
  buscarPublicaciones,
  obtenerEstadisticasPublicaciones,
  obtenerSectoresDisponibles
};
