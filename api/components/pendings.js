const express = require('express');
const router = express.Router();

// Pool de conexiones MySQL (se pasará desde el archivo principal)
let pool;

// Función utilitaria para formatear fechas de manera amigable
function formatDateForUser(dateString) {
  if (!dateString) return null;
  
  const date = new Date(dateString);
  
  // Verificar si la fecha es válida
  if (isNaN(date.getTime())) return dateString;
  
  // Formatear en español con zona horaria local
  const options = {
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    timeZone: 'America/Lima', // Zona horaria de Perú
    hour12: false
  };
  
  return date.toLocaleString('es-PE', options);
}

// Función para inicializar el pool de conexiones
function initializePool(dbPool) {
  pool = dbPool;
}

// Endpoint para obtener recordatorios pendientes del día siguiente
router.get('/pendientes', (req, res) => {
  const { telefono_usuario } = req.query;
  
  // Validar que se proporcione el teléfono del usuario
  if (!telefono_usuario) {
    return res.status(400).json({
      error: 'Teléfono requerido',
      message: 'Se requiere el parámetro telefono_usuario'
    });
  }
  
  // Calcular fecha de mañana
  const mañana = new Date();
  mañana.setDate(mañana.getDate() + 1);
  const fechaMañana = mañana.toISOString().split('T')[0];
  
  // Consulta para obtener recordatorios pendientes de mañana
  const query = `
    SELECT * FROM recordatorios 
    WHERE telefono_usuario = ? 
    AND DATE(fecha) = ? 
    AND disabled = 0 
    AND (estado = 'pendiente' OR estado IS NULL) 
    AND enviado = 0
    ORDER BY fecha ASC, prioridad DESC
  `;
  
  pool.query(query, [telefono_usuario, fechaMañana], (err, results) => {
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
      fecha: fechaMañana,
      total: results.length,
      recordatorios: optimizedData
    });
  });
});

module.exports = {
  router,
  initializePool
};
