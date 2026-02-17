const express = require('express');
const mysql = require('mysql2');
const router = express.Router();

// Pool de conexiones MySQL (se pasará desde el archivo principal)
let pool;

// Función para inicializar el pool de conexiones
function initializePool(dbPool) {
  pool = dbPool;
}


// Endpoint para registro de usuarios
router.post('/registro-usuario', async (req, res) => {
  const { nombre, email, telefono } = req.body;

  // Validar que se proporcionen los datos básicos necesarios
  if (!nombre || !email || !telefono) {
    return res.status(400).json({
      error: 'Datos incompletos',
      message: 'Se requieren nombre, email y telefono'
    });
  }

  // Validar formato de email
  const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
  if (!emailRegex.test(email)) {
    return res.status(400).json({
      error: 'Email inválido',
      message: 'El formato del email no es válido'
    });
  }

  // Validar formato de teléfono (debe contener solo números y tener al menos 10 dígitos)
  const phoneRegex = /^\d{10,15}$/;
  if (!phoneRegex.test(telefono)) {
    return res.status(400).json({
      error: 'Teléfono inválido',
      message: 'El teléfono debe contener solo números y tener entre 10 y 15 dígitos'
    });
  }

  try {
    // Verificar si el usuario ya existe (por email o teléfono)
    const [existingUsers] = await pool.promise().query(
      'SELECT id FROM usuarios WHERE email = ? OR telefono = ?',
      [email, telefono]
    );

    if (existingUsers.length > 0) {
      return res.status(409).json({
        error: 'Usuario ya existe',
        message: 'Ya existe un usuario con este email o teléfono'
      });
    }

    // Insertar el nuevo usuario
    const [insertResult] = await pool.promise().query(
      'INSERT INTO usuarios (nombre, email, telefono, created_at) VALUES (?, ?, ?, NOW())',
      [nombre, email, telefono]
    );

    // Obtener los datos del usuario recién creado (sin la contraseña)
    const [newUser] = await pool.promise().query(
      'SELECT id, nombre, email, telefono, created_at FROM usuarios WHERE id = ?',
      [insertResult.insertId]
    );

    // Optimizar respuesta para IA - solo campos esenciales
    const optimizedUser = {
      id: newUser[0].id,
      nombre: newUser[0].nombre,
      email: newUser[0].email,
      telefono: newUser[0].telefono
    };
    
    res.status(201).json({
      user: optimizedUser
    });

  } catch (error) {
    console.error('Error en registro de usuario:', error);
    res.status(500).json({
      error: 'Error de base de datos',
      message: error.message
    });
  }
});


// Endpoint para obtener perfil de usuario por ID
router.get('/perfil-usuario/:id', async (req, res) => {
  const { id } = req.params;

  try {
    const [users] = await pool.promise().query(
      'SELECT id, nombre, email, telefono, created_at FROM usuarios WHERE id = ?',
      [id]
    );

    if (users.length === 0) {
      return res.status(404).json({
        error: 'Usuario no encontrado',
        message: 'No se encontró un usuario con ese ID'
      });
    }

    // Optimizar respuesta para IA - solo campos esenciales
    const optimizedUser = {
      id: users[0].id,
      nombre: users[0].nombre,
      email: users[0].email,
      telefono: users[0].telefono
    };
    
    res.json({
      user: optimizedUser
    });

  } catch (error) {
    console.error('Error obteniendo perfil de usuario:', error);
    res.status(500).json({
      error: 'Error de base de datos',
      message: error.message
    });
  }
});

// Endpoint para obtener perfil de usuario por teléfono
router.get('/perfil-usuario-telefono/:telefono', async (req, res) => {
  const { telefono } = req.params;

  try {
    const [users] = await pool.promise().query(
      'SELECT id, nombre, email, telefono, created_at FROM usuarios WHERE telefono = ?',
      [telefono]
    );

    if (users.length === 0) {
      return res.status(404).json({
        error: 'Usuario no encontrado',
        message: 'No se encontró un usuario con ese teléfono'
      });
    }

    // Optimizar respuesta para IA - solo campos esenciales
    const optimizedUser = {
      id: users[0].id,
      nombre: users[0].nombre,
      email: users[0].email,
      telefono: users[0].telefono
    };
    
    res.json({
      user: optimizedUser
    });

  } catch (error) {
    console.error('Error obteniendo perfil de usuario por teléfono:', error);
    res.status(500).json({
      error: 'Error de base de datos',
      message: error.message
    });
  }
});

// Endpoint para actualizar perfil de usuario
router.put('/actualizar-perfil/:id', async (req, res) => {
  const { id } = req.params;
  const { nombre, email, telefono } = req.body;

  try {
    // Obtener el usuario actual
    const [users] = await pool.promise().query(
      'SELECT id, nombre, email, telefono FROM usuarios WHERE id = ?',
      [id]
    );

    if (users.length === 0) {
      return res.status(404).json({
        error: 'Usuario no encontrado',
        message: 'No se encontró un usuario con ese ID'
      });
    }

    const user = users[0];
    const updateData = {};
    const updateFields = [];

    // Validar email si se proporciona
    if (email && email !== user.email) {
      const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
      if (!emailRegex.test(email)) {
        return res.status(400).json({
          error: 'Email inválido',
          message: 'El formato del email no es válido'
        });
      }

      // Verificar que el email no esté en uso por otro usuario
      const [existingEmail] = await pool.promise().query(
        'SELECT id FROM usuarios WHERE email = ? AND id != ?',
        [email, id]
      );

      if (existingEmail.length > 0) {
        return res.status(409).json({
          error: 'Email en uso',
          message: 'Ya existe otro usuario con este email'
        });
      }

      updateData.email = email;
      updateFields.push('email = ?');
    }

    // Validar teléfono si se proporciona
    if (telefono && telefono !== user.telefono) {
      const phoneRegex = /^\d{10,15}$/;
      if (!phoneRegex.test(telefono)) {
        return res.status(400).json({
          error: 'Teléfono inválido',
          message: 'El teléfono debe contener solo números y tener entre 10 y 15 dígitos'
        });
      }

      // Verificar que el teléfono no esté en uso por otro usuario
      const [existingPhone] = await pool.promise().query(
        'SELECT id FROM usuarios WHERE telefono = ? AND id != ?',
        [telefono, id]
      );

      if (existingPhone.length > 0) {
        return res.status(409).json({
          error: 'Teléfono en uso',
          message: 'Ya existe otro usuario con este teléfono'
        });
      }

      updateData.telefono = telefono;
      updateFields.push('telefono = ?');
    }

    // Validar nombre si se proporciona
    if (nombre && nombre !== user.nombre) {
      updateData.nombre = nombre;
      updateFields.push('nombre = ?');
    }


    // Si no hay campos para actualizar
    if (updateFields.length === 0) {
      return res.status(400).json({
        error: 'Sin cambios',
        message: 'No se proporcionaron campos para actualizar'
      });
    }

    // Construir la consulta UPDATE
    const values = Object.values(updateData);
    values.push(id);

    const updateQuery = `UPDATE usuarios SET ${updateFields.join(', ')} WHERE id = ?`;

    await pool.promise().query(updateQuery, values);

    // Obtener los datos actualizados del usuario
    const [updatedUsers] = await pool.promise().query(
      'SELECT id, nombre, email, telefono, created_at FROM usuarios WHERE id = ?',
      [id]
    );

    // Optimizar respuesta para IA - solo campos esenciales
    const optimizedUser = {
      id: updatedUsers[0].id,
      nombre: updatedUsers[0].nombre,
      email: updatedUsers[0].email,
      telefono: updatedUsers[0].telefono
    };
    
    res.json({
      user: optimizedUser
    });

  } catch (error) {
    console.error('Error actualizando perfil de usuario:', error);
    res.status(500).json({
      error: 'Error de base de datos',
      message: error.message
    });
  }
});

// Función para crear tabla de usuarios si no existe
function crearTablaUsuarios() {
  const createTableQuery = `
    CREATE TABLE IF NOT EXISTS usuarios (
      id INT AUTO_INCREMENT PRIMARY KEY,
      nombre VARCHAR(255) NOT NULL,
      email VARCHAR(255) UNIQUE NOT NULL,
      telefono VARCHAR(20) UNIQUE NOT NULL,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
      resumen_activo TINYINT(1) DEFAULT 0,
      hora_resumen TIME NULL
    )
  `;
  
  pool.query(createTableQuery, (err, results) => {
    if (err) {
      console.error('❌ Error creando tabla usuarios:', err);
    } else {
      console.log('✅ Tabla usuarios verificada/creada');
    }
  });
}

module.exports = {
  router,
  initializePool,
  crearTablaUsuarios
};