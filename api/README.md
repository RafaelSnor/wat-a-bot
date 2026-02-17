# API REST - Bot de WhatsApp Personal

Esta API proporciona endpoints REST para gestionar las funcionalidades del bot de WhatsApp, incluyendo scraping de El Peruano, notificaciones automáticas, y sistema de recordatorios.

## 🚀 Características

### 📰 Sistema de El Peruano
- Scraping automático de publicaciones del sector 2042
- Notificaciones programadas (8:00 AM, 1:00 PM, 5:00 PM, 11:30 PM)
- Sistema de suscripciones por WhatsApp
- Mapeo automático de instituciones
- Notificaciones resumen al administrador

### ⏰ Sistema de Recordatorios
- Programación de mensajes automáticos
- Gestión de recordatorios vencidos
- Integración con BullMQ y Redis

### 👥 Gestión de Usuarios
- Registro y autenticación de usuarios
- Gestión de pendientes
- Sistema de perfiles

## 🛠️ Requisitos

- Node.js v14 o superior
- MySQL (para base de datos)
- Redis (para colas de mensajes)
- PM2 (para gestión de procesos)

## 🔌 Configuración de Puertos

Este proyecto utiliza múltiples servicios en diferentes puertos:

| Servicio | Puerto por Defecto | Variable de Entorno | Descripción |
|----------|-------------------|---------------------|-------------|
| **API Express** | `3001` | `API_PORT` | API REST principal para scraping, notificaciones y recordatorios |
| **Bot HTTP** | `3002` | `BOT_HTTP_PORT` | Servidor HTTP del bot de WhatsApp |
| **FastAPI** | `8000` | `FASTAPI_BASE_URL` | API FastAPI para publicaciones y usuarios |
| **MySQL** | `3306` | `DB_PORT` | Base de datos MySQL |
| **Redis** | `6379` | `REDIS_PORT` | Servidor Redis para colas |

**Ejemplo de URLs:**
- API Express: `http://localhost:3001`
- FastAPI: `http://localhost:8000`
- Endpoint de scraping: `http://localhost:3001/scraping-elperuano`

## 📦 Instalación

1. Instala las dependencias:
```bash
npm install
```

2. Configura las variables de entorno en `.env`:
```env
# Base de datos MySQL
DB_HOST=localhost
DB_USER=tu_usuario
DB_PASSWORD=tu_password
DB_NAME=tu_base_datos
DB_PORT=3306

# Redis
REDIS_HOST=redis-bot
REDIS_PORT=6379

# Puertos de servicios
API_PORT=3001                    # Puerto de la API Express (default: 3001)
BOT_HTTP_PORT=3002               # Puerto HTTP del bot (default: 3002)
FASTAPI_BASE_URL=http://localhost:8000  # URL base de FastAPI (default: http://localhost:8000)

# GROQ API
GROQ_API_KEY=tu_api_key

# WhatsApp
WHATSAPP_SESSION_PATH=./auth_info_baileys
```

3. Configura la base de datos:
```sql
-- Tabla para publicaciones de El Peruano
CREATE TABLE publicaciones_peruano (
    id INT AUTO_INCREMENT PRIMARY KEY,
    fecha_publicacion DATE NOT NULL,
    tipo_dispositivo VARCHAR(100),
    sector INT,
    sumilla TEXT,
    url_pdf TEXT,
    notificado BOOLEAN DEFAULT FALSE,
    fecha_registro TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabla para usuarios suscritos a notificaciones
CREATE TABLE usuarios_notificaciones_elperuano (
    id INT AUTO_INCREMENT PRIMARY KEY,
    phone_number VARCHAR(20) UNIQUE NOT NULL,
    activo BOOLEAN DEFAULT TRUE,
    fecha_registro TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    ultima_actividad TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Tabla para instituciones
CREATE TABLE instituciones (
    op VARCHAR(20) PRIMARY KEY,
    nombre_institucion VARCHAR(255),
    sector INT
);

-- Vista para instituciones únicas
CREATE VIEW vw_instituciones_unicas AS
SELECT DISTINCT sector, nombre_institucion
FROM instituciones
WHERE sector IS NOT NULL;

-- Ejecutar mapeo inicial de instituciones
-- node components/mapear_instituciones.js 20251023
```

## 🏗️ Estructura del Proyecto

```
api/
├── index.js                          # Servidor principal Express
├── components/
│   ├── scraping_elperuano.js         # Scraping de publicaciones
│   ├── scrapingJobs.js               # Programación automática
│   ├── notificacionesSector.js       # Sistema de notificaciones
│   ├── mapear_instituciones.js       # Mapeo de instituciones
│   ├── jobs.js                       # Gestión de trabajos
│   ├── userRoutes.js                 # Rutas de usuarios
│   ├── pendings.js                   # Gestión de pendientes
│   └── publicacionesSearch.js        # Búsqueda de publicaciones
└── README.md                         # Este archivo
```

## 📡 Endpoints de la API

### 📰 Endpoints de El Peruano

#### Ejecutar Scraping Manualmente
```bash
# Scraping con fecha actual
curl -X POST http://localhost:3001/scraping-elperuano

# Scraping con fechas personalizadas
curl -X POST http://localhost:3001/scraping-elperuano \
  -H "Content-Type: application/json" \
  -d '{"fechaIni": "20251018", "fechaFin": "20251018"}'
```

#### Ejecutar Notificaciones Manualmente
```bash
# Procesar notificaciones del sector 2042
curl -X POST http://localhost:3001/notificaciones-sector-2042
```

#### Mapeo de Instituciones
```bash
# Ejecutar mapeo de instituciones para fecha específica
node components/mapear_instituciones.js 20251023

# Ejecutar mapeo para fecha actual
node components/mapear_instituciones.js $(date +%Y%m%d)
```

#### Gestión de Suscripciones
```bash
# Suscribir usuario a notificaciones
curl -X POST http://localhost:3001/suscribir-elperuano \
  -H "Content-Type: application/json" \
  -d '{"phoneNumber": "51991893321@s.whatsapp.net"}'

# Desuscribir usuario de notificaciones
curl -X POST http://localhost:3001/desuscribir-elperuano \
  -H "Content-Type: application/json" \
  -d '{"phoneNumber": "51991893321@s.whatsapp.net"}'

# Ver usuarios suscritos
curl http://localhost:3001/usuarios-suscritos-elperuano
```

#### Búsqueda de Publicaciones
```bash
# Buscar todas las publicaciones (con paginación)
curl "http://localhost:3001/buscar-publicaciones?limit=10&offset=0"

# Buscar por fecha específica
curl "http://localhost:3001/buscar-publicaciones?fecha_publicacion=2025-01-15"

# Buscar por tipo de dispositivo (una palabra)
curl "http://localhost:3001/buscar-publicaciones?tipo_dispositivo=Resolucion"

# Buscar por tipo de dispositivo (múltiples palabras) - Codificación URL
curl "http://localhost:3001/buscar-publicaciones?tipo_dispositivo=Resolucion%20Ministerial"

# Buscar por tipo de dispositivo (múltiples palabras) - Con curl -G
curl -G "http://localhost:3001/buscar-publicaciones" --data-urlencode "tipo_dispositivo=Resolucion Ministerial"

# Buscar por texto en sumilla (una palabra)
curl "http://localhost:3001/buscar-publicaciones?sumilla=ministerio"

# Buscar por texto en sumilla (múltiples palabras) - Codificación URL
curl "http://localhost:3001/buscar-publicaciones?sumilla=aprobacion%20directiva%20sector"

# Buscar por texto en sumilla (múltiples palabras) - Con curl -G
curl -G "http://localhost:3001/buscar-publicaciones" --data-urlencode "sumilla=aprobacion directiva sector"

# Buscar por nombre de institución (una palabra)
curl "http://localhost:3001/buscar-publicaciones?nombre_institucion=MINISTERIO"

# Buscar por nombre de institución (múltiples palabras) - Codificación URL
curl "http://localhost:3001/buscar-publicaciones?nombre_institucion=MINISTERIO%20JUSTICIA%20DERECHOS"

# Buscar por nombre de institución (múltiples palabras) - Con curl -G
curl -G "http://localhost:3001/buscar-publicaciones" --data-urlencode "nombre_institucion=MINISTERIO JUSTICIA DERECHOS"

# Buscar por sector específico
curl "http://localhost:3001/buscar-publicaciones?sector=2042"

# Combinar múltiples filtros
curl "http://localhost:3001/buscar-publicaciones?fecha_publicacion=2025-01-15&tipo_dispositivo=Resolución&sector=2042"

# Obtener estadísticas de publicaciones
curl http://localhost:3001/estadisticas-publicaciones

# Obtener sectores disponibles
curl http://localhost:3001/sectores-disponibles
```

#### Parámetros de Búsqueda de Publicaciones

| Parámetro | Tipo | Descripción | Ejemplo |
|-----------|------|-------------|---------|
| `fecha_publicacion` | string | Filtrar por fecha específica (YYYY-MM-DD) | `2025-01-15` |
| `tipo_dispositivo` | string | Buscar por tipo de dispositivo (soporta múltiples palabras) | `Resolución Ministerial` |
| `sumilla` | string | Buscar texto en la sumilla (soporta múltiples palabras) | `aprobación directiva sector` |
| `nombre_institucion` | string | Buscar por nombre de institución (soporta múltiples palabras) | `MINISTERIO JUSTICIA DERECHOS` |
| `sector` | integer | Filtrar por sector específico | `2042` |
| `limit` | integer | Número máximo de resultados (default: 50) | `10` |
| `offset` | integer | Número de resultados a omitir para paginación (default: 0) | `20` |

#### 🔍 Búsqueda de Múltiples Palabras

Los parámetros `tipo_dispositivo`, `sumilla` y `nombre_institucion` soportan búsqueda de múltiples palabras:

- **Una palabra**: Busca cualquier registro que contenga esa palabra
- **Múltiples palabras**: Busca registros que contengan **TODAS** las palabras especificadas

**Ejemplos:**
- `tipo_dispositivo=Resolucion` → Encuentra "Resolución Ministerial", "Resolución Directoral", etc.
- `tipo_dispositivo=Resolucion Ministerial` → Solo encuentra registros que contengan AMBAS palabras
- `sumilla=aprobacion directiva` → Solo encuentra sumillas que contengan "aprobación" Y "directiva"

#### 🌐 Codificación de URLs para Múltiples Palabras

Cuando uses múltiples palabras en las URLs, necesitas codificar los espacios:

**Opción 1: Codificación URL (%20 para espacios)**
```bash
curl "http://localhost:3001/buscar-publicaciones?nombre_institucion=MINISTERIO%20JUSTICIA%20DERECHOS"
```

**Opción 2: curl con --data-urlencode (recomendado para scripts)**
```bash
curl -G "http://localhost:3001/buscar-publicaciones" --data-urlencode "nombre_institucion=MINISTERIO JUSTICIA DERECHOS"
```

#### Respuesta de Búsqueda de Publicaciones

```json
{
  "success": true,
  "total": 25,
  "limit": 10,
  "offset": 0,
  "publicaciones": [
    {
      "fecha_publicacion": "2025-01-15",
      "tipo_dispositivo": "Resolución Ministerial",
      "sumilla": "Aprobación de directiva para el sector judicial...",
      "url_pdf": "https://busquedas.elperuano.pe/...",
      "notificado": false,
      "nombre_institucion": "MINISTERIO DE JUSTICIA Y DERECHOS HUMANOS"
    }
  ]
}
```

#### Endpoints Adicionales de Publicaciones

##### Estadísticas de Publicaciones
```bash
curl http://localhost:3001/estadisticas-publicaciones
```

**Respuesta:**
```json
{
  "success": true,
  "estadisticas": {
    "total_publicaciones": 1250,
    "total_sectores": 45,
    "total_fechas": 30,
    "fecha_mas_antigua": "2024-12-01",
    "fecha_mas_reciente": "2025-01-15",
    "publicaciones_notificadas": 850
  }
}
```

##### Sectores Disponibles
```bash
curl http://localhost:3001/sectores-disponibles
```

**Respuesta:**
```json
{
  "success": true,
  "total_sectores": 45,
  "sectores": [
    {
      "sector": 2042,
      "nombre_institucion": "MINISTERIO DE JUSTICIA Y DERECHOS HUMANOS",
      "total_publicaciones": 125
    },
    {
      "sector": 2041,
      "nombre_institucion": "MINISTERIO DE EDUCACIÓN",
      "total_publicaciones": 98
    }
  ]
}
```

### ⏰ Endpoints de Recordatorios

#### Gestión de Recordatorios
```bash
# Agregar recordatorio
curl -X POST http://localhost:3001/agregar-recordatorio \
  -H "Content-Type: application/json" \
  -d '{
    "numero": "51991893321@s.whatsapp.net",
    "mensaje": "Recordatorio de prueba",
    "fecha_programada": "2025-10-20 10:00:00"
  }'

# Ver recordatorios pendientes
curl http://localhost:3001/recordatorios-pendientes

# Marcar recordatorio como enviado
curl -X PUT http://localhost:3001/marcar-enviado/1

# Limpiar recordatorios vencidos
curl -X POST http://localhost:3001/limpiar-recordatorios-vencidos
```

### 👥 Endpoints de Usuarios

#### Gestión de Usuarios
```bash
# Registrar usuario
curl -X POST http://localhost:3001/registro-usuario \
  -H "Content-Type: application/json" \
  -d '{
    "nombre": "Juan Pérez",
    "email": "juan@ejemplo.com",
    "telefono": "51991893321"
  }'

# Obtener perfil de usuario
curl http://localhost:3001/perfil-usuario/51991893321

# Actualizar perfil
curl -X PUT http://localhost:3001/perfil-usuario/51991893321 \
  -H "Content-Type: application/json" \
  -d '{"nombre": "Juan Carlos Pérez"}'
```

#### Gestión de Pendientes
```bash
# Agregar pendiente
curl -X POST http://localhost:3001/agregar-pendiente \
  -H "Content-Type: application/json" \
  -d '{
    "telefono_usuario": "51991893321",
    "titulo": "Reunión importante",
    "descripcion": "Preparar presentación",
    "fecha_limite": "2025-10-25"
  }'

# Ver pendientes de usuario
curl http://localhost:3001/pendientes-usuario/51991893321

# Marcar pendiente como completado
curl -X PUT http://localhost:3001/completar-pendiente/1
```

### 📋 Endpoints de Recordatorios Detallados

#### Crear Recordatorio
```bash
curl -X POST http://localhost:3001/agregar-recordatorio \
  -H "Content-Type: application/json" \
  -d '{
    "titulo": "Reunión con cliente",
    "descripcion": "Reunión para discutir el proyecto",
    "fecha": "2024-01-15T10:00:00",
    "tipo": "Reuniones legales",
    "prioridad": "alta",
    "telefono_usuario": "51991893321"
  }'
```

#### Leer Recordatorios con Filtros
```bash
# Todos los recordatorios
curl "http://localhost:3001/leer-recordatorios?telefono_usuario=51991893321"

# Recordatorios de hoy
curl "http://localhost:3001/leer-recordatorios?telefono_usuario=51991893321&filtro=hoy"

# Recordatorios de la semana
curl "http://localhost:3001/leer-recordatorios?telefono_usuario=51991893321&filtro=semana"

# Recordatorios del mes
curl "http://localhost:3001/leer-recordatorios?telefono_usuario=51991893321&filtro=mes"
```

#### Editar Recordatorio
```bash
curl -X PUT http://localhost:3001/editar-recordatorio/123 \
  -H "Content-Type: application/json" \
  -d '{
    "titulo": "Reunión actualizada",
    "descripcion": "Reunión para discutir el proyecto - actualizada",
    "fecha": "2024-01-15T11:00:00",
    "tipo": "Reuniones legales",
    "prioridad": "media",
    "telefono_usuario": "51991893321"
  }'
```

#### Deshabilitar Recordatorio
```bash
curl -X DELETE "http://localhost:3001/eliminar-recordatorio/123?telefono_usuario=51991893321"
```

#### Obtener Pendientes del Día Siguiente
```bash
curl "http://localhost:3001/pendientes?telefono_usuario=51991893321"
```

#### Obtener Recordatorios en Redis
```bash
curl http://localhost:3001/recordatorios-redis
```

## 🔄 Flujo de Trabajo Automático

### Scraping Programado
El sistema ejecuta automáticamente el siguiente flujo 4 veces al día:

1. **🏢 Mapeo de instituciones** para el día actual (primero)
2. **🔄 Scraping de El Peruano** (puede demorar varios minutos)
3. **🔔 Notificaciones del sector 2042** a usuarios suscritos
4. **📤 Notificación resumen** al administrador (51991893321)

### Mapeo de Instituciones
El mapeo de instituciones se ejecuta automáticamente **antes** de cada scraping para:
- Obtener nombres de instituciones desde GraphQL
- Scrapear páginas HTML de El Peruano
- Actualizar la tabla `instituciones` con nombres reales
- Asegurar que las notificaciones tengan nombres de instituciones disponibles

### Horarios de Ejecución
- **8:00 AM** - Primera ejecución del día
- **1:00 PM** - Segunda ejecución
- **5:00 PM** - Tercera ejecución
- **11:55 PM** - Última ejecución del día

## 📊 Tipos de Notificaciones

### Para Usuarios Suscritos
```
📢 *Nuevas publicaciones de MINISTERIO DE JUSTICIA Y DERECHOS HUMANOS - 14:30*

📄 *Resolución Ministerial*
🏢 *Institución:* MINISTERIO DE JUSTICIA Y DERECHOS HUMANOS
Aprobación de directiva para el sector judicial...
📅 23/10/2025
🔗 [Ver PDF](https://busquedas.elperuano.pe/...)
```

### Para Administrador
```
📊 *RESUMEN DE SCRAPING EL PERUANO*

🕐 *Fecha:* 23 de octubre de 2025, 08:15
📄 *Documentos del día:* 12
✅ *Estado:* Completado exitosamente

📋 *Documentos encontrados hoy:*
1. *Resolución Ministerial*
   📅 23/10/2025
   🏢 Sector: 2042
   📝 Aprobación de directiva...

... y 7 documentos más del día

🔔 *Notificaciones:* Enviadas a usuarios suscritos
📊 *Próxima ejecución:* Según horarios programados
```

## 🛠️ Gestión de Procesos

### PM2 Commands
```bash
# Iniciar API
pm2 start api/index.js --name api-sofia

# Ver estado
pm2 status

# Ver logs
pm2 logs api-sofia

# Reiniciar
pm2 restart api-sofia

# Detener
pm2 stop api-sofia
```

### Variables de Entorno Requeridas
```env
# Base de datos
DB_HOST=localhost
DB_USER=usuario
DB_PASSWORD=password
DB_NAME=base_datos
DB_PORT=3306

# Redis
REDIS_HOST=redis-bot
REDIS_PORT=6379

# GROQ API
GROQ_API_KEY=tu_api_key_groq
```

## 🔧 Configuración Avanzada

### Modificar Horarios de Scraping
Edita `components/scrapingJobs.js`:
```javascript
const schedules = [
    { hour: 8, minute: 0, name: '8:00 AM' },
    { hour: 13, minute: 0, name: '1:00 PM' },
    { hour: 17, minute: 0, name: '5:00 PM' },
    { hour: 23, minute: 55, name: '11:55 PM' }
];
```

### Configurar Notificaciones
- **Administrador**: Número hardcodeado en `scrapingJobs.js` (línea 32)
- **Usuarios**: Se suscriben enviando "NOTIFICAR EL PERUANO" por WhatsApp

## 🐛 Solución de Problemas

### Error de Conexión a Base de Datos
```bash
# Verificar conexión MySQL
mysql -h localhost -u usuario -p base_datos
```

### Error de Conexión a Redis
```bash
# Verificar Redis
redis-cli ping
```

### Logs de Debug
```bash
# Ver logs detallados
pm2 logs api-sofia --lines 100
```

## 📝 Notas de Desarrollo

- El sistema usa BullMQ para gestión de colas
- Redis se usa para caché y colas de mensajes
- MySQL almacena todas las publicaciones y suscripciones
- Las notificaciones se envían a través de la cola `outgoing-messages`

## 🤝 Contribuir

1. Fork el repositorio
2. Crea una rama para tu feature
3. Commit tus cambios
4. Push a la rama
5. Abre un Pull Request

## 📋 Códigos de Estado

- **200**: Éxito
- **201**: Creado exitosamente
- **400**: Error de validación (datos incompletos o inválidos)
- **404**: Recurso no encontrado
- **409**: Conflicto (recurso ya existe)
- **500**: Error interno del servidor

## 🔧 Características del Sistema

- **Sin contraseñas**: Sistema de autenticación basado en teléfono
- **Soft Delete**: Los recordatorios se deshabilitan, no se eliminan
- **Auto-limpieza**: Jobs programados deshabilitan recordatorios vencidos
- **Redis**: Sistema de colas para envío automático de recordatorios
- **Validación**: Validación completa de datos de entrada
- **Manejo de errores**: Respuestas de error detalladas y consistentes

## 📝 Notas Importantes

1. **Recordatorios vencidos**: Se deshabilitan automáticamente cada 5 minutos
2. **Soft Delete**: Los recordatorios "eliminados" se marcan como `disabled = 1`
3. **Estados**: `pendiente`, `enviado`, `vencido`, `cancelado`
4. **Prioridades**: `alta`, `media`, `baja`
5. **Filtros**: Los recordatorios deshabilitados no aparecen en las consultas normales

## 📄 Licencia

Este proyecto está bajo la Licencia MIT.
