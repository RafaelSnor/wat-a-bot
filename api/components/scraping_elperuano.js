require('dotenv').config({ path: '../../.env' });
const axios = require('axios');
const mysql = require('mysql2/promise');

const url = "https://busquedas.elperuano.pe/api/graphql";

const headers = {
    "Content-Type": "application/json",
    "Origin": "https://busquedas.elperuano.pe",
    "Referer": "https://busquedas.elperuano.pe/",
};

const query = `
query Generic($fechaIni: String, $fechaFin: String, $tipoPublicacion: String, $ci: String, $start: Int) {
  results: getGenericPublication(
    fechaIni: $fechaIni
    fechaFin: $fechaFin
    tipoPublicacion: $tipoPublicacion
    ci: $ci
    start: $start
  ) {
    totalHits
    start
    hasNext
    paginatedBy
    hits {
      fechaPublicacion
      tipoDispositivo
      sector
      sumilla
      urlPDF
    }
  }
}
`;

// Configuración de la base de datos MySQL
const pool = mysql.createPool({
    user: process.env.DB_USER,
    host: process.env.DB_HOST,
    database: process.env.DB_NAME, // Usar directamente el nombre de la base de datos
    password: process.env.DB_PASSWORD,
    port: process.env.DB_PORT,
    waitForConnections: true,
    connectionLimit: 10,
    queueLimit: 0
});

// Función para obtener fecha actual en formato YYYYMMDD
function getCurrentDateString() {
    const now = new Date();
    const year = now.getFullYear();
    const month = String(now.getMonth() + 1).padStart(2, '0');
    const day = String(now.getDate()).padStart(2, '0');
    return `${year}${month}${day}`;
}

// Función para obtener fecha de días anteriores
function getDateString(daysAgo = 0) {
    const date = new Date();
    date.setDate(date.getDate() - daysAgo);
    const year = date.getFullYear();
    const month = String(date.getMonth() + 1).padStart(2, '0');
    const day = String(date.getDate()).padStart(2, '0');
    return `${year}${month}${day}`;
}

async function scrapeElPeruano(fechaIni = null, fechaFin = null, tipoPublicacion = "NL", ci = "ONLY") {
    // Usar fecha actual si no se especifica
    const currentDate = getCurrentDateString();
    fechaIni = fechaIni || currentDate;
    fechaFin = fechaFin || currentDate;
    const allResults = [];
    let start = 0;
    let hasNext = true;

    console.log(`🔍 Iniciando scraping de El Peruano...`);
    console.log(`📅 Fecha inicio: ${fechaIni}`);
    console.log(`📅 Fecha fin: ${fechaFin}`);
    console.log(`📄 Tipo publicación: ${tipoPublicacion}`);
    console.log(`🔍 CI: ${ci}\n`);

    while (hasNext) {
        const variables = {
            fechaIni,
            fechaFin,
            tipoPublicacion,
            ci,
            start
        };

        const payload = {
            operationName: "Generic",
            query,
            variables
        };

        try {
            console.log(`📥 Solicitando página desde ${start}...`);
            
            const response = await axios.post(url, payload, { headers });
            const data = response.data;

            if (!data.data || !data.data.results) {
                console.error('❌ Error en la respuesta de la API:', data);
                break;
            }

            const results = data.data.results;
            const hits = results.hits;
            
            allResults.push(...hits);
            hasNext = results.hasNext;

            console.log(`✅ Página desde ${results.start} → ${hits.length} resultados`);

            if (hasNext) {
                start = results.start + results.paginatedBy;
                // Esperar tiempo aleatorio entre 5 y 8 segundos entre requests
                const randomDelay = Math.floor(Math.random() * (8000 - 5000 + 1)) + 5000;
                console.log(`⏳ Esperando ${randomDelay/1000} segundos antes del siguiente request...`);
                await new Promise(resolve => setTimeout(resolve, randomDelay));
            }

        } catch (error) {
            console.error('❌ Error en la petición:', error.message);
            if (error.response) {
                console.error('📄 Status:', error.response.status);
                console.error('📄 Data:', error.response.data);
            }
            
            // Si es un error 404, continuar con el siguiente intento después de un delay
            if (error.response && error.response.status === 404) {
                console.log('⚠️ URL no encontrada (404), esperando antes del siguiente intento...');
                await new Promise(resolve => setTimeout(resolve, 5000));
                continue;
            }
            
            // Para otros errores, salir del bucle
            break;
        }
    }

    // Mostrar resumen
    console.log(`\n📊 Total encontrados: ${allResults.length}\n`);

    // Guardar en base de datos
    let savedCount = 0;
    let skippedCount = 0;
    
    try {
        console.log('💾 Guardando en base de datos...');
        
        for (const item of allResults) {
            try {
                // Verificar si ya existe (por URL PDF)
                const checkQuery = 'SELECT id FROM publicaciones_peruano WHERE url_pdf = ?';
                const [checkResult] = await pool.execute(checkQuery, [item.urlPDF]);
                
                if (checkResult.length > 0) {
                    // Actualizar registro existente
                    const updateQuery = `
                        UPDATE publicaciones_peruano 
                        SET fecha_publicacion = ?, tipo_dispositivo = ?, sector = ?, sumilla = ?, fecha_registro = CURRENT_TIMESTAMP
                        WHERE url_pdf = ?
                    `;
                    
                    await pool.execute(updateQuery, [
                        item.fechaPublicacion,
                        item.tipoDispositivo,
                        item.sector || null,
                        item.sumilla,
                        item.urlPDF
                    ]);
                    
                    console.log(`🔄 Actualizado: ${item.tipoDispositivo} - ${item.sumilla.substring(0, 50)}...`);
                    savedCount++;
                } else {
                    // Insertar nuevo registro
                    const insertQuery = `
                        INSERT INTO publicaciones_peruano (fecha_publicacion, tipo_dispositivo, sector, sumilla, url_pdf)
                        VALUES (?, ?, ?, ?, ?)
                    `;
                    
                    await pool.execute(insertQuery, [
                        item.fechaPublicacion,
                        item.tipoDispositivo,
                        item.sector || null,
                        item.sumilla,
                        item.urlPDF
                    ]);
                    
                    console.log(`➕ Nuevo: ${item.tipoDispositivo} - ${item.sumilla.substring(0, 50)}...`);
                    savedCount++;
                }
                
            } catch (dbError) {
                console.error(`❌ Error guardando item:`, dbError.message);
            }
        }
        
        console.log(`✅ Procesados: ${savedCount} registros (nuevos y actualizados)`);
        
    } catch (error) {
        console.error('❌ Error conectando a la base de datos:', error.message);
    }

    // Vista resumida
    console.log('\n📋 Vista resumida:');
    allResults.forEach((item, index) => {
        console.log(`${String(index + 1).padStart(2, '0')}. [${item.fechaPublicacion}] ${item.tipoDispositivo}`);
        if (item.sector) console.log(`    Sector: ${item.sector}`);
        console.log(`    ${item.sumilla}`);
        console.log(`    PDF: ${item.urlPDF}\n`);
    });

    return allResults;
}

// Función para ejecutar el scraping con parámetros personalizados
async function runScraping(options = {}) {
    const {
        fechaIni = null, // Usar fecha actual por defecto
        fechaFin = null, // Usar fecha actual por defecto
        tipoPublicacion = "NL",
        ci = "ONLY"
    } = options;

    try {
        const results = await scrapeElPeruano(fechaIni, fechaFin, tipoPublicacion, ci);
        return {
            success: true,
            totalResults: results.length,
            data: results
        };
    } catch (error) {
        console.error('❌ Error en el scraping:', error.message);
        return {
            success: false,
            error: error.message,
            data: []
        };
    }
}

// Función para cerrar la conexión a la base de datos
async function closeDatabase() {
    try {
        await pool.end();
        console.log('🔌 Conexión a la base de datos cerrada');
    } catch (error) {
        console.error('❌ Error cerrando conexión:', error.message);
    }
}

// Si se ejecuta directamente
if (require.main === module) {
    runScraping()
        .then(result => {
            if (result.success) {
                console.log(`\n✅ Scraping completado exitosamente. Total: ${result.totalResults} documentos`);
            } else {
                console.log(`\n❌ Scraping falló: ${result.error}`);
            }
            return closeDatabase();
        })
        .then(() => {
            process.exit(0);
        })
        .catch(error => {
            console.error('❌ Error inesperado:', error);
            closeDatabase().then(() => process.exit(1));
        });
}

module.exports = {
    scrapeElPeruano,
    runScraping,
    closeDatabase,
    getCurrentDateString,
    getDateString
};
