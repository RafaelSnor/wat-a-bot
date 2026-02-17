require('dotenv').config({ path: '../.env' });
const Redis = require('ioredis');

const redis = new Redis({
    host: process.env.REDIS_HOST,
    port: Number(process.env.REDIS_PORT),
    password: process.env.REDIS_PASSWORD || undefined,
});

async function monitor() {
    console.log('👀 Monitoreando stream:incoming por nuevos mensajes...');
    console.log('Envía una imagen a tu bot de WhatsApp para probar.');

    // Comenzar a leer desde el final ($)
    let lastId = '$';

    while (true) {
        try {
            // Bloquear hasta que llegue un mensaje
            const results = await redis.xread('BLOCK', 0, 'STREAMS', 'stream:incoming', lastId);

            if (results) {
                const [streamKey, messages] = results[0];

                for (const [id, fields] of messages) {
                    lastId = id;

                    // Convertir array plano a objeto
                    const data = {};
                    for (let i = 0; i < fields.length; i += 2) {
                        data[fields[i]] = fields[i + 1];
                    }

                    console.log(`\n📥 Nuevo Mensaje [${id}]`);
                    console.log(`   👤 De: ${data.user_id}`);
                    console.log(`   📝 Tipo: ${data.type}`);

                    if (data.type === 'image') {
                        const mediaLength = data.media ? data.media.length : 0;
                        console.log(`   📸 IMAGEN RECIBIDA`);
                        console.log(`   📏 Tamaño Base64: ${mediaLength} caracteres`);
                        console.log(`   ✅ Validación: ${mediaLength > 0 ? 'OK' : 'VACÍO'}`);
                    } else {
                        console.log(`   💬 Contenido: ${data.content}`);
                    }
                }
            }
        } catch (err) {
            console.error('❌ Error leyendo stream:', err.message);
            await new Promise(r => setTimeout(r, 2000));
        }
    }
}

monitor();
