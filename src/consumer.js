const { redis } = require('./redis')

// Crear una conexión duplicada EXCLUSIVA para el consumidor bloqueante
// Esto evita que 'BLOCK 0' congele la conexión principal usada para XADD
const consumerRedis = redis.duplicate();

async function consumeOutgoing(sock) {
    while (true) {
        const response = await consumerRedis.xreadgroup(
            'GROUP',
            'bot-group',
            'bot-1',
            'BLOCK',
            0,
            'COUNT',
            1,
            'STREAMS',
            'stream:outgoing',
            '>'
        )

        if (!response) continue

        const message = response[0][1][0]
        const id = message[0]
        const fields = message[1]

        const data = {}
        for (let i = 0; i < fields.length; i += 2) {
            data[fields[i]] = fields[i + 1]
        }

        console.log('📤 Enviando mensaje desde Redis:', {
            id,
            to: data.user_id,
            type: data.type || 'text',
            content: data.type === 'image'
                ? `[IMAGE ${data.media ? 'base64:' + data.media.length + ' chars' : data.content}]`
                : data.content,
            caption: data.caption || null
        })
        await sock.presenceSubscribe(data.user_id)

        await sock.sendPresenceUpdate('composing', data.user_id)

        await new Promise(resolve => setTimeout(resolve, 1500))

        await sock.sendPresenceUpdate('paused', data.user_id)

        let messagePayload;

        if (data.type === 'image') {
            // Determinar la fuente de la imagen
            // Prioridad: campo 'media' (base64) > campo 'content'
            const imageSource = data.media || data.content;

            if (!imageSource) {
                console.error('❌ Imagen sin datos: no hay media ni content');
                await consumerRedis.xack('stream:outgoing', 'bot-group', id);
                continue;
            }

            // Detectar si es base64 o URL
            const isBase64 = !imageSource.startsWith('http://') && !imageSource.startsWith('https://');

            if (isBase64) {
                // Remover prefijo data URI si existe (ej: "data:image/jpeg;base64,...")
                const base64Data = imageSource.includes(',')
                    ? imageSource.split(',')[1]
                    : imageSource;
                const buffer = Buffer.from(base64Data, 'base64');
                messagePayload = {
                    image: buffer,
                    mimetype: data.mimetype || 'image/jpeg'
                };
            } else {
                // Es una URL
                messagePayload = {
                    image: { url: imageSource }
                };
            }

            // Caption: usar campo 'caption', o si la imagen viene en 'media', usar 'content' como caption
            const caption = data.caption || (data.media ? data.content : null);
            if (caption) {
                messagePayload.caption = caption;
            }
        } else {
            // Default to text if type is 'text' or undefined
            messagePayload = {
                text: data.content
            };
        }

        await sock.sendMessage(data.user_id, messagePayload)

        await consumerRedis.xack('stream:outgoing', 'bot-group', id)
        console.log('✅ Mensaje enviado y confirmado en Redis:', {
            id,
            to: data.user_id,
            content: data.content
        })
    }
}

module.exports = { consumeOutgoing }