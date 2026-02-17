require('dotenv').config({ path: '../.env' });
const { default: makeWASocket, useMultiFileAuthState, DisconnectReason, downloadMediaMessage } = require('@whiskeysockets/baileys');
//const crypto = require('node:crypto');
//global.crypto = crypto;
const qrcode = require('qrcode-terminal');
const { Boom } = require('@hapi/boom');


// Importacion para uso de Redis
const { redis, initRedis } = require('./redis')
const { consumeOutgoing } = require('./consumer')

// Configuración de Baileys
let sock;
let lastMessageTime = 0;
const MESSAGE_DELAY = 1000;
const TYPING_INDICATOR_DURATION = 1500;


// Función para esperar si es necesario
async function waitForRateLimit() {
    const now = Date.now();
    const timeSinceLastMessage = now - lastMessageTime;
    if (timeSinceLastMessage < MESSAGE_DELAY) {
        await new Promise(resolve => setTimeout(resolve, MESSAGE_DELAY - timeSinceLastMessage));
    }
    lastMessageTime = Date.now();
}

// Función para mostrar indicador de escritura
async function showTypingIndicator(remoteJid, duration = TYPING_INDICATOR_DURATION) {
    try {
        await sock.presenceSubscribe(remoteJid);
        await sock.sendPresenceUpdate('composing', remoteJid);

        // Esperar el tiempo especificado
        await new Promise(resolve => setTimeout(resolve, duration));

        // Detener el indicador de escritura
        await sock.sendPresenceUpdate('paused', remoteJid);
    } catch (error) {
        console.error('❌ Error al mostrar indicador de escritura:', error);
    }
}


async function connectToWhatsApp() {
    // Usar la carpeta auth_info_baileys para guardar sesión
    const { state, saveCreds } = await useMultiFileAuthState('auth_info_baileys');

    try {
        sock = makeWASocket({
            printQRInTerminal: true,
            auth: state,
            // browser: ['Sofia - Asistente de Eventos', 'Chrome', '1.0.0'], // Opcional
            getMessage: async () => {
                return { conversation: '' };
            }
        });
    } catch (error) {
        console.error('❌ Error creating socket:', error);
        throw error;
    }

    sock.ev.on('connection.update', async (update) => {
        const { connection, lastDisconnect, qr } = update;

        if (qr) {
            console.log('\n\n');
            console.log('╔════════════════════════════════════════════════════════════════════════════╗');
            console.log('║                           ESCANEA EL CÓDIGO QR                            ║');
            console.log('╚════════════════════════════════════════════════════════════════════════════╝');
            console.log('\n');
            qrcode.generate(qr, { small: true });
            console.log('\n');
            console.log('╔════════════════════════════════════════════════════════════════════════════╗');
            console.log('║                           ESCANEA EL CÓDIGO QR                            ║');
            console.log('╚════════════════════════════════════════════════════════════════════════════╝');
            console.log('\n\n');
        }

        if (connection === 'close') {
            const shouldReconnect = (lastDisconnect?.error instanceof Boom)?.output?.statusCode !== DisconnectReason.loggedOut;
            console.log('❌ Conexión cerrada debido a:', lastDisconnect?.error);
            console.log('🔄 Reconectando..');
            if (shouldReconnect) {
                // Pequeño delay antes de reconectar para no saturar
                setTimeout(connectToWhatsApp, 2000);
            }
        } else if (connection === 'open') {
            console.log('✅ Conexión establecida correctamente');
            await initRedis();

            consumeOutgoing(sock);
        }
    });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('messages.upsert', async ({ messages, type }) => {
        const m = messages[0];
        if (!m.key.fromMe && m.message) {
            const remoteJid = m.key.remoteJid;

            // Ignorar completamente mensajes de status@broadcast
            if (remoteJid === 'status@broadcast' || remoteJid === '51961783946@s.whatsapp.net') {
                return;
            }

            const messageContent = m.message?.conversation ||
                m.message?.extendedTextMessage?.text ||
                m.message?.imageMessage?.caption ||
                m.message?.videoMessage?.caption ||
                m.message?.audioMessage?.caption ||
                '';
            const isGroup = remoteJid.endsWith('@g.us');
            const sender = m.key.participant || remoteJid;
            const isMentioned = messageContent.includes('@126611424813162') || messageContent.includes('viterBOT') || messageContent.includes('Viterbot') || messageContent.includes('viterbot') || messageContent.includes('ViterBOT') || messageContent.includes('@51903550961');

            // Registrar mensaje recibido en logs
            console.log('📥 Mensaje recibido:', {
                type,
                from: remoteJid,
                sender: sender,
                message: messageContent, // Descomentar para ver contenido
                isGroup,
            });


            if (isGroup) {
                console.log('🚫 Ignorando mensaje de grupo');
                return;
            } else {
                try {
                    console.log('🔄 Intentando XADD a Redis...');

                    // Preparar argumentos para Redis
                    let messageType = 'text';
                    let mediaBase64 = null;

                    if (m.message?.imageMessage) {
                        messageType = 'image';
                        try {
                            const buffer = await downloadMediaMessage(
                                m,
                                'buffer',
                                {},
                                {
                                    logger: console,
                                    reuploadRequest: sock.updateMediaMessage
                                }
                            );
                            mediaBase64 = buffer.toString('base64');
                        } catch (mediaError) {
                            console.error('❌ Error descargando imagen:', mediaError);
                        }
                    }

                    const xaddArgs = [
                        'stream:incoming',
                        '*',
                        'user_id', remoteJid,
                        'content', messageContent,
                        'timestamp', Date.now().toString(),
                        'type', messageType
                    ];

                    if (mediaBase64) {
                        xaddArgs.push('media', mediaBase64);
                    }

                    // Añadir timeout para no bloquear indefinidamente
                    const xaddPromise = redis.xadd(...xaddArgs);

                    const timeoutPromise = new Promise((_, reject) =>
                        setTimeout(() => reject(new Error('Redis XADD Timeout')), 5000)
                    );

                    await Promise.race([xaddPromise, timeoutPromise]);

                    console.log('📥 Mensaje enviado a Redis (stream:incoming)');
                } catch (error) {
                    console.error('❌ Error enviando mensaje a Redis:', error);
                }

                console.log("✅ Mensaje individual procesado (sin respuesta configurada).");

            }
        }
    });

    return sock;
}

// Manejar señales de terminación
process.on('SIGINT', async () => {
    console.log('Cerrando aplicación...');
    process.exit(0);
});

process.on('SIGTERM', async () => {
    console.log('Cerrando aplicación...');
    process.exit(0);
});

// Iniciar el bot
connectToWhatsApp().catch(err => {
    console.error('❌ Error al iniciar el bot:', err);
    process.exit(1);
});

module.exports = {};
