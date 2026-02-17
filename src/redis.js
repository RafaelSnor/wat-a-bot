const Redis = require('ioredis')

const redis = new Redis({
    host: process.env.REDIS_HOST,
    port: Number(process.env.REDIS_PORT),
    password: process.env.REDIS_PASSWORD || undefined,
    lazyConnect: true,
    showFriendlyErrorStack: true // Mejor debugging
})

redis.on('connect', () => console.log('🔌 Redis: Conectando...'));
redis.on('ready', () => console.log('🟢 Redis: Listo (Ready)'));
redis.on('error', (err) => console.error('🔴 Redis Error:', err.message));
redis.on('close', () => console.log('⭕ Redis: Conexión cerrada'));
redis.on('reconnecting', () => console.log('🔄 Redis: Reconectando...'));

async function initRedis() {
    if (redis.status === 'ready' || redis.status === 'connecting' || redis.status === 'connect') {
        console.log('🔄 Redis ya está conectado, omitiendo reconexión');
        return;
    }
    await redis.connect()

    try {
        await redis.xgroup(
            'CREATE',
            'stream:outgoing',
            'bot-group',
            '0',
            'MKSTREAM'
        )
    } catch (err) {
        if (!err.message.includes('BUSYGROUP')) {
            throw err
        }
    }
}

module.exports = {
    redis,
    initRedis
}