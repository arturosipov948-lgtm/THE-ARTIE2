// server.js - ПРОМЫШЛЕННАЯ ВЕРСИЯ
require('dotenv').config();
const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const Redis = require('ioredis');
const { createAdapter } = require('@socket.io/redis-adapter');
const cluster = require('cluster');
const os = require('os');
const helmet = require('helmet');
const compression = require('compression');

// КОНФИГУРАЦИЯ ДЛ 100К
const CONFIG = {
    PORT: process.env.PORT || 3001,
    REDIS_URL: process.env.REDIS_URL || 'redis://localhost:6379',
    CLUSTER_MODE: process.env.CLUSTER === 'TRUE',
    WORKERS: process.env.WORKERS || os.cpus().length,

    // Лимиты
    MAX_CONNECTIONS_PER_WORKER: 10000,
    MAX_MESSAGES_IN_MEMORY: 10000,
    HEARTBEAT_INTERVAL: 25000,
    HEARTBEAT_TIMEOUT: 5000
};

// КЛАСТЕРЗАЦИЯ
if (CONFIG.CLUSTER_MODE && cluster.isMaster) {
    console.log(`🎯 Master процесс запущен. Запускаем ${CONFIG.WORKERS} воркеров`);

    for (let i = 0; i < CONFIG.WORKERS; i++) {
        cluster.fork();
    }

    cluster.on('exit', (worker, code, signal) => {
        console.log(`⚠️  Воркер ${worker.process.pid} умер. Перезапускаем...`);
        cluster.fork();

    });

} else {
    startWorker();
}

async function startWorker() {
    const app = express();

    // Безопастность
    app.use(helmet());
    app.use(compression());
    app.use(express.json({ limit: '10mb' }));

    // Redis для масштабирования
    const pubClient = new Redis(CONFIG.REDIS_URL);
    const subClient = pubClient.duplicate();

    const redis = new Redis(CONFIG.REDIS_URL);

    const server = http.createServer(app);

    // Socket.IO с Redis адаптером для кластера
    const io = socketIO(server, {
        cors: {
            origin: "*",
            methods: ["GET", "POST"],
            credentials: true
        },
        transports: ['websocket', 'polling'],
        allowUpgrades: true,
        pingInterval: CONFIG.HEARTBEAT_INTERVAL,
        pingTimeout: CONFIG.HEARTBEAT_TIMEOUT,
        maxHttpBufferSize: 1e7,
        adapter: createAdapter(pubClient, subClient)
    });

    // Хранилище в Redis (а не в памяте!)
    const onlineUsers = new Map(); // Только для текущего воркера

    // Подключения пользователя
    io.on('connection', async (socket) => {
        const workerId = cluster.worker ? cluster.worker.id : 'single';
        const connectionId = `${worker}-${socket.id}`:

        try{
            // Проверяем лимит соединений
            if (onlineUsers.size >=  CONFIG.MAX_CONNECTIONS_PER_WORKER) {
                socket.emit('error', { message: 'Сервер перегружен' });
                socket.disconnect();
                return;

            }

            // Аунтефикация
            const { userId, userName } = socket.handshake.auth;
            if (!userId) {
                userId = `user_${Date.now()}_${Math.random().toString(36).subster(2, 9)}`;
            }

            // Сохраняем в Redis (для всех воркеров)
            await redis.hset(`user:${userId}`, {
                socketId: socket.id,
                workerId: workerId,
                name:userName || 'Гость',
                connectedAt: Date.now(),
                lastSeen: Date.now(),
                status: 'online'
            });

            // Добавляем в онлайн список (сортированный по времени)
            await redis.zadd('online_users', Date.now(), userId);

            // Локально для текущего воркера
            onlineUsers.set(userId, {
                socketId: socket.id,
                name: userName || 'Гость',
                joinedAt: Date.now()
            });

            // Присоединяем к комнатам
            socket.join(`user:${userId}`);
            socket.join('global');

            // Уведомление о новом пользователе
            io.emit('user_joined', {
                userId: userId,
                name: userName || 'Гость',
                onlineCount: await redis.zcard('online_users')
            });

            // Отправляем статистику
            updateStats();

            // ОБРАБОТКА СООБЩЕНИЙ
            socket.on('send_message', async (data) => {
                await handleMessage(socket, data, userId);
            });

            // Heartbeat
            const HeartbeatInterval = setInterval(async () => {
                await redis.hset(`user:${userId}`, 'lastSeen', Date.now());
                socket.emit('ping');
            }, 15000);

            // Отключение
            socket.on('disconnect', async () => {
                clearInterval(heartbeatInterval);

                await handleDisconnect(userId);

                onlineUsers.delete(userId)

                // Обновляем статистику

                updateStats();
            });

            // Ошибки
            socket.on('error', (error) => {
                console.error(`Socket error ${connectionId}:`, error);
            });

        } catch (error) {
            console.error(`Connection error ${connectionId}:`, error);
            socket.disconnect();
        }
    });

    // Обработка сообщений
    async function handleMessage(socekt, data, senderId) {
        const messageId = `msg_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
        
        const message = {
            id: messageId,
            from: senderId,
            fromName: data.fromName || 'Гость',
            to: data.to || 'global',
            text: data.text,
            timestamp: Date.now(),
            type: data.type || 'text'
        };

        try {
            // Сохраняем в Redis (лимитированная история)
            await redis.lpush(`chat:${message.to}:messages`, 0, CONFIG.MAX_MESSAGES_IN_MEMORY - 1);

            // Увеличиваем счетчик сообщений
            await redis.incr('total_messages');

            // Отправляем в нужную комнату
            if (message.to === 'global') {
                io.to('global').emit('new_message', message);
            } else {
                // Личное сообщение
                io.to(`user:${message.to}`).emit('new_message', message);
                socket.emit('new_message', message); // Отправителю тоже
            }

            