import express from "express";
import { Queue, Worker } from "bullmq";
import Redis from "ioredis";
import dotenv from "dotenv";

dotenv.config();

// Agrega este log justo después de dotenv.config() para debuguear
console.log("DEBUG - Host:", process.env.VALKEY_HOST);
console.log("DEBUG - Port:", process.env.VALKEY_PORT);
console.log("DEBUG - Password:", process.env.VALKEY_PASSWORD);

// Configuración de la conexión a Valkey usando ioredis
// maxRetriesPerRequest: null es CRUCIAL para BullMQ porque:
// - BullMQ maneja sus propios reintentos a nivel de job
// - Si ioredis reintenta automáticamente, puede interferir con el mecanismo de retry de BullMQ
// - null significa que ioredis no reintentará automáticamente las solicitudes fallidas
const redisConnection = new Redis({
  host: process.env.VALKEY_HOST || "localhost",
  port: parseInt(process.env.VALKEY_PORT) || 6379,
  maxRetriesPerRequest: null, // ¡Importante para BullMQ!
  retryDelayOnFailover: 100,
  lazyConnect: true, // Conecta solo cuando se necesite
  // Otras opciones importantes para producción:
  password: process.env.VALKEY_PASSWORD,
  // db: parseInt(process.env.VALKEY_DB) || 0,
});

// Crear la cola de BullMQ
// 'tutorial-queue' es el nombre único de esta cola en Valkey
// El connection object es la instancia de ioredis que acabamos de configurar
const myQueue = new Queue("tutorial-queue", {
  connection: redisConnection,
  defaultJobOptions: {
    // Opciones por defecto para todos los jobs
    removeOnComplete: 100, // Mantener últimos 100 jobs completados
    removeOnFail: 50, // Mantener últimos 50 jobs fallidos
  },
});

// Crear el Worker que procesará los jobs
// El worker se suscribe automáticamente a los jobs nuevos en 'tutorial-queue'
const worker = new Worker(
  "tutorial-queue",
  async (job) => {
    console.log(`🔄 Procesando job ${job.id}:`, job.data);

    // Simular un procesamiento que tarda tiempo
    // En producción, esto podría ser: enviar email, procesar imagen, llamar API, etc.
    const delay = Math.random() * 3000 + 1000; // Entre 1-4 segundos
    console.log(`⏱️  Job ${job.id} tardará ${Math.round(delay)}ms`);

    await new Promise((resolve) => setTimeout(resolve, delay));

    console.log(`✅ Job ${job.id} completado exitosamente`);

    // Retornar datos que pueden ser útiles para el que llamó al job
    return {
      processedAt: new Date().toISOString(),
      duration: delay,
      result: "success",
    };
  },
  {
    connection: redisConnection, // Misma conexión para el worker
    concurrency: 1, // Procesar 1 job a la vez (cambiable en Nivel 2)
  },
);

// Manejar eventos del worker para monitoreo
worker.on("completed", (job) => {
  console.log(`🎉 Job ${job.id} completado con éxito`);
});

worker.on("failed", (job, err) => {
  console.error(`❌ Job ${job.id} falló:`, err.message);
});

worker.on("error", (err) => {
  console.error("🚨 Error en el worker:", err);
});

// Configuración de Express
const app = express();
app.use(express.json()); // Middleware para parsear JSON

// Endpoint principal para demostrar caché + cola
app.post("/process", async (req, res) => {
  try {
    const { data } = req.body;

    if (!data) {
      return res.status(400).json({ error: 'Se requiere el campo "data"' });
    }

    // 1. GUARDAR EN CACHÉ (Valkey como caché - EFÍMERO/RÁPIDO)
    // Usamos ioredis directamente para caché simple
    // 'cache:' es un prefijo para organizar las keys de caché
    const cacheKey = `cache:${data.id || Date.now()}`;
    await redisConnection.setex(
      cacheKey,
      60,
      JSON.stringify({
        ...data,
        cachedAt: new Date().toISOString(),
      }),
    );
    console.log(`💾 Datos guardados en caché con key: ${cacheKey}`);

    // 2. ENCOLAR EN BULLMQ (Valkey como Message Broker - PERSISTENTE/COLAS)
    // BullMQ automáticamente serializa el job y lo guarda en Valkey
    const job = await myQueue.add("process-data", data, {
      // Opciones específicas para este job
      attempts: 3, // Intentos fallidos antes de marcar como failed
      backoff: {
        type: "exponential", // Estrategia de backoff: exponencial
        delay: 2000, // Delay inicial para reintentos
      },
      delay: 1000, // Esperar 1s antes de procesar (opcional)
      priority: 1, // Prioridad (mayor número = mayor prioridad)
    });

    console.log(`📤 Job ${job.id} encolado exitosamente`);

    // 3. RECUPERAR DE CACHÉ PARA DEMOSTRACIÓN
    const cachedData = await redisConnection.get(cacheKey);

    res.json({
      success: true,
      jobId: job.id,
      message: "Datos guardados en caché y job encolado",
      cachedData: cachedData ? JSON.parse(cachedData) : null,
      queueStatus: {
        waiting: await myQueue.getWaiting(),
        active: await myQueue.getActive(),
        completed: await myQueue.getCompleted(),
        failed: await myQueue.getFailed(),
      },
    });
  } catch (error) {
    console.error("Error en /process:", error);
    res.status(500).json({
      error: "Error interno del servidor",
      details: error.message,
    });
  }
});

// Endpoint para verificar el caché
app.get("/cache/:key", async (req, res) => {
  try {
    const cacheKey = `cache:${req.params.key}`;
    const data = await redisConnection.get(cacheKey);

    if (data) {
      const parsed = JSON.parse(data);
      const ttl = await redisConnection.ttl(cacheKey);
      res.json({
        found: true,
        data: parsed,
        ttl: ttl > 0 ? `${ttl} segundos restantes` : "sin expiración",
      });
    } else {
      res.json({ found: false, message: "Key no encontrada en caché" });
    }
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Endpoint para monitorear la cola
app.get("/queue/status", async (req, res) => {
  try {
    const [waiting, active, completed, failed, delayed] = await Promise.all([
      myQueue.getWaiting(),
      myQueue.getActive(),
      myQueue.getCompleted(),
      myQueue.getFailed(),
      myQueue.getDelayed(),
    ]);

    res.json({
      waiting: waiting.length,
      active: active.length,
      completed: completed.length,
      failed: failed.length,
      delayed: delayed.length,
      timestamp: new Date().toISOString(),
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Manejo de cierre graceful
const gracefulShutdown = async () => {
  console.log("🛑 Cerrando conexiones...");

  // Cerrar worker (espera que los jobs activos terminen)
  await worker.close();

  // Cerrar cola
  await myQueue.close();

  // Cerrar conexión Redis
  await redisConnection.quit();

  console.log("✅ Conexiones cerradas exitosamente");
  process.exit(0);
};

process.on("SIGTERM", gracefulShutdown);
process.on("SIGINT", gracefulShutdown);

// Iniciar servidor
const PORT = process.env.PORT || 3000;
const HOST = process.env.HOST || "localhost";
app.listen(PORT, HOST, () => {
  console.log(
    `🚀 Servidor Nivel 1 (Básico) corriendo en http://${HOST}:${PORT}`,
  );
  console.log("\n📋 Endpoints disponibles:");
  console.log("  POST /process - Enviar datos para procesar");
  console.log("  GET  /cache/:key - Ver datos en caché");
  console.log("  GET  /queue/status - Ver estado de la cola");
  console.log("\n💡 Ejemplo de uso:");
  console.log(`curl -X POST http://${HOST}:${PORT}/process \\`);
  console.log('  -H "Content-Type: application/json" \\');
  console.log('  -d \'{"data": {"id": "123", "name": "test", "value": 42}}\'');
});
