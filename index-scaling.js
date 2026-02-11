import express from "express";
import { Queue, Worker } from "bullmq";
import Redis from "ioredis";
import dotenv from "dotenv";

dotenv.config();

// Agrega este log justo después de dotenv.config() para debuguear
console.log("DEBUG - Host:", process.env.VALKEY_HOST);
console.log("DEBUG - Port:", process.env.VALKEY_PORT);
console.log("DEBUG - Password:", process.env.VALKEY_PASSWORD);

const redisConnection = new Redis({
  // Si process.env.VALKEY_HOST no llega, fallará aquí con un error más claro
  host: process.env.VALKEY_HOST,
  port: parseInt(process.env.VALKEY_PORT || "6379"),
  password: process.env.VALKEY_PASSWORD,
  maxRetriesPerRequest: null,
});

// Crear la cola de BullMQ (compartida entre todos los workers)
const scalingQueue = new Queue("scaling-queue", {
  connection: redisConnection,
  defaultJobOptions: {
    removeOnComplete: 200, // Mantener más jobs para demostrar escalabilidad
    removeOnFail: 100,
  },
});

// Configuración de Express
const app = express();
app.use(express.json());

// Array para mantener referencia a todos nuestros workers
const workers = [];
const WORKER_COUNT = 3; // Número de workers paralelos para demostrar escalabilidad

// Función para crear un worker individual
const createWorker = (workerId) => {
  console.log(`🏭 Creando Worker ${workerId}`);

  const worker = new Worker(
    "scaling-queue",
    async (job) => {
      const startTime = Date.now();
      console.log(`⚙️  Worker ${workerId} procesando job ${job.id}:`, job.data);

      // Simular procesamiento variable para demostrar carga distribuida
      const processingTime = Math.random() * 2000 + 500; // 0.5-2.5 segundos

      // Simular diferentes tipos de procesamiento
      const processType = job.data.type || "standard";
      let multiplier = 1;

      switch (processType) {
        case "heavy":
          multiplier = 2; // Procesamiento pesado
          break;
        case "light":
          multiplier = 0.5; // Procesamiento ligero
          break;
        case "standard":
        default:
          multiplier = 1; // Procesamiento estándar
      }

      const actualDelay = processingTime * multiplier;
      console.log(
        `⏱️  Worker ${workerId} (job ${job.id}): ${processType} processing, ~${Math.round(actualDelay)}ms`,
      );

      await new Promise((resolve) => setTimeout(resolve, actualDelay));

      const endTime = Date.now();
      const duration = endTime - startTime;

      console.log(
        `✅ Worker ${workerId} completó job ${job.id} en ${duration}ms`,
      );

      return {
        workerId: workerId,
        jobId: job.id,
        processingType: processType,
        duration: duration,
        completedAt: new Date().toISOString(),
        result: "success",
      };
    },
    {
      connection: redisConnection,
      concurrency: 2, // Cada worker puede procesar 2 jobs simultáneamente
      // Opciones importantes para escalabilidad:
      // maxStalledCount: 1, // Máximo de jobs que pueden estar "stalled"
      // stalledInterval: 30000, // Cada cuánto verificar jobs stalled
    },
  );

  // Event handlers específicos para cada worker
  worker.on("completed", (job) => {
    console.log(`🎉 Worker ${workerId}: Job ${job.id} completado`);
  });

  worker.on("failed", (job, err) => {
    console.error(`❌ Worker ${workerId}: Job ${job.id} falló:`, err.message);
  });

  worker.on("error", (err) => {
    console.error(`🚨 Worker ${workerId}: Error:`, err);
  });

  worker.on("stalled", (job) => {
    console.warn(
      `⚠️  Worker ${workerId}: Job ${job.id} está stalled (tomó demasiado tiempo)`,
    );
  });

  return worker;
};

// Crear múltiples workers para demostrar escalabilidad
console.log(`🚀 Iniciando ${WORKER_COUNT} workers paralelos...`);
for (let i = 1; i <= WORKER_COUNT; i++) {
  workers.push(createWorker(i));
}

// Endpoint para añadir múltiples jobs y ver distribución
app.post("/process-batch", async (req, res) => {
  try {
    const { jobs } = req.body;

    if (!Array.isArray(jobs) || jobs.length === 0) {
      return res.status(400).json({ error: "Se requiere un array de jobs" });
    }

    console.log(`📦 Recibidos ${jobs.length} jobs para procesar en lote`);

    // Añadir todos los jobs a la cola
    const addedJobs = await Promise.all(
      jobs.map((jobData, index) =>
        scalingQueue.add(
          "batch-process",
          {
            ...jobData,
            batchId: `batch-${Date.now()}`,
            index: index,
            timestamp: new Date().toISOString(),
          },
          {
            attempts: 2,
            backoff: {
              type: "fixed",
              delay: 1000,
            },
            // Prioridad basada en tipo para demostrar ordenamiento
            priority:
              jobData.type === "heavy" ? 1 : jobData.type === "light" ? 10 : 5,
          },
        ),
      ),
    );

    const jobIds = addedJobs.map((job) => job.id);

    res.json({
      success: true,
      message: `${jobs.length} jobs encolados exitosamente`,
      jobCount: jobs.length,
      jobIds: jobIds,
      workersRunning: workers.length,
      queueStatus: {
        waiting: (await scalingQueue.getWaiting()).length,
        active: (await scalingQueue.getActive()).length,
        completed: (await scalingQueue.getCompleted()).length,
        failed: (await scalingQueue.getFailed()).length,
      },
    });
  } catch (error) {
    console.error("Error en /process-batch:", error);
    res.status(500).json({
      error: "Error interno del servidor",
      details: error.message,
    });
  }
});

// Endpoint individual (similar a Nivel 1 pero para demostrar distribución)
app.post("/process", async (req, res) => {
  try {
    const { data, type = "standard" } = req.body;

    if (!data) {
      return res.status(400).json({ error: 'Se requiere el campo "data"' });
    }

    const job = await scalingQueue.add(
      "single-process",
      {
        ...data,
        type: type,
        timestamp: new Date().toISOString(),
      },
      {
        attempts: 3,
        backoff: {
          type: "exponential",
          delay: 1000,
        },
        priority: type === "heavy" ? 1 : type === "light" ? 10 : 5,
      },
    );

    console.log(`📤 Job ${job.id} (${type}) encolado para distribución`);

    res.json({
      success: true,
      jobId: job.id,
      type: type,
      workersAvailable: workers.length,
      queueStatus: {
        waiting: (await scalingQueue.getWaiting()).length,
        active: (await scalingQueue.getActive()).length,
        completed: (await scalingQueue.getCompleted()).length,
      },
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Endpoint para ver estadísticas detalladas de los workers
app.get("/workers/status", async (req, res) => {
  try {
    const [waiting, active, completed, failed, delayed] = await Promise.all([
      scalingQueue.getWaiting(),
      scalingQueue.getActive(),
      scalingQueue.getCompleted(),
      scalingQueue.getFailed(),
      scalingQueue.getDelayed(),
    ]);

    // Calcular estadísticas de procesamiento
    const recentCompleted = completed.slice(-20); // Últimos 20 jobs
    const workerStats = {};

    recentCompleted.forEach((job) => {
      const workerId = job.returnvalue?.workerId || "unknown";
      if (!workerStats[workerId]) {
        workerStats[workerId] = { count: 0, avgDuration: 0, totalDuration: 0 };
      }
      workerStats[workerId].count++;
      if (job.returnvalue?.duration) {
        workerStats[workerId].totalDuration += job.returnvalue.duration;
        workerStats[workerId].avgDuration = Math.round(
          workerStats[workerId].totalDuration / workerStats[workerId].count,
        );
      }
    });

    res.json({
      workerCount: workers.length,
      queueStatus: {
        waiting: waiting.length,
        active: active.length,
        completed: completed.length,
        failed: failed.length,
        delayed: delayed.length,
      },
      workerPerformance: workerStats,
      redisConnection: {
        host: process.env.VALKEY_HOST,
        port: process.env.VALKEY_PORT,
        status: redisConnection.status,
      },
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Endpoint para añadir carga masiva (stress test)
app.post("/stress-test", async (req, res) => {
  try {
    const { jobCount = 50, heavyPercentage = 0.2 } = req.body;

    console.log(
      `🔥 Iniciando stress test: ${jobCount} jobs con ${heavyPercentage * 100}% pesados`,
    );

    const jobs = [];
    for (let i = 0; i < jobCount; i++) {
      const isHeavy = Math.random() < heavyPercentage;
      jobs.push({
        type: isHeavy ? "heavy" : "light",
        data: {
          id: `stress-${i}`,
          payload: `x`.repeat(isHeavy ? 1000 : 100), // Simular carga
        },
      });
    }

    // Añadir jobs con un pequeño delay para evitar sobrecarga
    const addedJobs = [];
    for (const jobData of jobs) {
      const job = await scalingQueue.add("stress-test", jobData, {
        attempts: 1,
        removeOnComplete: 1000,
        removeOnFail: 500,
      });
      addedJobs.push(job);

      // Pequeño delay entre añadidos para demostrar gradualidad
      await new Promise((resolve) => setTimeout(resolve, 10));
    }

    res.json({
      success: true,
      stressTestConfig: {
        totalJobs: jobCount,
        heavyJobs: Math.floor(jobCount * heavyPercentage),
        lightJobs: Math.ceil(jobCount * (1 - heavyPercentage)),
      },
      enqueuedJobs: addedJobs.length,
      queueStatus: {
        waiting: (await scalingQueue.getWaiting()).length,
        active: (await scalingQueue.getActive()).length,
      },
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Manejo de cierre graceful
const gracefulShutdown = async () => {
  console.log("🛑 Cerrando workers y conexiones...");

  // Cerrar todos los workers
  await Promise.all(workers.map((worker) => worker.close()));

  // Cerrar cola
  await scalingQueue.close();

  // Cerrar conexión Redis
  await redisConnection.quit();

  console.log("✅ Todos los workers y conexiones cerradas");
  process.exit(0);
};

process.on("SIGTERM", gracefulShutdown);
process.on("SIGINT", gracefulShutdown);

// Iniciar servidor
const PORT = process.env.PORT || 3001; // Puerto diferente para no conflictuar
app.listen(PORT, () => {
  console.log(
    `🚀 Servidor Nivel 2 (Escalabilidad) corriendo en http://localhost:${PORT}`,
  );
  console.log(
    `\n⚡ ${WORKER_COUNT} Workers paralelos activos (cada uno con concurrency=2)`,
  );
  console.log("\n📋 Endpoints disponibles:");
  console.log("  POST /process          - Job individual");
  console.log("  POST /process-batch    - Lote de jobs");
  console.log("  POST /stress-test      - Stress test con carga masiva");
  console.log("  GET  /workers/status   - Estadísticas de workers");
  console.log("  GET  /queue/status     - Estado de la cola");
  console.log("\n💡 Ejemplos:");
  console.log(`curl -X POST http://localhost:${PORT}/process \\`);
  console.log('  -H "Content-Type: application/json" \\');
  console.log('  -d \'{"data": {"id": "123"}, "type": "heavy"}\'');
  console.log("");
  console.log(`curl -X POST http://localhost:${PORT}/stress-test \\`);
  console.log('  -H "Content-Type: application/json" \\');
  console.log('  -d \'{"jobCount": 20, "heavyPercentage": 0.3}\'');
});

export { redisConnection, scalingQueue, workers };
