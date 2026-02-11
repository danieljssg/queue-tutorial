import express from 'express';
import { Queue, Worker, QueueEvents } from 'bullmq';
import Redis from 'ioredis';
import dotenv from 'dotenv';

dotenv.config();

// Configuración de conexión a Valkey (misma configuración que niveles anteriores)
const redisConnection = new Redis({
  host: process.env.VALKEY_HOST || 'localhost',
  port: parseInt(process.env.VALKEY_PORT) || 6379,
  maxRetriesPerRequest: null, // Siempre crucial para BullMQ
  retryDelayOnFailover: 100,
  lazyConnect: true,
});

// Cola principal para procesamiento
const advancedQueue = new Queue('advanced-queue', {
  connection: redisConnection,
  defaultJobOptions: {
    removeOnComplete: 100,
    removeOnFail: 50, // Mantener jobs fallidos para análisis
  }
});

// Dead Letter Queue (DLQ) para jobs que fallaron después de todos los reintentos
// La DLQ es una cola separada que recibe los jobs fallidos para análisis posterior
const deadLetterQueue = new Queue('dead-letter-queue', {
  connection: redisConnection,
  defaultJobOptions: {
    removeOnComplete: 200, // Mantener más jobs en DLQ para análisis
    removeOnFail: 0, // No eliminar jobs fallidos de DLQ (son importantes para debug)
  }
});

// QueueEvents para monitorear eventos de la cola principal
// Esto nos permite reaccionar a eventos como failed, completed, etc.
const queueEvents = new QueueEvents('advanced-queue', { connection: redisConnection });

// Configuración de Express
const app = express();
app.use(express.json());

// Worker avanzado con manejo de errores y simulación de fallos
const advancedWorker = new Worker('advanced-queue', async (job) => {
  const startTime = Date.now();
  console.log(`🔧 Worker avanzado procesando job ${job.id}:`, job.data);
  
  const { data, shouldFail = false, failType = 'random' } = job.data;
  
  // Simular diferentes tipos de fallos para demostrar resiliencia
  if (shouldFail) {
    switch (failType) {
      case 'exception':
        throw new Error(`Error simulated (exception) for job ${job.id}`);
        
      case 'timeout':
        // Simular timeout (jobs que tardan demasiado)
        console.log(`⏰ Job ${job.id} simulando timeout...`);
        await new Promise(resolve => setTimeout(resolve, 10000)); // 10 segundos
        break;
        
      case 'resource':
        // Simular error de recursos (conexión a DB fallida, etc.)
        const resourceError = new Error('Database connection failed');
        resourceError.code = 'RESOURCE_UNAVAILABLE';
        throw resourceError;
        
      case 'random':
      default:
        // Fallo aleatorio con 70% probabilidad de éxito
        if (Math.random() < 0.3) {
          throw new Error(`Random failure for job ${job.id}`);
        }
        break;
    }
  }
  
  // Procesamiento normal
  const processingTime = Math.random() * 2000 + 500; // 0.5-2.5 segundos
  console.log(`⏱️  Job ${job.id} procesando por ${Math.round(processingTime)}ms...`);
  
  await new Promise(resolve => setTimeout(resolve, processingTime));
  
  const duration = Date.now() - startTime;
  
  console.log(`✅ Job ${job.id} completado exitosamente en ${duration}ms`);
  
  return {
    jobId: job.id,
    success: true,
    processingTime: duration,
    processedAt: new Date().toISOString(),
    data: data,
    attempt: job.attemptsMade + 1, // Intento actual
  };
}, {
  connection: redisConnection,
  concurrency: 2, // Procesar hasta 2 jobs en paralelo
  // Configuración de stalled jobs (jobs que toman demasiado tiempo)
  maxStalledCount: 1, // Máximo de jobs stalled permitidos
  stalledInterval: 30000, // Verificar cada 30 segundos
});

// Configurar Dead Letter Queue Worker (opcional, para procesar jobs fallidos)
const dlqWorker = new Worker('dead-letter-queue', async (job) => {
  console.log(`💀 Procesando job de DLQ ${job.id}:`, job.data);
  
  // Aquí podríamos:
  // 1. Enviar notificaciones de alerta
  // 2. Guardar en logs para análisis posterior
  // 3. Intentar un proceso de recuperación manual
  // 4. Mover a una cola de reintento manual
  
  const { originalJobId, failureReason, failedAt, attemptsMade } = job.data;
  
  console.log(`📊 Análisis de falla:`);
  console.log(`   - Job original: ${originalJobId}`);
  console.log(`   - Razón: ${failureReason}`);
  console.log(`   - Intentos: ${attemptsMade}`);
  console.log(`   - Falló en: ${failedAt}`);
  
  // Simular procesamiento de DLQ
  await new Promise(resolve => setTimeout(resolve, 1000));
  
  console.log(`🔍 Job ${job.id} de DLQ analizado y archivado`);
  
  return {
    dlqProcessed: true,
    originalJobId: originalJobId,
    archivedAt: new Date().toISOString(),
    recommendedAction: 'manual_review'
  };
}, {
  connection: redisConnection,
  concurrency: 1, // DLQ processing suele ser más lento y controlado
});

// Event handlers para el worker principal
advancedWorker.on('completed', (job, result) => {
  console.log(`🎉 Job ${job.id} completado exitosamente en intento ${job.attemptsMade + 1}`);
});

advancedWorker.on('failed', async (job, err) => {
  console.error(`❌ Job ${job.id} falló (intento ${job.attemptsMade + 1}/${job.opts.attempts}): ${err.message}`);
  
  // Si este es el último intento, mover a DLQ manualmente
  if (job.attemptsMade >= job.opts.attempts - 1) {
    console.log(`🚨 Job ${job.id} agotó todos los reintentos, moviendo a DLQ...`);
    
    // Crear job en DLQ con información del fallo
    await deadLetterQueue.add(
      `failed-${job.id}`,
      {
        originalJobId: job.id,
        originalData: job.data,
        failureReason: err.message,
        failedAt: new Date().toISOString(),
        attemptsMade: job.attemptsMade + 1,
        stackTrace: err.stack,
        workerInfo: {
          workerId: 'advanced-worker',
          timestamp: new Date().toISOString(),
        }
      },
      {
        // Jobs en DLQ no necesitan reintentos
        attempts: 1,
        removeOnComplete: false, // Mantener siempre para auditoría
      }
    );
  }
});

advancedWorker.on('error', (err) => {
  console.error('🚨 Error crítico en worker avanzado:', err);
});

advancedWorker.on('stalled', (job) => {
  console.warn(`⚠️  Job ${job.id} está stalled (posible timeout o bloqueo)`);
});

// Event handlers para eventos de cola
queueEvents.on('failed', ({ jobId, failedReason }) => {
  console.log(`📝 Evento: Job ${jobId} falló - ${failedReason}`);
});

queueEvents.on('completed', ({ jobId, returnvalue }) => {
  console.log(`📝 Evento: Job ${jobId} completado`);
});

queueEvents.on('stalled', ({ jobId }) => {
  console.log(`📝 Evento: Job ${jobId} está stalled`);
});

// Endpoint para procesar jobs con configuración avanzada de reintentos
app.post('/process', async (req, res) => {
  try {
    const { data, options = {} } = req.body;
    
    if (!data) {
      return res.status(400).json({ error: 'Se requiere el campo "data"' });
    }

    // Configuración avanzada de reintentos y backoff
    const jobOptions = {
      attempts: options.attempts || 5, // 5 intentos por defecto
      backoff: {
        type: options.backoffType || 'exponential', // 'exponential', 'fixed', 'custom'
        delay: options.initialDelay || 1000, // Delay inicial
      },
      // Configuración de Dead Letter Queue implícita
      // Los jobs que fallen después de 'attempts' se marcarán como 'failed'
      // y nuestro listener los moverá a la DLQ
      delay: options.delay || 0,
      priority: options.priority || 0,
      removeOnComplete: options.removeOnComplete || 100,
      removeOnFail: options.removeOnFail || 50,
    };

    const job = await advancedQueue.add('advanced-process', {
      ...data,
      timestamp: new Date().toISOString(),
      requestId: `req-${Date.now()}`,
    }, jobOptions);

    console.log(`📤 Job ${job.id} encolado con configuración avanzada:`, jobOptions);

    res.json({
      success: true,
      jobId: job.id,
      message: 'Job encolado con configuración de resiliencia',
      jobOptions: jobOptions,
      queueStatus: {
        waiting: (await advancedQueue.getWaiting()).length,
        active: (await advancedQueue.getActive()).length,
        completed: (await advancedQueue.getCompleted()).length,
        failed: (await advancedQueue.getFailed()).length,
        dlqCount: (await deadLetterQueue.getWaiting()).length,
      }
    });

  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Endpoint para probar diferentes escenarios de fallo
app.post('/test-failure', async (req, res) => {
  try {
    const { scenario = 'random', jobCount = 1, ...rest } = req.body;
    
    console.log(`🧪 Creando ${jobCount} jobs con escenario de fallo: ${scenario}`);

    const jobs = [];
    for (let i = 0; i < jobCount; i++) {
      const job = await advancedQueue.add('failure-test', {
        testId: `test-${Date.now()}-${i}`,
        scenario: scenario,
        shouldFail: true,
        failType: scenario,
        data: {
          payload: `test-data-${i}`,
          timestamp: new Date().toISOString(),
        },
        ...rest
      }, {
        attempts: 3, // Menos intentos para probar DLQ más rápido
        backoff: {
          type: 'exponential',
          delay: 500,
        },
      });
      jobs.push(job);
    }

    res.json({
      success: true,
      testScenario: scenario,
      jobsCreated: jobs.length,
      jobIds: jobs.map(j => j.id),
      message: `Jobs de prueba de fallo creados. Monitoriza la consola para ver los reintentos y movimientos a DLQ.`,
      expectedBehavior: {
        retries: '3 intentos con backoff exponencial',
        dlq: 'Jobs fallidos se moverán a dead-letter-queue',
        monitoring: 'Revisa /dlq/status para ver jobs en DLQ'
      }
    });

  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Endpoint para ver estado de la DLQ
app.get('/dlq/status', async (req, res) => {
  try {
    const [dlqWaiting, dlqCompleted, dlqFailed] = await Promise.all([
      deadLetterQueue.getWaiting(),
      deadLetterQueue.getCompleted(),
      deadLetterQueue.getFailed()
    ]);

    // Analizar jobs en DLQ
    const dlqAnalysis = dlqWaiting.slice(0, 10).map(job => ({
      id: job.id,
      originalJobId: job.data?.originalJobId,
      failureReason: job.data?.failureReason,
      failedAt: job.data?.failedAt,
      attemptsMade: job.data?.attemptsMade,
      recommendedAction: job.data?.recommendedAction || 'manual_review'
    }));

    res.json({
      deadLetterQueue: {
        waiting: dlqWaiting.length,
        completed: dlqCompleted.length,
        failed: dlqFailed.length,
      },
      recentFailures: dlqAnalysis,
      mainQueueStatus: {
        waiting: (await advancedQueue.getWaiting()).length,
        active: (await advancedQueue.getActive()).length,
        completed: (await advancedQueue.getCompleted()).length,
        failed: (await advancedQueue.getFailed()).length,
      }
    });

  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Endpoint para reintentar manualmente jobs de la DLQ
app.post('/dlq/retry/:jobId', async (req, res) => {
  try {
    const { jobId } = req.params;
    
    // Obtener el job de DLQ
    const dlqJob = await deadLetterQueue.getJob(jobId);
    if (!dlqJob) {
      return res.status(404).json({ error: 'Job no encontrado en DLQ' });
    }

    // Obtener datos originales
    const originalData = dlqJob.data?.originalData;
    if (!originalData) {
      return res.status(400).json({ error: 'Job no contiene datos originales para reintentar' });
    }

    // Crear nuevo job en cola principal con fresh data
    const newJob = await advancedQueue.add('dlq-retry', {
      ...originalData,
      dlqRetry: true,
      originalJobId: dlqJob.data?.originalJobId,
      originalFailure: dlqJob.data?.failureReason,
      retriedAt: new Date().toISOString(),
    }, {
      attempts: 2, // Menos intentos en reintento manual
      backoff: {
        type: 'fixed',
        delay: 2000,
      },
    });

    // Remover job de DLQ
    await dlqJob.remove();

    console.log(`🔄 Job ${jobId} reintentado desde DLQ como ${newJob.id}`);

    res.json({
      success: true,
      message: 'Job reintentado desde DLQ',
      originalDLQJob: jobId,
      newJobId: newJob.id,
      dlqStatus: {
        waiting: (await deadLetterQueue.getWaiting()).length,
      }
    });

  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Endpoint general de estado
app.get('/status', async (req, res) => {
  try {
    const [waiting, active, completed, failed, dlqWaiting] = await Promise.all([
      advancedQueue.getWaiting(),
      advancedQueue.getActive(),
      advancedQueue.getCompleted(),
      advancedQueue.getFailed(),
      deadLetterQueue.getWaiting()
    ]);

    res.json({
      mainQueue: {
        waiting: waiting.length,
        active: active.length,
        completed: completed.length,
        failed: failed.length,
      },
      deadLetterQueue: {
        waiting: dlqWaiting.length,
      },
      workers: {
        advanced: 1,
        dlq: 1,
      },
      redis: {
        connected: redisConnection.status === 'ready',
        host: process.env.VALKEY_HOST,
        port: process.env.VALKEY_PORT,
      }
    });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Manejo de cierre graceful
const gracefulShutdown = async () => {
  console.log('🛑 Cerrando workers y conexiones...');
  
  await Promise.all([
    advancedWorker.close(),
    dlqWorker.close(),
    queueEvents.close(),
    advancedQueue.close(),
    deadLetterQueue.close(),
    redisConnection.quit()
  ]);
  
  console.log('✅ Todos los componentes cerrados exitosamente');
  process.exit(0);
};

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);

// Iniciar servidor
const PORT = process.env.PORT || 3002; // Puerto diferente
app.listen(PORT, () => {
  console.log(`🚀 Servidor Nivel 3 (Resiliencia y DLQ) corriendo en http://localhost:${PORT}`);
  console.log('\n🛡️  Características de resiliencia activas:');
  console.log('   • Reintentos automáticos con backoff exponencial');
  console.log('   • Dead Letter Queue (DLQ) para jobs fallidos');
  console.log('   • Detección de stalled jobs');
  console.log('   • Monitoreo de eventos de cola');
  console.log('\n📋 Endpoints disponibles:');
  console.log('  POST /process           - Procesar con reintentos');
  console.log('  POST /test-failure       - Probar escenarios de fallo');
  console.log('  GET  /dlq/status        - Ver Dead Letter Queue');
  console.log('  POST /dlq/retry/:id     - Reintentar job desde DLQ');
  console.log('  GET  /status            - Estado general');
  console.log('\n💡 Ejemplos:');
  console.log(`curl -X POST http://localhost:${PORT}/process \\`);
  console.log('  -H "Content-Type: application/json" \\');
  console.log('  -d \'{"data": {"id": "123"}, "options": {"attempts": 5, "backoffType": "exponential"}}\'');
  console.log('');
  console.log(`curl -X POST http://localhost:${PORT}/test-failure \\`);
  console.log('  -H "Content-Type: application/json" \\');
  console.log('  -d \'{"scenario": "exception", "jobCount": 3}\'');
});

export { redisConnection, advancedQueue, deadLetterQueue, advancedWorker, dlqWorker };