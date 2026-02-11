# Tutorial: BullMQ sobre Valkey con ioredis

Proyecto educativo para aprender a usar BullMQ (colas de mensajes) con Valkey (Redis-compatible) como base de datos. Este tutorial está diseñado para desarrolladores JavaScript/Node.js con experiencia en NoSQL.

## 🎯 Objetivos de Aprendizaje

- **Nivel 1**: Configuración básica de BullMQ + Valkey + Express
- **Nivel 2**: Escalabilidad con múltiples workers paralelos
- **Nivel 3**: Resiliencia con Dead Letter Queue (DLQ) y manejo de errores

## 🏗️ Arquitectura del Proyecto

```
queue-tutorial/
├── package.json              # ESM + dependencias
├── .env                     # Configuración Valkey
├── index-basic.js           # Nivel 1: Configuración inicial
├── index-scaling.js         # Nivel 2: Escalabilidad
├── index-advanced.js        # Nivel 3: Resiliencia + DLQ
└── README.md               # Este tutorial
```

## 🚀 Prerrequisitos

1. **Node.js** >= 18.0.0
2. **Valkey** corriendo en Docker (puerto 6379):

```bash
docker run -d --name valkey -p 6379:6379 valkey/valkey:latest
```

3. **Dependencias**: Instalar con `npm install`

```bash
npm install
```

## 🔧 Configuración

El archivo `.env` contiene toda la configuración:

```env
# Configuración de Valkey
VALKEY_HOST=localhost
VALKEY_PORT=6379
VALKEY_PASSWORD=

# Servidor Express
PORT=3000

# BullMQ
QUEUE_NAME=tutorial-queue
CONCURRENCY=5

# Tiempos (ms)
JOB_DELAY=2000
CACHE_TTL=300000
```

## 📚 Conceptos Clave

### Valkey como Caché vs Message Broker

| Característica    | Caché (EFÍMERO/RÁPIDO)              | Message Broker (PERSISTENTE/COLAS)  |
| ----------------- | ----------------------------------- | ----------------------------------- |
| **Propósito**     | Acceso rápido a datos temporales    | Procesamiento asíncrono garantizado |
| **Duración**      | Corta (segundos/minutos)            | Larga (horas/días)                  |
| **Ejemplos**      | `SET/GET`, sesiones, resultados API | Colas, pub/sub, streams             |
| **Persistencia**  | Opcional (TTL)                      | Requerida (no expira)               |
| **Uso en BullMQ** | Cache de datos temporales           | Almacenamiento de colas/jobs        |

### maxRetriesPerRequest: null

Esta configuración es **CRÍTICA** para BullMQ:

```javascript
const redisConnection = new Redis({
  host: "localhost",
  port: 6379,
  maxRetriesPerRequest: null, // ← ¡Importante!
  // ...
});
```

**¿Por qué `null`?**

- BullMQ maneja sus propios reintentos a nivel de job
- Si ioredis reintenta automáticamente, puede interferir con BullMQ
- `null` deshabilita reintentos automáticos de ioredis

---

## 🎓 Niveles del Tutorial

### Nivel 1: Configuración Inicial (`index-basic.js`)

**Objetivo**: Entender el flujo básico caché + cola.

**Flujo**:

1. **POST /process**: Recibe JSON
2. **Caché**: Guarda datos en Valkey con TTL (`SETEX`)
3. **Cola**: Encola job en BullMQ
4. **Worker**: Procesa job con delay simulado
5. **Respuesta**: Retorna estado + referencia al caché

**Ejecución**:

```bash
npm run basic
```

**Ejemplo de uso**:

```bash
curl -X POST http://localhost:3000/process \
  -H "Content-Type: application/json" \
  -d '{"data": {"id": "123", "name": "Juan", "edad": 30}}'
```

**Endpoints**:

- `POST /process` - Procesar datos
- `GET /cache/:key` - Ver datos en caché
- `GET /queue/status` - Estado de la cola

---

### Nivel 2: Escalabilidad (`index-scaling.js`)

**Objetivo**: Demostrar distribución automática de carga.

**Características**:

- **3 Workers paralelos** (cada uno con `concurrency: 2`)
- **6 jobs simultáneos** posibles (3 workers × 2 concurrencia)
- **Distribución automática** por BullMQ
- **Tipos de procesamiento**: `light`, `standard`, `heavy`

**Ejecución**:

```bash
npm run scaling
```

**Endpoints**:

- `POST /process` - Job individual
- `POST /process-batch` - Lote de jobs
- `POST /stress-test` - Stress test masivo
- `GET /workers/status` - Estadísticas de workers

**Ejemplos**:

```bash
# Job individual pesado
curl -X POST http://localhost:3001/process \
  -H "Content-Type: application/json" \
  -d '{"data": {"id": "heavy-job"}, "type": "heavy"}'

# Stress test con 20 jobs
curl -X POST http://localhost:3001/stress-test \
  -H "Content-Type: application/json" \
  -d '{"jobCount": 20, "heavyPercentage": 0.3}'
```

**Observa en la consola**:

- Cómo BullMQ distribuye jobs entre workers
- Procesamiento paralelo real
- Balance de carga automático

---

### Nivel 3: Resiliencia (`index-advanced.js`)

**Objetivo**: Implementar sistema robusto con manejo de errores.

**Características**:

- **Reintentos automáticos** con backoff exponencial
- **Dead Letter Queue (DLQ)** para jobs fallidos
- **Detección de stalled jobs** (jobs bloqueados)
- **Monitoreo de eventos** de cola
- **Reintento manual** desde DLQ

**Configuración de reintentos**:

```javascript
{
  attempts: 5,                    // 5 intentos máximo
  backoff: {
    type: 'exponential',          // Backoff exponencial
    delay: 1000,                 // 1s delay inicial
  }
}
```

**Ejecución**:

```bash
npm run advanced
```

**Endpoints**:

- `POST /process` - Procesar con reintentos configurables
- `POST /test-failure` - Simular diferentes tipos de fallo
- `GET /dlq/status` - Ver Dead Letter Queue
- `POST /dlq/retry/:id` - Reintentar job manualmente
- `GET /status` - Estado general del sistema

**Ejemplos**:

```bash
# Procesar con configuración avanzada
curl -X POST http://localhost:3002/process \
  -H "Content-Type: application/json" \
  -d '{
    "data": {"id": "resilient-job"},
    "options": {
      "attempts": 5,
      "backoffType": "exponential",
      "initialDelay": 1000
    }
  }'

# Probar escenario de fallo
curl -X POST http://localhost:3002/test-failure \
  -H "Content-Type: application/json" \
  -d '{"scenario": "exception", "jobCount": 3}'
```

**Flujo de error**:

1. Job falla → **Intento 1**
2. Job falla → **Backoff 2s** → **Intento 2**
3. Job falla → **Backoff 4s** → **Intento 3**
4. Job falla → **Mover a DLQ** 🪦

---

## 🔍 Monitoreo y Debugging

### Comandos útiles de Valkey/Redis

```bash
# Conectar a Valkey
redis-cli -p 6379

# Ver todas las colas de BullMQ
KEYS bull:*

# Ver jobs en cola específica
LRANGE bull:tutorial-queue:waiting 0 -1

# Ver jobs activos
LRANGE bull:tutorial-queue:active 0 -1

# Ver jobs fallidos
LRANGE bull:tutorial-queue:failed 0 -1

# Limpiar todas las colas (¡cuidado en producción!)
FLUSHDB
```

### Logs importantes

**Nivel 1**:

- `💾 Datos guardados en caché con key: cache:123`
- `📤 Job 1 encolado exitosamente`
- `🔄 Procesando job 1: {"id": "123"}`

**Nivel 2**:

- `🏭 Creando Worker 1`
- `⚙️  Worker 2 procesando job 5`
- `🎉 Worker 3: Job 5 completado`

**Nivel 3**:

- `❌ Job 7 falló (intento 2/5): Error simulated`
- `🚨 Job 7 agotó todos los reintentos, moviendo a DLQ...`
- `💀 Procesando job de DLQ failed-7`

---

## 🚨 Buenas Prácticas

### 1. Configuración de Producción

```javascript
// Producción-ready Redis connection
const redisConnection = new Redis({
  host: process.env.REDIS_HOST,
  port: process.env.REDIS_PORT,
  password: process.env.REDIS_PASSWORD,
  db: process.env.REDIS_DB || 0,
  maxRetriesPerRequest: null,
  retryDelayOnFailover: 100,
  lazyConnect: true,
  // TLS si es necesario
  tls: process.env.REDIS_TLS === "true" ? {} : undefined,
});
```

### 2. Manejo de Errores

```javascript
// Siempre manejar eventos de error
worker.on("error", (err) => {
  logger.error("Worker error:", err);
  // Considerar alerting/metrics aquí
});

queueEvents.on("failed", ({ jobId, failedReason }) => {
  metrics.increment("jobs_failed");
  logger.warn(`Job ${jobId} failed: ${failedReason}`);
});
```

### 3. Graceful Shutdown

```javascript
const gracefulShutdown = async () => {
  console.log("Closing workers...");
  await Promise.all([worker.close(), queue.close(), redis.quit()]);
  process.exit(0);
};

process.on("SIGTERM", gracefulShutdown);
process.on("SIGINT", gracefulShutdown);
```

### 4. Monitorización

```javascript
// Métricas útiles
setInterval(async () => {
  const [waiting, active, completed] = await Promise.all([
    queue.getWaiting(),
    queue.getActive(),
    queue.getCompleted(),
  ]);

  metrics.gauge("queue_waiting", waiting.length);
  metrics.gauge("queue_active", active.length);
  metrics.gauge("queue_completed", completed.length);
}, 30000); // Cada 30 segundos
```

---

## 🛠️ Scripts Disponibles

```json
{
  "scripts": {
    "basic": "node index-basic.js",
    "scaling": "node index-scaling.js",
    "advanced": "node index-advanced.js",
    "dev": "node --watch index-basic.js"
  }
}
```

---

## 📖 Referencias Adicionales

- [BullMQ Documentation](https://docs.bullmq.io/)
- [ioredis Documentation](https://github.com/luin/ioredis)
- [Valkey vs Redis](https://valkey.io/)
- [Redis Best Practices](https://redis.io/docs/manual/programming/)

---

## 🎓 Checklist de Aprendizaje

### Nivel 1 - ✅ Completo cuando:

- [ ] Entiendo la diferencia caché vs message broker
- [ ] Sé por qué `maxRetriesPerRequest: null` es importante
- [ ] Puedo crear y procesar jobs básicos
- [ ] Entiendo el flujo completo: HTTP → Caché → Cola → Worker

### Nivel 2 - ✅ Completo cuando:

- [ ] Entiendo cómo BullMQ distribuye carga
- [ ] Puedo configurar múltiples workers
- [ ] Sé cómo funciona `concurrency` en workers
- [ ] Puedo hacer stress testing del sistema

### Nivel 3 - ✅ Completo cuando:

- [ ] Entiendo los tipos de backoff (fixed, exponential)
- [ ] Sé implementar Dead Letter Queue
- [ ] Puedo reintentar jobs manualmente
- [ ] Entiendo cómo detectar stalled jobs

---

## 🤝 Contribuciones

¡Este tutorial es educativo! Si encuentras errores o mejoras:

1. Crea un issue describiendo el problema
2. Envía un PR con tus mejoras
3. Comparte tu experiencia de aprendizaje

---

**¡Feliz aprendizaje con BullMQ y Valkey!** 🚀
