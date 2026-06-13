import Redis from "ioredis";

const redis = new Redis(process.env.REDIS_URL ?? "redis://localhost:6379");

const QUEUE = "mini";

const colors = {
  reset: "\x1b[0m",
  dim: "\x1b[2m",
  cyan: "\x1b[36m",
  green: "\x1b[32m",
  yellow: "\x1b[33m",
  red: "\x1b[31m",
};

type LogLevel = "INFO" | "ADD" | "READY" | "RUN" | "WAKE" | "WARN";

function formatTime(timestamp = Date.now()) {
  return new Date(timestamp).toISOString().slice(11, 23);
}

function formatDuration(ms: number) {
  if (ms < 1000) return `${ms}ms`;
  return `${(ms / 1000).toFixed(ms % 1000 === 0 ? 0 : 1)}s`;
}

function shortId(jobId: string) {
  const [timestamp = jobId, random = ""] = jobId.split("-");
  return `${timestamp.slice(-6)}-${random.slice(0, 6)}`;
}

function log(level: LogLevel, message: string, details?: unknown) {
  const levelColor = {
    INFO: colors.cyan,
    ADD: colors.green,
    READY: colors.yellow,
    RUN: colors.cyan,
    WAKE: colors.yellow,
    WARN: colors.red,
  }[level];

  const prefix =
    `${colors.dim}${formatTime()}${colors.reset} ` +
    `${levelColor}${level.padEnd(5)}${colors.reset}`;

  if (details === undefined) {
    console.log(`${prefix} ${message}`);
    return;
  }

  console.log(`${prefix} ${message}`, details);
}

const keys = {
  delayed: `queue:${QUEUE}:delayed`, // ZSET
  wait: `queue:${QUEUE}:wait`, // LIST
  jobs: `queue:${QUEUE}:jobs`, // HASH jobId -> JSON
  marker: `queue:${QUEUE}:marker`, // STRING next due timestamp
  markerNotify: `queue:${QUEUE}:marker:notify`, // LIST wake-up signal
  seq: `queue:${QUEUE}:seq`, // INCR sequence
};

const addDelayedJobLua = `
-- KEYS[1] delayed zset
-- KEYS[2] jobs hash
-- KEYS[3] marker string
-- KEYS[4] marker notify list
-- KEYS[5] seq key

-- ARGV[1] jobId
-- ARGV[2] jobJson
-- ARGV[3] dueAtMs

local delayedKey = KEYS[1]
local jobsKey = KEYS[2]
local markerKey = KEYS[3]
local markerNotifyKey = KEYS[4]
local seqKey = KEYS[5]

local jobId = ARGV[1]
local jobJson = ARGV[2]
local dueAtMs = tonumber(ARGV[3])

-- 12-bit ordering, mirip ide BullMQ.
-- Kalau banyak job punya dueAtMs yang sama, sequence menjaga urutan relatif.
local seq = redis.call("INCR", seqKey)
local order = seq % 4096
local score = dueAtMs * 4096 + order

redis.call("HSET", jobsKey, jobId, jobJson)
redis.call("ZADD", delayedKey, score, jobId)

-- Marker: simpan timestamp delayed job paling awal.
-- Kalau job baru ini lebih cepat dari marker lama, bangunkan worker.
local oldMarker = redis.call("GET", markerKey)

if oldMarker == false or dueAtMs < tonumber(oldMarker) then
  redis.call("SET", markerKey, dueAtMs)
  redis.call("LPUSH", markerNotifyKey, tostring(dueAtMs))
  return { jobId, tostring(score), tostring(dueAtMs), "marker-updated" }
end

return { jobId, tostring(score), tostring(dueAtMs), "marker-unchanged" }
`;

const promoteDelayedJobsLua = `
-- KEYS[1] delayed zset
-- KEYS[2] wait list
-- KEYS[3] marker string

-- ARGV[1] nowMs
-- ARGV[2] batchSize

local delayedKey = KEYS[1]
local waitKey = KEYS[2]
local markerKey = KEYS[3]

local nowMs = tonumber(ARGV[1])
local batchSize = tonumber(ARGV[2])

-- Karena score = dueAtMs * 4096 + order,
-- maka semua job dengan dueAtMs <= nowMs punya score <= nowMs * 4096 + 4095
local maxScore = nowMs * 4096 + 4095

local jobIds = redis.call(
  "ZRANGEBYSCORE",
  delayedKey,
  "-inf",
  maxScore,
  "LIMIT",
  0,
  batchSize
)

for _, jobId in ipairs(jobIds) do
  redis.call("ZREM", delayedKey, jobId)

  -- Masukkan ke waiting queue.
  -- Worker nanti ambil dari kanan pakai BRPOP.
  redis.call("LPUSH", waitKey, jobId)
end

-- Update marker berikutnya.
local nextDelayed = redis.call("ZRANGE", delayedKey, 0, 0, "WITHSCORES")

if nextDelayed[1] ~= nil then
  local nextScore = tonumber(nextDelayed[2])
  local nextDueAtMs = math.floor(nextScore / 4096)
  redis.call("SET", markerKey, nextDueAtMs)
else
  redis.call("DEL", markerKey)
end

return jobIds
`;

async function addDelayedJob(name: string, data: unknown, delayMs: number) {
  const jobId = `${Date.now()}-${Math.random().toString(16).slice(2)}`;
  const dueAtMs = Date.now() + delayMs;

  const job = {
    id: jobId,
    name,
    data,
    delayMs,
    dueAtMs,
    createdAt: Date.now(),
  };

  const result = await redis.eval(
    addDelayedJobLua,
    5,
    keys.delayed,
    keys.jobs,
    keys.marker,
    keys.markerNotify,
    keys.seq,
    jobId,
    JSON.stringify(job),
    String(dueAtMs),
  );

  const markerStatus = (result as string[])[3];
  log(
    "ADD",
    `${name} (${shortId(jobId)}) delayed ${formatDuration(delayMs)}`,
    {
      dueAt: formatTime(dueAtMs),
      marker: markerStatus === "marker-updated" ? "updated" : "unchanged",
      data,
    },
  );

  return job;
}

async function addImmediateJob(name: string, data: unknown) {
  const jobId = `${Date.now()}-${Math.random().toString(16).slice(2)}`;

  const job = {
    id: jobId,
    name,
    data,
    createdAt: Date.now(),
  };

  await redis.hset(keys.jobs, jobId, JSON.stringify(job));
  await redis.lpush(keys.wait, jobId);

  log("ADD", `${name} (${shortId(jobId)}) immediate`, { data });

  return job;
}

async function promoteDelayedJobs(batchSize = 100) {
  const promotedJobIds = (await redis.eval(
    promoteDelayedJobsLua,
    3,
    keys.delayed,
    keys.wait,
    keys.marker,
    String(Date.now()),
    String(batchSize),
  )) as string[];

  if (promotedJobIds.length > 0) {
    log(
      "READY",
      `${promotedJobIds.length} delayed job(s) moved to wait queue`,
      promotedJobIds.map(shortId),
    );
  }

  return promotedJobIds;
}

async function getNextDueAtMs() {
  const marker = await redis.get(keys.marker);
  return marker ? Number(marker) : null;
}

async function readJob(jobId: string) {
  const raw = await redis.hget(keys.jobs, jobId);

  if (!raw) {
    return null;
  }

  return JSON.parse(raw);
}

async function processJob(jobId: string) {
  const job = await readJob(jobId);

  if (!job) {
    log("WARN", `job not found (${shortId(jobId)})`);
    return;
  }

  log("RUN", `${job.name} (${shortId(job.id)})`, {
    data: job.data,
    delayedBy: job.dueAtMs
      ? formatDuration(Math.max(Date.now() - job.dueAtMs, 0))
      : undefined,
  });

  await redis.hdel(keys.jobs, jobId);
}

async function workerLoop() {
  log("INFO", `worker started for queue "${QUEUE}"`);

  while (true) {
    await promoteDelayedJobs();

    const nextDueAtMs = await getNextDueAtMs();
    const now = Date.now();

    let timeoutSeconds = 0;

    if (nextDueAtMs === null) {
      // Tidak ada delayed job. Tunggu sampai ada job biasa atau marker baru.
      timeoutSeconds = 0;
    } else {
      const sleepMs = Math.max(nextDueAtMs - now, 0);

      if (sleepMs === 0) {
        continue;
      }

      timeoutSeconds = Math.max(1, Math.ceil(sleepMs / 1000));
    }

    const result = await redis.brpop(
      keys.wait,
      keys.markerNotify,
      timeoutSeconds,
    );

    if (!result) {
      // Timeout. Berarti waktu delayed job terdekat kemungkinan sudah sampai.
      continue;
    }

    const [listKey, value] = result;

    if (listKey === keys.wait) {
      await processJob(value);
      continue;
    }

    if (listKey === keys.markerNotify) {
      // Ada delayed job baru yang mungkin lebih cepat.
      // Jangan proses value-nya. Cukup loop lagi untuk recalculate marker.
      log("WAKE", `earlier delayed job scheduled for ${formatTime(Number(value))}`);
      continue;
    }
  }
}

async function demo() {
  await redis.del(
    keys.delayed,
    keys.wait,
    keys.jobs,
    keys.marker,
    keys.markerNotify,
    keys.seq,
  );

  await addDelayedJob("send-email", { to: "rick@example.com" }, 5000);
  await addDelayedJob("charge-invoice", { invoiceId: "INV-001" }, 2000);
  await addDelayedJob("expire-session", { sessionId: "S-123" }, 8000);

  await addImmediateJob("normal-job", { hello: "world" });

  await workerLoop();
}

demo().catch((error) => {
  log("WARN", "worker stopped with an error", error);
  process.exit(1);
});
