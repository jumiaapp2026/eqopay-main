const express = require("express");
const axios = require("axios");
const crypto = require("crypto");
const path = require("path");
const { loadNumberedProfiles, NumberedProfileRotator } = require("./profiles");

const app = express();
app.use(express.json({ limit: "2mb" }));
app.use(express.static(path.join(__dirname, "public")));

const PORT = Number(process.env.PORT || 3000);
const BASE_URL = process.env.EQOPAY_BASE_URL || "https://api.eqopay.co.ke";
const RATE_LIMIT_MS = Math.max(3000, Number(process.env.RATE_LIMIT_MS || 3000));
const ROTATE_EVERY = Math.max(1, Number(process.env.ROTATE_EVERY_N_REQUESTS || 5));
const MAX_BATCH_SIZE = Math.max(1, Number(process.env.MAX_BATCH_SIZE || 10000));

function log(level, event, meta = {}) {
  const line = JSON.stringify({
    ts: new Date().toISOString(),
    level,
    event,
    ...meta,
  });
  if (level === "error") {
    console.error(line);
  } else {
    console.log(line);
  }
}

const profiles = loadNumberedProfiles(process.env);
const rotator = new NumberedProfileRotator(profiles, ROTATE_EVERY);

const client = axios.create({
  baseURL: BASE_URL,
  timeout: 20000,
  headers: { "Content-Type": "application/json" },
});

function normalizePhone(raw) {
  const digits = String(raw || "").replace(/\D/g, "");
  if (digits.startsWith("254") && digits.length === 12) return digits;
  if (digits.startsWith("0") && digits.length === 10) return `254${digits.slice(1)}`;
  if (digits.length === 9) return `254${digits}`;
  return null;
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const jobs = new Map();
const queue = [];
let workerRunning = false;
let lastRequestStartedAt = 0;

async function sendStkPush({ jobId, index, total, phone, amount, reference }) {
  const step = rotator.acquire();

  if (step.rotated) {
    log("info", "slot_rotated", {
      jobId,
      index,
      total,
      fromSlot: step.fromSlot,
      toSlot: step.toSlot,
      rotateEvery: ROTATE_EVERY,
    });
  }

  const payload = {
    api_key: step.profile.apiKey,
    email: step.profile.email,
    amount: String(amount),
    msisdn: phone,
    reference,
  };

  log("info", "stk_request_start", {
    jobId,
    index,
    total,
    phone,
    amount,
    reference,
    slot: step.profile.slot,
    requestNumberInSlot: step.requestNumberInSlot,
  });

  const { data } = await client.post("/v1/stkpush", payload);
  const ok = String(data?.ResponseCode) === "0";

  if (!ok) {
    const err = new Error(data?.message || data?.ResponseDescription || "STK Push rejected");
    err.apiResponse = data;
    err.slot = step.profile.slot;
    throw err;
  }

  log("info", "stk_request_success", {
    jobId,
    index,
    total,
    phone,
    reference,
    slot: step.profile.slot,
    requestNumberInSlot: step.requestNumberInSlot,
    requestId: data?.transaction_request_id || null,
  });

  return { data, slot: step.profile.slot };
}

async function processQueue() {
  if (workerRunning) return;
  workerRunning = true;

  try {
    while (queue.length > 0) {
      const task = queue.shift();
      const job = jobs.get(task.jobId);
      if (!job) continue;

      const elapsed = Date.now() - lastRequestStartedAt;
      const waitMs = Math.max(0, RATE_LIMIT_MS - elapsed);

      if (waitMs > 0) {
        log("info", "rate_limit_wait", {
          jobId: task.jobId,
          index: task.index,
          total: task.total,
          phone: task.phone,
          waitMs,
        });
        await sleep(waitMs);
      }

      lastRequestStartedAt = Date.now();
      task.item.status = "sending";
      task.item.updatedAt = new Date().toISOString();

      try {
        const { data, slot } = await sendStkPush(task);
        task.item.status = "sent";
        task.item.slot = slot;
        task.item.requestId = data.transaction_request_id || null;
        task.item.message = data.message || "Prompt sent";
        job.sent += 1;
      } catch (err) {
        const details = err.response?.data || err.apiResponse || err.message;
        task.item.status = "failed";
        task.item.slot = err.slot || rotator.current().slot;
        task.item.error = typeof details === "string" ? details : JSON.stringify(details);
        job.failed += 1;

        log("error", "stk_request_failed", {
          jobId: task.jobId,
          index: task.index,
          total: task.total,
          phone: task.phone,
          reference: task.reference,
          slot: task.item.slot,
          error: details,
        });
      }

      task.item.updatedAt = new Date().toISOString();
      job.completed += 1;

      if (job.completed >= job.total) {
        job.status = "completed";
        job.finishedAt = new Date().toISOString();
        log("info", "job_completed", {
          jobId: job.id,
          total: job.total,
          sent: job.sent,
          failed: job.failed,
        });
      }
    }
  } finally {
    workerRunning = false;
  }
}

app.get("/healthz", (_req, res) => {
  res.status(200).json({
    ok: true,
    queueDepth: queue.length,
    rateLimitMs: RATE_LIMIT_MS,
    rotateEvery: ROTATE_EVERY,
    maxBatchSize: MAX_BATCH_SIZE,
    profileCount: profiles.length,
    activeSlot: rotator.current().slot,
  });
});

app.post("/api/batch", (req, res) => {
  const { phones, amount, referencePrefix = "BOT" } = req.body || {};

  const numericAmount = Number(amount);
  if (!Number.isFinite(numericAmount) || numericAmount <= 0) {
    return res.status(400).json({ error: "Amount must be a positive number." });
  }

  const rawList = Array.isArray(phones)
    ? phones
    : String(phones || "")
        .split(/[\s,;]+/)
        .map((s) => s.trim())
        .filter(Boolean);

  if (rawList.length === 0) {
    return res.status(400).json({ error: "Provide at least one phone number." });
  }
  if (rawList.length > MAX_BATCH_SIZE) {
    return res.status(400).json({ error: `Maximum ${MAX_BATCH_SIZE} numbers per batch.` });
  }

  const jobId = crypto.randomUUID().slice(0, 8);
  const items = [];
  let invalidCount = 0;

  rawList.forEach((raw, idx) => {
    const normalized = normalizePhone(raw);
    const reference = `${String(referencePrefix || "BOT").replace(/[^a-zA-Z0-9_-]/g, "")}-${jobId}-${idx + 1}`;

    if (!normalized) {
      invalidCount += 1;
      items.push({
        index: idx + 1,
        rawPhone: raw,
        phone: null,
        slot: null,
        reference,
        status: "invalid",
        error: "Invalid Kenyan MSISDN format",
        updatedAt: new Date().toISOString(),
      });
      log("error", "invalid_phone", { jobId, index: idx + 1, rawPhone: raw });
      return;
    }

    const item = {
      index: idx + 1,
      rawPhone: raw,
      phone: normalized,
      slot: null,
      reference,
      status: "queued",
      requestId: null,
      message: null,
      error: null,
      updatedAt: new Date().toISOString(),
    };
    items.push(item);

    queue.push({
      jobId,
      index: idx + 1,
      total: rawList.length,
      phone: normalized,
      amount: numericAmount,
      reference,
      item,
    });
  });

  const job = {
    id: jobId,
    amount: numericAmount,
    total: rawList.length,
    completed: invalidCount,
    sent: 0,
    failed: invalidCount,
    status: invalidCount === rawList.length ? "completed" : "running",
    createdAt: new Date().toISOString(),
    finishedAt: invalidCount === rawList.length ? new Date().toISOString() : null,
    items,
  };

  jobs.set(jobId, job);
  log("info", "job_queued", {
    jobId,
    total: job.total,
    invalidCount,
    rateLimitMs: RATE_LIMIT_MS,
    rotateEvery: ROTATE_EVERY,
  });

  processQueue().catch((err) => {
    log("error", "queue_worker_crash", { error: err.message });
  });

  const { items: _allItems, ...summary } = job;
  return res.status(202).json({
    jobId,
    rateLimitMs: RATE_LIMIT_MS,
    rotateEvery: ROTATE_EVERY,
    maxBatchSize: MAX_BATCH_SIZE,
    job: {
      ...summary,
      items: items.slice(0, 200),
      totalItems: items.length,
      offset: 0,
      limit: 200,
    },
  });
});

app.get("/api/jobs/:id", (req, res) => {
  const job = jobs.get(req.params.id);
  if (!job) return res.status(404).json({ error: "Job not found" });

  const offset = Math.max(0, Number(req.query.offset || 0));
  const limit = Math.min(500, Math.max(0, Number(req.query.limit || 200)));

  const { items, ...summary } = job;
  return res.json({
    job: {
      ...summary,
      items: items.slice(offset, offset + limit),
      totalItems: items.length,
      offset,
      limit,
    },
    queueDepth: queue.length,
  });
});

app.listen(PORT, "0.0.0.0", () => {
  log("info", "server_started", {
    port: PORT,
    baseUrl: BASE_URL,
    rateLimitMs: RATE_LIMIT_MS,
    rotateEvery: ROTATE_EVERY,
    maxBatchSize: MAX_BATCH_SIZE,
    slotsLoaded: profiles.map((p) => p.slot),
  });
});
