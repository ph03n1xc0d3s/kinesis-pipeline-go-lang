require("dotenv").config();
const express = require("express");
const pino = require("pino");

const { createPgPool } = require("./db");
const { createKinesisClient, ensureStreamExists } = require("./kinesis");
const { replayDevicePayloads } = require("./replay");

const logger = pino({
    transport: { target: "pino-pretty" },
});

const app = express();
app.use(express.json({ limit: "5mb" }));

const pg = createPgPool();
const kinesis = createKinesisClient();

// ✅ Ensure stream exists on boot
(async () => {
    const streamName = process.env.KINESIS_STREAM_NAME;
    const shardCount = Number(process.env.KINESIS_SHARD_COUNT || 1);

    if (!streamName) {
        throw new Error("KINESIS_STREAM_NAME is missing in .env");
    }

    const result = await ensureStreamExists(kinesis, streamName, shardCount);
    logger.info(
        { streamName, ...result },
        `Kinesis stream ready: ${streamName}`
    );
})().catch((e) => {
    logger.error(e, "Failed to ensure Kinesis stream exists");
    process.exit(1);
});

app.get("/health", async (req, res) => {
    try {
        await pg.query("SELECT 1");
        res.json({ ok: true });
    } catch (e) {
        res.status(500).json({ ok: false, error: e.message });
    }
});

/**
 * POST /replay
 * {
 *   "device_id": 90139,
 *   "from_id": 0,
 *   "limit": 1000
 * }
 */
app.post("/replay", async (req, res) => {
    const deviceId = req.body.device_id;
    const fromId = req.body.from_id ?? null;
    const limit = Number(req.body.limit || 1000);

    if (!deviceId) {
        return res.status(400).json({ error: "device_id is required" });
    }

    try {
        const streamName = process.env.KINESIS_STREAM_NAME;
        const batchSize = Number(process.env.KINESIS_BATCH_SIZE || 100);
        const maxRetries = Number(process.env.MAX_RETRIES || 4);

        const result = await replayDevicePayloads({
            pg,
            kinesis,
            deviceId,
            streamName,
            limit,
            batchSize,
            maxRetries,
            fromId,
        });

        res.json({ ok: true, device_id: deviceId, ...result });
    } catch (e) {
        logger.error(e, "Replay failed");
        res.status(500).json({
            ok: false,
            error: e.message,
            failedRecordsSample: e.failedRecords?.slice?.(0, 3) || null,
        });
    }
});

const port = Number(process.env.PORT || 8088);
app.listen(port, () => logger.info(`Replay server running on :${port}`));
