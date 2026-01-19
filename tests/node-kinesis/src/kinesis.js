const {
  KinesisClient,
  PutRecordsCommand,
  DescribeStreamSummaryCommand,
  CreateStreamCommand,
} = require("@aws-sdk/client-kinesis");

const { NodeHttpHandler } = require("@smithy/node-http-handler");
const http = require("http");

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function createKinesisClient() {
  return new KinesisClient({
    region: process.env.AWS_REGION || "us-east-1",
    endpoint: process.env.KINESIS_ENDPOINT, // ✅ http://127.0.0.1:4567
    credentials: {
      accessKeyId: process.env.AWS_ACCESS_KEY_ID || "test",
      secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || "test",
    },

    // ✅ Critical: prevents HTTP/2 nonsense
    requestHandler: new NodeHttpHandler({
      httpAgent: new http.Agent({ keepAlive: true, maxSockets: 50 }),
    }),
  });
}

async function ensureStreamExists(kinesis, streamName, shardCount = 1) {
  try {
    const desc = await kinesis.send(
      new DescribeStreamSummaryCommand({ StreamName: streamName })
    );
    const status = desc?.StreamDescriptionSummary?.StreamStatus;

    if (status === "ACTIVE") return { existed: true, status };
    await waitForStreamActive(kinesis, streamName);
    return { existed: true, status };
  } catch (err) {
    if (err?.name === "ResourceNotFoundException") {
      await kinesis.send(
        new CreateStreamCommand({
          StreamName: streamName,
          ShardCount: shardCount,
        })
      );
      await waitForStreamActive(kinesis, streamName);
      return { existed: false, status: "CREATED" };
    }
    throw err;
  }
}

async function waitForStreamActive(kinesis, streamName, timeoutMs = 60_000) {
  const start = Date.now();
  while (true) {
    const desc = await kinesis.send(
      new DescribeStreamSummaryCommand({ StreamName: streamName })
    );
    const status = desc?.StreamDescriptionSummary?.StreamStatus;

    if (status === "ACTIVE") return true;

    if (Date.now() - start > timeoutMs) {
      throw new Error(
        `Timeout waiting for stream "${streamName}" to become ACTIVE (last status: ${status})`
      );
    }
    await sleep(800);
  }
}

async function putBatch(kinesis, streamName, records) {
  const cmd = new PutRecordsCommand({
    StreamName: streamName,
    Records: records.map((r) => ({
      PartitionKey: String(r.partitionKey),
      Data: Buffer.from(r.data),
    })),
  });

  const res = await kinesis.send(cmd);

  const failed = [];
  (res.Records || []).forEach((rec, idx) => {
    if (rec.ErrorCode) {
      failed.push({
        original: records[idx],
        errorCode: rec.ErrorCode,
        errorMessage: rec.ErrorMessage,
      });
    }
  });

  return { failedCount: res.FailedRecordCount || 0, failed };
}

module.exports = {
  createKinesisClient,
  ensureStreamExists,
  putBatch,
};
