const { putBatch } = require("./kinesis");

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function replayDevicePayloads({
  pg,
  kinesis,
  deviceId,
  tableName = "tracker_payload",
  idColumn = "id",
  deviceColumn = "device_id",
  payloadColumn = "payload",
  orderColumn = "created_at",
  streamName,
  limit = 1000,
  batchSize = 100,
  maxRetries = 4,
  fromId = null,
}) {
  let sent = 0;
  let lastId = fromId;

  while (true) {
    // Cursor pagination is safer than OFFSET for huge tables
    const query = `
      SELECT ${idColumn} AS id,
             ${deviceColumn} AS device_id,
             ${payloadColumn} AS payload,
             ${orderColumn} AS created_at
      FROM ${tableName}
      WHERE ${deviceColumn} = $1
        ${lastId ? `AND ${idColumn} > $2` : ""}
      ORDER BY ${idColumn} ASC
      LIMIT ${lastId ? "$3" : "$2"}
    `;

    const params = lastId ? [deviceId, lastId, limit] : [deviceId, limit];

    const { rows } = await pg.query(query, params);

    if (!rows.length) break;

    // Send to Kinesis in batches
    for (let i = 0; i < rows.length; i += batchSize) {
      const chunk = rows.slice(i, i + batchSize);

      const records = chunk.map((r) => ({
        partitionKey: deviceId,
        data: JSON.stringify({
          device_id: r.device_id,
          payload_id: r.id,
          created_at: r.created_at,
          payload: r.payload,
          vendor: 'concox'
        }),
      }));

      // retry only failures
      let attempt = 0;
      let pending = records;

      while (pending.length) {
        const result = await putBatch(kinesis, streamName, pending);

        if (!result.failedCount) {
          sent += pending.length;
          break;
        }

        attempt += 1;

        if (attempt > maxRetries) {
          const err = new Error(
            `Kinesis PutRecords failed after ${maxRetries} retries. Failed=${result.failed.length}`
          );
          err.failedRecords = result.failed;
          throw err;
        }

        // only retry failed ones
        pending = result.failed.map((x) => x.original);

        const backoff = Math.min(2000 * 2 ** attempt, 15000);
        await sleep(backoff);
      }
    }

    lastId = rows[rows.length - 1].id;
  }

  return { sent, lastId };
}

module.exports = { replayDevicePayloads };
