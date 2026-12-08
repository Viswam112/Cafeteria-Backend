-- CreateTable
CREATE TABLE "counter_status" (
    "id" BIGSERIAL NOT NULL,
    "message_id" UUID NOT NULL,
    "device_id" VARCHAR(128),
    "counter" VARCHAR(64) NOT NULL,
    "queue_count" INTEGER,
    "status" VARCHAR(128),
    "recorded_at" TIMESTAMPTZ(3) NOT NULL,

    CONSTRAINT "counter_status_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "cafeteria_occupancy" (
    "message_id" UUID NOT NULL,
    "device_id" VARCHAR(128),
    "total_occupancy" INTEGER NOT NULL,
    "recorded_at" TIMESTAMPTZ(3) NOT NULL,

    CONSTRAINT "cafeteria_occupancy_pkey" PRIMARY KEY ("message_id")
);

-- CreateTable
CREATE TABLE "entrance_counts" (
    "id" BIGSERIAL NOT NULL,
    "message_id" UUID NOT NULL,
    "device_id" VARCHAR(128),
    "entrance" VARCHAR(64) NOT NULL,
    "count_in" INTEGER,
    "count_out" INTEGER,
    "recorded_at" TIMESTAMPTZ(3) NOT NULL,

    CONSTRAINT "entrance_counts_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE INDEX "counter_status_counter_recorded_at_idx" ON "counter_status"("counter", "recorded_at" DESC);

-- CreateIndex
CREATE INDEX "counter_status_recorded_at_idx" ON "counter_status"("recorded_at" DESC);

-- CreateIndex
CREATE INDEX "counter_status_message_id_idx" ON "counter_status"("message_id");

-- CreateIndex
CREATE INDEX "cafeteria_occupancy_recorded_at_idx" ON "cafeteria_occupancy"("recorded_at" DESC);

-- CreateIndex
CREATE INDEX "entrance_counts_entrance_recorded_at_idx" ON "entrance_counts"("entrance", "recorded_at" DESC);

-- CreateIndex
CREATE INDEX "entrance_counts_recorded_at_idx" ON "entrance_counts"("recorded_at" DESC);

-- CreateIndex
CREATE INDEX "entrance_counts_message_id_idx" ON "entrance_counts"("message_id");

-- AddForeignKey
ALTER TABLE "counter_status" ADD CONSTRAINT "counter_status_message_id_fkey" FOREIGN KEY ("message_id") REFERENCES "mqtt_messages"("id") ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "cafeteria_occupancy" ADD CONSTRAINT "cafeteria_occupancy_message_id_fkey" FOREIGN KEY ("message_id") REFERENCES "mqtt_messages"("id") ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "entrance_counts" ADD CONSTRAINT "entrance_counts_message_id_fkey" FOREIGN KEY ("message_id") REFERENCES "mqtt_messages"("id") ON DELETE CASCADE ON UPDATE CASCADE;


-- Backfill from messages stored before these tables existed
INSERT INTO "counter_status" ("message_id", "device_id", "counter", "queue_count", "status", "recorded_at")
SELECT m."id", m."device_id", left(left(q.key, -1), 64),
       CASE WHEN jsonb_typeof(q.value) = 'number' THEN round((q.value #>> '{}')::numeric)::int END,
       left(m."payload" ->> (left(q.key, -1) || 'T'), 128),
       COALESCE(m."device_timestamp", m."received_at")
FROM "mqtt_messages" m
CROSS JOIN LATERAL jsonb_each(m."payload") q
WHERE jsonb_typeof(m."payload") = 'object'
  AND m."device_id" IS NOT NULL
  AND m."processing_status" IN ('processed', 'processed_with_warnings')
  AND length(q.key) >= 2 AND right(q.key, 1) = 'Q'
  AND m."payload" ? (left(q.key, -1) || 'T');

INSERT INTO "cafeteria_occupancy" ("message_id", "device_id", "total_occupancy", "recorded_at")
SELECT m."id", m."device_id", round((m."payload" ->> 'Total_Occupancy')::numeric)::int,
       COALESCE(m."device_timestamp", m."received_at")
FROM "mqtt_messages" m
WHERE jsonb_typeof(m."payload") = 'object'
  AND m."device_id" IS NOT NULL
  AND m."processing_status" IN ('processed', 'processed_with_warnings')
  AND jsonb_typeof(m."payload" -> 'Total_Occupancy') = 'number';

INSERT INTO "entrance_counts" ("message_id", "device_id", "entrance", "count_in", "count_out", "recorded_at")
SELECT m."id", m."device_id", left(regexp_replace(e.key, '_(in|out)$', '', 'i'), 64),
       max(CASE WHEN lower(e.key) LIKE '%\_in' THEN round((e.value #>> '{}')::numeric)::int END),
       max(CASE WHEN lower(e.key) LIKE '%\_out' THEN round((e.value #>> '{}')::numeric)::int END),
       COALESCE(m."device_timestamp", m."received_at")
FROM "mqtt_messages" m
CROSS JOIN LATERAL jsonb_each(m."payload") e
WHERE jsonb_typeof(m."payload") = 'object'
  AND m."device_id" IS NOT NULL
  AND m."processing_status" IN ('processed', 'processed_with_warnings')
  AND jsonb_typeof(m."payload" -> 'Total_Occupancy') = 'number'
  AND e.key ~* '^.+_(in|out)$' AND jsonb_typeof(e.value) = 'number'
GROUP BY m."id", m."device_id", 3, COALESCE(m."device_timestamp", m."received_at");
