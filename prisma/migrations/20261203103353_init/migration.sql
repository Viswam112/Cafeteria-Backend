-- CreateTable
CREATE TABLE "mqtt_messages" (
    "id" UUID NOT NULL,
    "topic" TEXT NOT NULL,
    "device_id" TEXT,
    "payload" JSONB,
    "raw_payload" TEXT NOT NULL,
    "raw_encoding" VARCHAR(16) NOT NULL DEFAULT 'utf8',
    "payload_format" VARCHAR(16) NOT NULL,
    "payload_size" INTEGER NOT NULL,
    "message_type" VARCHAR(128),
    "qos" SMALLINT NOT NULL,
    "retained" BOOLEAN NOT NULL DEFAULT false,
    "received_at" TIMESTAMPTZ(3) NOT NULL,
    "device_timestamp" TIMESTAMPTZ(3),
    "processing_status" VARCHAR(32) NOT NULL,
    "processing_error" TEXT,
    "dedup_key" VARCHAR(64),
    "persist_attempts" INTEGER NOT NULL DEFAULT 1,
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "mqtt_messages_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "devices" (
    "id" UUID NOT NULL,
    "device_id" VARCHAR(128) NOT NULL,
    "device_name" VARCHAR(255),
    "device_type" VARCHAR(128),
    "last_seen_at" TIMESTAMPTZ(3),
    "connection_status" VARCHAR(32) NOT NULL DEFAULT 'unknown',
    "authorized" BOOLEAN NOT NULL DEFAULT false,
    "registration_source" VARCHAR(16) NOT NULL DEFAULT 'discovered',
    "metadata" JSONB NOT NULL DEFAULT '{}',
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updated_at" TIMESTAMPTZ(3) NOT NULL,

    CONSTRAINT "devices_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "device_telemetry" (
    "id" UUID NOT NULL,
    "device_id" VARCHAR(128) NOT NULL,
    "message_id" UUID NOT NULL,
    "temperature" DOUBLE PRECISION,
    "humidity" DOUBLE PRECISION,
    "latitude" DOUBLE PRECISION,
    "longitude" DOUBLE PRECISION,
    "speed" DOUBLE PRECISION,
    "battery_level" DOUBLE PRECISION,
    "additional_data" JSONB NOT NULL DEFAULT '{}',
    "recorded_at" TIMESTAMPTZ(3) NOT NULL,
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "device_telemetry_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "mqtt_subscriptions" (
    "id" UUID NOT NULL,
    "topic" TEXT NOT NULL,
    "qos" SMALLINT NOT NULL DEFAULT 1,
    "enabled" BOOLEAN NOT NULL DEFAULT true,
    "created_by" VARCHAR(255),
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updated_at" TIMESTAMPTZ(3) NOT NULL,

    CONSTRAINT "mqtt_subscriptions_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE UNIQUE INDEX "mqtt_messages_dedup_key_key" ON "mqtt_messages"("dedup_key");

-- CreateIndex
CREATE INDEX "mqtt_messages_device_id_received_at_idx" ON "mqtt_messages"("device_id", "received_at" DESC);

-- CreateIndex
CREATE INDEX "mqtt_messages_topic_received_at_idx" ON "mqtt_messages"("topic", "received_at" DESC);

-- CreateIndex
CREATE INDEX "mqtt_messages_received_at_idx" ON "mqtt_messages"("received_at" DESC);

-- CreateIndex
CREATE INDEX "mqtt_messages_device_timestamp_idx" ON "mqtt_messages"("device_timestamp");

-- CreateIndex
CREATE INDEX "mqtt_messages_status_received_at_idx" ON "mqtt_messages"("processing_status", "received_at" DESC);

-- CreateIndex
CREATE UNIQUE INDEX "devices_device_id_key" ON "devices"("device_id");

-- CreateIndex
CREATE INDEX "devices_last_seen_at_idx" ON "devices"("last_seen_at" DESC);

-- CreateIndex
CREATE INDEX "devices_authorized_idx" ON "devices"("authorized");

-- CreateIndex
CREATE INDEX "device_telemetry_device_id_recorded_at_idx" ON "device_telemetry"("device_id", "recorded_at" DESC);

-- CreateIndex
CREATE INDEX "device_telemetry_message_id_idx" ON "device_telemetry"("message_id");

-- CreateIndex
CREATE INDEX "device_telemetry_recorded_at_idx" ON "device_telemetry"("recorded_at" DESC);

-- CreateIndex
CREATE UNIQUE INDEX "mqtt_subscriptions_topic_key" ON "mqtt_subscriptions"("topic");

-- AddForeignKey
ALTER TABLE "device_telemetry" ADD CONSTRAINT "device_telemetry_message_id_fkey" FOREIGN KEY ("message_id") REFERENCES "mqtt_messages"("id") ON DELETE CASCADE ON UPDATE CASCADE;
