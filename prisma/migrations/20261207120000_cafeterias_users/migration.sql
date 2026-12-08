-- CreateTable
CREATE TABLE "cafeterias" (
    "id" UUID NOT NULL,
    "name" VARCHAR(255) NOT NULL,
    "location" VARCHAR(255) NOT NULL DEFAULT '',
    "total_seats" INTEGER NOT NULL,
    "device_id" VARCHAR(128),
    "config" JSONB NOT NULL DEFAULT '{}',
    "created_by" VARCHAR(255),
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updated_at" TIMESTAMPTZ(3) NOT NULL,

    CONSTRAINT "cafeterias_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "users" (
    "id" UUID NOT NULL,
    "email" VARCHAR(320) NOT NULL,
    "name" VARCHAR(255) NOT NULL,
    "password_hash" VARCHAR(255) NOT NULL,
    "role" VARCHAR(16) NOT NULL DEFAULT 'viewer',
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "last_login_at" TIMESTAMPTZ(3),

    CONSTRAINT "users_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE INDEX "cafeterias_device_id_idx" ON "cafeterias"("device_id");

-- CreateIndex
CREATE UNIQUE INDEX "users_email_key" ON "users"("email");

-- CreateIndex
CREATE INDEX "counter_status_device_id_recorded_at_idx" ON "counter_status"("device_id", "recorded_at" DESC);

-- CreateIndex
CREATE INDEX "cafeteria_occupancy_device_id_recorded_at_idx" ON "cafeteria_occupancy"("device_id", "recorded_at" DESC);

-- CreateIndex
CREATE INDEX "entrance_counts_device_id_entrance_recorded_at_idx" ON "entrance_counts"("device_id", "entrance", "recorded_at" DESC);
