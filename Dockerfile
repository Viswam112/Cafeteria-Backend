# syntax=docker/dockerfile:1
FROM node:22-bookworm-slim AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY tsconfig.json tsconfig.build.json prisma.config.ts ./
COPY prisma ./prisma
COPY src ./src
RUN npm run build && npm prune --omit=dev

FROM node:22-bookworm-slim AS runtime
ENV NODE_ENV=production
WORKDIR /app
# Prisma CLI is needed for "prisma migrate deploy" at release time.
COPY --from=build /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY package.json prisma.config.ts ./
COPY prisma ./prisma
COPY scripts/create-token.mjs ./scripts/create-token.mjs
RUN npm install --no-save prisma@7.10.1 \
    && mkdir -p /app/data/spool && chown -R node:node /app/data
USER node
ENV SPOOL_DIR=/app/data/spool
# The spool must survive container restarts: mount a volume here.
VOLUME ["/app/data"]
EXPOSE 3000
CMD ["node", "dist/server.js"]
