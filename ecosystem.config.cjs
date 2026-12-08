// PM2 process file:  npm run build && pm2 start ecosystem.config.cjs
// A single instance per MQTT_CLIENT_ID: do NOT use cluster mode / multiple instances with the
// same client id (the broker would keep disconnecting them).
module.exports = {
  apps: [
    {
      name: 'mqtt-postgres-server',
      script: 'dist/server.js',
      // .env, certs/ and the spool directory are resolved relative to the project folder.
      cwd: __dirname,
      instances: 1,
      exec_mode: 'fork',
      env: { NODE_ENV: 'production' },
      // Must exceed SHUTDOWN_TIMEOUT_MS so queued messages can be drained.
      kill_timeout: 45000,
      shutdown_with_message: true,
      max_memory_restart: '1G',
      restart_delay: 2000,
      exp_backoff_restart_delay: 1000,
      time: true,
    },
  ],
};
