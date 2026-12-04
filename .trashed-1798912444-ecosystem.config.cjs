module.exports = {
  apps: [
    {
      name: 'flasharb-worker',
      script: './node_modules/.bin/tsx',
      args: 'worker.ts',
      cwd: __dirname,
      instances: 1,
      exec_mode: 'fork',
      autorestart: true,
      watch: false,
      max_restarts: 50,
      min_uptime: '15s',
      restart_delay: 5000,
      kill_timeout: 20000,
      max_memory_restart: '1G',
      env: {
        NODE_ENV: 'production',
        WORKER_MODE: 'standalone_worker',
        WORKER_PORT: '3001',
        WORKER_BIND_HOST: '127.0.0.1',
      },
      out_file: './data/pm2-worker-out.log',
      error_file: './data/pm2-worker-err.log',
      merge_logs: true,
      time: true,
    },
  ],
};
