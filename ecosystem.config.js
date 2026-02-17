module.exports = {
    apps: [{
      name: "bot-reservaya-ia",
      //name: "bot-gastos-financieros",
      script: "./src/baileys-bot.js",
      watch: false,
      env: {
        "NODE_ENV": "production",
        "NODE_OPTIONS": "--no-warnings"
      },
      error_file: "./logs/err.log",
      out_file: "./logs/out.log",
      log_file: "./logs/combined.log",
      time: true,
      max_memory_restart: "1G",
      exp_backoff_restart_delay: 1000,
      interpreter: "/usr/local/bin/node",
      interpreter_args: "--max-old-space-size=512",
      wait_ready: true,
      listen_timeout: 10000,
      kill_timeout: 5000,
      max_restarts: 10,
      restart_delay: 3000
    }]
  };
