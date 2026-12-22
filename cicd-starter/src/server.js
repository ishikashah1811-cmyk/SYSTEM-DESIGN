const createApp = require("./app");

const port = Number(process.env.PORT) || 3000;

const server = createApp().listen(port, () => {
  console.log(`Listening on port ${port}`);
});

// Let Docker stop the container cleanly.
for (const signal of ["SIGTERM", "SIGINT"]) {
  process.on(signal, () => server.close(() => process.exit(0)));
}
