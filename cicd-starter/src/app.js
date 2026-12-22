const path = require("node:path");
const express = require("express");
const { createStore } = require("./todos");

function createApp({ store = createStore() } = {}) {
  const app = express();
  app.use(express.json({ limit: "10kb" }));
  app.use(express.static(path.join(__dirname, "..", "public")));

  app.get("/health", (_req, res) => {
    res.json({ status: "ok" });
  });

  app.get("/version", (_req, res) => {
    res.json({ commit: process.env.GIT_SHA || "dev" });
  });

  // ---- To-do API ----
  const idOf = (req) => Number.parseInt(req.params.id, 10);

  app.get("/api/todos", (_req, res) => {
    res.json(store.list());
  });

  app.post("/api/todos", (req, res) => {
    const { todo, error } = store.add(req.body?.title);
    if (error) return res.status(400).json({ error });
    res.status(201).json(todo);
  });

  app.patch("/api/todos/:id", (req, res) => {
    const { todo, error, notFound } = store.update(idOf(req), req.body || {});
    if (notFound) return res.status(404).json({ error: "todo not found" });
    if (error) return res.status(400).json({ error });
    res.json(todo);
  });

  app.delete("/api/todos/:id", (req, res) => {
    if (!store.remove(idOf(req))) return res.status(404).json({ error: "todo not found" });
    res.status(204).end();
  });

  app.delete("/api/todos", (req, res) => {
    if (req.query.done !== "true") {
      return res.status(400).json({ error: "use ?done=true to clear completed todos" });
    }
    res.json({ removed: store.clearDone() });
  });

  // ---- Original demo endpoints ----
  app.get("/api/greet", (req, res) => {
    const name = (req.query.name || "world").toString().slice(0, 50);
    res.json({ message: `Hello, ${name}!` });
  });

  app.post("/api/sum", (req, res) => {
    const { numbers } = req.body || {};
    if (!Array.isArray(numbers) || !numbers.every((n) => typeof n === "number")) {
      return res.status(400).json({ error: "numbers must be an array of numbers" });
    }
    res.json({ sum: numbers.reduce((a, b) => a + b, 0) });
  });

  return app;
}

module.exports = createApp;
