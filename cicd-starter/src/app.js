const express = require("express");

const app = express();
app.use(express.json());

app.get("/health", (_req, res) => {
  res.json({ status: "ok" });
});

app.get("/version", (_req, res) => {
  res.json({ commit: process.env.GIT_SHA || "dev" });
});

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

module.exports = app;
