const { test, before, after } = require("node:test");
const assert = require("node:assert/strict");
const app = require("../src/app");

let server;
let base;

before(async () => {
  server = app.listen(0);
  await new Promise((r) => server.once("listening", r));
  base = `http://127.0.0.1:${server.address().port}`;
});

after(() => server.close());

test("GET /health returns ok", async () => {
  const res = await fetch(`${base}/health`);
  assert.equal(res.status, 200);
  assert.deepEqual(await res.json(), { status: "ok" });
});

test("GET /version returns the commit", async () => {
  const res = await fetch(`${base}/version`);
  assert.equal(res.status, 200);
  assert.equal(typeof (await res.json()).commit, "string");
});

test("GET /api/greet uses the name param", async () => {
  const res = await fetch(`${base}/api/greet?name=Ada`);
  assert.deepEqual(await res.json(), { message: "Hello, Ada!" });
});

test("POST /api/sum adds numbers", async () => {
  const res = await fetch(`${base}/api/sum`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ numbers: [1, 2, 3.5] }),
  });
  assert.deepEqual(await res.json(), { sum: 6.5 });
});

test("POST /api/sum rejects bad input", async () => {
  const res = await fetch(`${base}/api/sum`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ numbers: "nope" }),
  });
  assert.equal(res.status, 400);
});
