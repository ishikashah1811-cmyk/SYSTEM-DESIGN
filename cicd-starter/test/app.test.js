const { test, before, after, beforeEach } = require("node:test");
const assert = require("node:assert/strict");
const createApp = require("../src/app");
const { createStore, MAX_TITLE } = require("../src/todos");

let server;
let base;
let store;

before(async () => {
  // One server; the store is swapped for a fresh one before each test.
  const proxy = new Proxy({}, { get: (_t, key) => store[key].bind(store) });
  server = createApp({ store: proxy }).listen(0);
  await new Promise((r) => server.once("listening", r));
  base = `http://127.0.0.1:${server.address().port}`;
});

beforeEach(() => {
  store = createStore();
});

after(() => server.close());

const call = (method, path, body) =>
  fetch(`${base}${path}`, {
    method,
    headers: body ? { "content-type": "application/json" } : {},
    body: body ? JSON.stringify(body) : undefined,
  });

// ---- basics ----

test("GET /health returns ok", async () => {
  const res = await call("GET", "/health");
  assert.equal(res.status, 200);
  assert.deepEqual(await res.json(), { status: "ok" });
});

test("GET /version returns the commit", async () => {
  const res = await call("GET", "/version");
  assert.equal(typeof (await res.json()).commit, "string");
});

test("GET / serves the to-do page", async () => {
  const res = await call("GET", "/");
  assert.equal(res.status, 200);
  assert.match(res.headers.get("content-type"), /text\/html/);
  assert.match(await res.text(), /<title>To-do<\/title>/);
});

test("GET /api/greet uses the name param", async () => {
  const res = await call("GET", "/api/greet?name=Ada");
  assert.deepEqual(await res.json(), { message: "Hello, Ada!" });
});

test("POST /api/sum adds numbers and rejects bad input", async () => {
  assert.deepEqual(await (await call("POST", "/api/sum", { numbers: [1, 2, 3.5] })).json(), { sum: 6.5 });
  assert.equal((await call("POST", "/api/sum", { numbers: "nope" })).status, 400);
});

// ---- to-dos ----

test("starts with an empty list", async () => {
  assert.deepEqual(await (await call("GET", "/api/todos")).json(), []);
});

test("creates a todo with a trimmed title", async () => {
  const res = await call("POST", "/api/todos", { title: "  Buy milk  " });
  assert.equal(res.status, 201);
  const todo = await res.json();
  assert.equal(todo.title, "Buy milk");
  assert.equal(todo.done, false);
  assert.equal(typeof todo.id, "number");
  assert.deepEqual(await (await call("GET", "/api/todos")).json(), [todo]);
});

test("rejects empty, missing or too-long titles", async () => {
  for (const body of [{ title: "   " }, {}, { title: 42 }, { title: "x".repeat(MAX_TITLE + 1) }]) {
    assert.equal((await call("POST", "/api/todos", body)).status, 400, JSON.stringify(body));
  }
});

test("marks a todo done and renames it", async () => {
  const { id } = await (await call("POST", "/api/todos", { title: "Write tests" })).json();

  const done = await call("PATCH", `/api/todos/${id}`, { done: true });
  assert.equal(done.status, 200);
  assert.equal((await done.json()).done, true);

  const renamed = await (await call("PATCH", `/api/todos/${id}`, { title: "Write more tests" })).json();
  assert.equal(renamed.title, "Write more tests");
  assert.equal(renamed.done, true);
});

test("PATCH validates input and 404s on unknown ids", async () => {
  const { id } = await (await call("POST", "/api/todos", { title: "A" })).json();
  assert.equal((await call("PATCH", `/api/todos/${id}`, { done: "yes" })).status, 400);
  assert.equal((await call("PATCH", `/api/todos/${id}`, { title: "" })).status, 400);
  assert.equal((await call("PATCH", "/api/todos/999", { done: true })).status, 404);
});

test("deletes a todo", async () => {
  const { id } = await (await call("POST", "/api/todos", { title: "Temp" })).json();
  assert.equal((await call("DELETE", `/api/todos/${id}`)).status, 204);
  assert.equal((await call("DELETE", `/api/todos/${id}`)).status, 404);
  assert.deepEqual(await (await call("GET", "/api/todos")).json(), []);
});

test("clears completed todos only", async () => {
  const a = await (await call("POST", "/api/todos", { title: "Keep" })).json();
  const b = await (await call("POST", "/api/todos", { title: "Done 1" })).json();
  const c = await (await call("POST", "/api/todos", { title: "Done 2" })).json();
  await call("PATCH", `/api/todos/${b.id}`, { done: true });
  await call("PATCH", `/api/todos/${c.id}`, { done: true });

  assert.equal((await call("DELETE", "/api/todos")).status, 400);
  assert.deepEqual(await (await call("DELETE", "/api/todos?done=true")).json(), { removed: 2 });
  assert.deepEqual((await (await call("GET", "/api/todos")).json()).map((t) => t.id), [a.id]);
});
