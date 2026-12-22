// In-memory to-do store. Data lives in the process, so it resets on restart/redeploy.
const MAX_TODOS = 500;
const MAX_TITLE = 200;

function createStore() {
  let todos = [];
  let nextId = 1;

  function cleanTitle(title) {
    if (typeof title !== "string") return null;
    const t = title.trim();
    if (!t || t.length > MAX_TITLE) return null;
    return t;
  }

  return {
    list() {
      return todos;
    },
    get(id) {
      return todos.find((t) => t.id === id);
    },
    add(title) {
      const t = cleanTitle(title);
      if (!t) return { error: `title must be 1-${MAX_TITLE} characters` };
      if (todos.length >= MAX_TODOS) return { error: `limit of ${MAX_TODOS} todos reached` };
      const todo = { id: nextId++, title: t, done: false, createdAt: new Date().toISOString() };
      todos.push(todo);
      return { todo };
    },
    update(id, changes) {
      const todo = this.get(id);
      if (!todo) return { notFound: true };
      if (changes.title !== undefined) {
        const t = cleanTitle(changes.title);
        if (!t) return { error: `title must be 1-${MAX_TITLE} characters` };
        todo.title = t;
      }
      if (changes.done !== undefined) {
        if (typeof changes.done !== "boolean") return { error: "done must be true or false" };
        todo.done = changes.done;
      }
      return { todo };
    },
    remove(id) {
      const before = todos.length;
      todos = todos.filter((t) => t.id !== id);
      return todos.length < before;
    },
    clearDone() {
      const before = todos.length;
      todos = todos.filter((t) => !t.done);
      return before - todos.length;
    },
  };
}

module.exports = { createStore, MAX_TODOS, MAX_TITLE };
