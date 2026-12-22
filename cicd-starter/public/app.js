(() => {
  const $ = (id) => document.getElementById(id);
  const list = $("list");
  const form = $("add-form");
  const input = $("new-title");
  const errorBox = $("error");
  let todos = [];
  let filter = "all";

  async function api(method, url, body) {
    const res = await fetch(url, {
      method,
      headers: body ? { "content-type": "application/json" } : {},
      body: body ? JSON.stringify(body) : undefined,
    });
    if (res.status === 204) return null;
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Request failed (${res.status})`);
    return data;
  }

  function showError(err) {
    errorBox.textContent = err ? err.message : "";
    errorBox.hidden = !err;
  }

  async function run(fn) {
    try {
      showError(null);
      await fn();
    } catch (err) {
      showError(err);
    }
    render();
  }

  function render() {
    const visible = todos.filter((t) =>
      filter === "all" ? true : filter === "done" ? t.done : !t.done
    );
    list.replaceChildren(...visible.map(renderItem));

    const left = todos.filter((t) => !t.done).length;
    const done = todos.length - left;
    $("summary").textContent = todos.length
      ? `${left} left · ${done} done`
      : "No tasks yet";
    $("empty").hidden = visible.length > 0;
    $("empty").textContent = todos.length ? "Nothing in this view." : "Nothing here yet. Add your first task above.";
    $("clear-done").hidden = done === 0;
  }

  function renderItem(todo) {
    const li = document.createElement("li");
    li.className = todo.done ? "done" : "";

    const box = document.createElement("input");
    box.type = "checkbox";
    box.checked = todo.done;
    box.setAttribute("aria-label", `Mark "${todo.title}" ${todo.done ? "not done" : "done"}`);
    box.addEventListener("change", () =>
      run(async () => replace(await api("PATCH", `/api/todos/${todo.id}`, { done: box.checked })))
    );

    const title = document.createElement("span");
    title.className = "title";
    title.textContent = todo.title;
    title.addEventListener("dblclick", () => startEdit(li, title, todo));

    const del = document.createElement("button");
    del.type = "button";
    del.className = "delete";
    del.textContent = "×";
    del.setAttribute("aria-label", `Delete "${todo.title}"`);
    del.addEventListener("click", () =>
      run(async () => {
        await api("DELETE", `/api/todos/${todo.id}`);
        todos = todos.filter((t) => t.id !== todo.id);
      })
    );

    li.append(box, title, del);
    return li;
  }

  function startEdit(li, title, todo) {
    const edit = document.createElement("input");
    edit.className = "edit";
    edit.value = todo.title;
    edit.maxLength = 200;
    let finished = false;
    const finish = (save) => {
      if (finished) return;
      finished = true;
      const value = edit.value.trim();
      if (!save || !value || value === todo.title) return render();
      run(async () => replace(await api("PATCH", `/api/todos/${todo.id}`, { title: value })));
    };
    edit.addEventListener("keydown", (e) => {
      if (e.key === "Enter") finish(true);
      if (e.key === "Escape") finish(false);
    });
    edit.addEventListener("blur", () => finish(true));
    li.replaceChild(edit, title);
    edit.focus();
    edit.select();
  }

  function replace(updated) {
    todos = todos.map((t) => (t.id === updated.id ? updated : t));
  }

  form.addEventListener("submit", (e) => {
    e.preventDefault();
    const title = input.value.trim();
    if (!title) return;
    const btn = form.querySelector("button");
    btn.disabled = true;
    run(async () => {
      todos.push(await api("POST", "/api/todos", { title }));
      input.value = "";
    }).finally(() => {
      btn.disabled = false;
      input.focus();
    });
  });

  document.querySelectorAll(".filters button").forEach((btn) =>
    btn.addEventListener("click", () => {
      filter = btn.dataset.filter;
      document.querySelectorAll(".filters button").forEach((b) => b.classList.toggle("active", b === btn));
      render();
    })
  );

  $("clear-done").addEventListener("click", () =>
    run(async () => {
      await api("DELETE", "/api/todos?done=true");
      todos = todos.filter((t) => !t.done);
    })
  );

  run(async () => {
    todos = await api("GET", "/api/todos");
  });
  fetch("/version")
    .then((r) => r.json())
    .then((v) => ($("version").textContent = `version ${v.commit.slice(0, 7)}`))
    .catch(() => {});
})();
