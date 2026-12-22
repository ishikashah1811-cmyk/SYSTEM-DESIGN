# cicd-starter

A small to-do app (Express API + plain HTML/JS page at `/`) with a GitHub Actions CI/CD pipeline that builds a Docker image and pushes it to GitHub Container Registry (GHCR).

## Pipeline (`../.github/workflows/cicd-starter.yml`)

GitHub only reads workflows from the repo root, so the workflow lives in `.github/workflows/` at the top of SYSTEM-DESIGN. It only runs when files in `cicd-starter/` (or the workflow itself) change.

| Trigger | Lint & test | Build image + smoke test | Push to GHCR |
|---|---|---|---|
| Pull request to `main` | ✅ | ✅ | ❌ |
| Push to `main` | ✅ | ✅ | ✅ `latest`, `sha-xxxxxxx` |
| Manual run (Actions tab) | ✅ | ✅ | ✅ if run on `main` |

After a push to `main`, a **Deploy to Render** job tells Render to run the exact image that was just pushed (`sha-xxxxxxx`), then waits until the live `/version` reports that commit.

- No secrets to set up: it logs in with the built-in `GITHUB_TOKEN`.
- Docker layers are cached between runs (`type=gha`).
- The image runs as a non-root user and has a `/health` healthcheck.

## Deploy (Render)

One-time setup:

1. On Render: **New → Web Service → Existing image**, image `ghcr.io/ishikashah1811-cmyk/system-design/cicd-starter:latest`. (If the GHCR package is private, add a registry credential: your GitHub username plus a token with `read:packages`.)
2. In the service's **Settings**, copy the **Deploy Hook** URL.
3. In GitHub, **Settings → Secrets and variables → Actions**:
   - Secret `RENDER_DEPLOY_HOOK_URL` = the deploy hook URL
   - Variable `RENDER_SERVICE_URL` = the service URL, e.g. `https://cicd-starter.onrender.com` (optional: turns on the "wait for new version" check)

Without the secret, the deploy job just warns and skips.

## Run locally

```bash
cd cicd-starter
npm install
npm test
npm start          # http://localhost:3000/health
```

## Pull the published image

```bash
docker run -p 3000:3000 ghcr.io/ishikashah1811-cmyk/system-design/cicd-starter:latest
```

New packages on GHCR are private by default; make it public under the repo's **Packages → Package settings** if you want anyone to pull it.

## To-do app

Open `/` in a browser. Add, tick off, edit (double-click), delete and filter tasks.

Tasks are kept in server memory, so they reset whenever the app restarts, redeploys or the Render free plan puts it to sleep. For permanent storage, swap `src/todos.js` for a database-backed store with the same methods.

## Endpoints

| Method | Path | Does |
|---|---|---|
| GET | `/api/todos` | List tasks |
| POST | `/api/todos` | Create `{ "title": "..." }` (1-200 chars) |
| PATCH | `/api/todos/:id` | Update `{ "title"?: "...", "done"?: true }` |
| DELETE | `/api/todos/:id` | Delete one |
| DELETE | `/api/todos?done=true` | Clear completed |
| GET | `/health` | `{ "status": "ok" }` |
| GET | `/version` | `{ "commit": "<git sha>" }` |
| GET | `/api/greet?name=Ada` | `{ "message": "Hello, Ada!" }` |
| POST | `/api/sum` | `{ "numbers": [1, 2, 3] }` → `{ "sum": 6 }` |
