# cicd-starter

Tiny Express API with a GitHub Actions CI/CD pipeline that builds a Docker image and pushes it to GitHub Container Registry (GHCR).

## Pipeline (`../.github/workflows/cicd-starter.yml`)

GitHub only reads workflows from the repo root, so the workflow lives in `.github/workflows/` at the top of SYSTEM-DESIGN. It only runs when files in `cicd-starter/` (or the workflow itself) change.

| Trigger | Lint & test | Build image + smoke test | Push to GHCR |
|---|---|---|---|
| Pull request to `main` | ✅ | ✅ | ❌ |
| Push to `main` | ✅ | ✅ | ✅ `latest`, `sha-xxxxxxx` |
| Manual run (Actions tab) | ✅ | ✅ | ✅ if run on `main` |

- No secrets to set up: it logs in with the built-in `GITHUB_TOKEN`.
- Docker layers are cached between runs (`type=gha`).
- The image runs as a non-root user and has a `/health` healthcheck.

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

## Endpoints

- `GET /health` → `{ "status": "ok" }`
- `GET /api/greet?name=Ada` → `{ "message": "Hello, Ada!" }`
- `POST /api/sum` with `{ "numbers": [1, 2, 3] }` → `{ "sum": 6 }`
