# Self-Hosted Runner Setup (macOS)

The deploy workflow (`.github/workflows/deploy.yml`) runs on a **self-hosted
runner** on your own Mac. On every push to `main` (or a manual dispatch) GitHub
sends the job to your machine, which pulls the freshly published image from
GHCR and refreshes the Compose stack locally. There is no SSH and there are no
server secrets — the only credential is the automatic `GITHUB_TOKEN` used to log
in to GHCR with `packages: read`.

Until the runner is registered and online, deploy jobs simply **queue and wait**
(and are cancelled by a newer push via the workflow's concurrency group), so
they never fail — nothing goes red before the runner exists.

## Prerequisites

- **Docker Desktop must be running** on this Mac whenever a deploy job fires — the runner shells out to `docker compose`.
- A `docker-compose.yml` and a `.env` in the runner's working copy of this repo (the workflow checks the repo out, so the committed `docker-compose.yml` is used; create a local `.env` from `.env.example` if you want to override defaults).

## Register the runner

1. In GitHub, open **this repository → Settings → Actions → Runners → New self-hosted runner**, and choose **macOS** with your architecture (Apple Silicon = ARM64).
2. Follow the on-screen **Download** commands to fetch and extract the runner into a folder such as `~/actions-runner`.
3. Configure it against this repository (use the registration token GitHub shows you — it is yours to generate and is short-lived):

   ```bash
   cd ~/actions-runner
   ./config.sh \
     --url https://github.com/imranfarooq-dev/QueueForgeWorker \
     --token <THEIR_TOKEN> \
     --labels self-hosted
   ```

4. Start the runner, either interactively:

   ```bash
   ./run.sh
   ```

   or as a background service that survives logout and restarts:

   ```bash
   ./svc.sh install
   ./svc.sh start
   ```

## Verify

- GitHub: **Settings → Actions → Runners** should list your runner as **Idle** (green).
- Push a trivial commit to `main` (or run **Actions → Deploy → Run workflow**) and watch the `deploy` job land on your machine. It will: log in to GHCR, `docker compose pull`, `docker compose up -d`, then `docker image prune -f`.

## Notes

- The workflow's `runs-on: [self-hosted]` label must match a label on your runner — keep `self-hosted` on both.
- The image comes from `.github/workflows/docker-publish.yml`, which publishes `ghcr.io/imranfarooq-dev/queueforgeworker:latest` on each push to `main`. Deploy pulls that tag, so let publish finish first.
- To stop the service: `./svc.sh stop`. To remove the runner: `./config.sh remove --token <THEIR_TOKEN>`.
