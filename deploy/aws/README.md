# Deploying to a dedicated EC2 host (later)

The stack is the same `docker-compose.yml` you run locally. Only two things change:
where secrets come from, and that everything runs as containers.

## Host shape (lite)
| Item | Choice |
|---|---|
| Instance | `t4g.small` (Graviton, 2 vCPU / 2 GiB) - images are multi-arch |
| OS | Amazon Linux 2023 + Docker + compose plugin |
| Disk | gp3 30 GiB, **EBS encryption on**, daily snapshots via Data Lifecycle Manager |
| Inbound | **Security group: no inbound rules.** The Cloudflare tunnel dials out; admin via **SSM Session Manager** (no SSH) |
| Metadata | IMDSv2 required (`HttpTokens=required`, hop limit 1 so containers can't reach it) |
| IAM role | `secretsmanager:GetSecretValue` on `arn:aws:secretsmanager:<region>:<acct>:secret:jarvis/*` only, + `AmazonSSMManagedInstanceCore` |

## Secrets
Create one Secrets Manager secret per file in your local `./secrets`, named `jarvis/<file name>`
(e.g. `jarvis/pg_app_password`, `jarvis/google_oauth_client.json`). Never copy files with `scp`.
At boot `fetch-secrets.sh` writes them to tmpfs (`/run/jarvis-secrets/{infra,app}`), owned by the
container uids, mode 0400. Set in `/opt/jarvis/.env`:

```
JARVIS_ENV=aws
JARVIS_INFRA_SECRETS_DIR=/run/jarvis-secrets/infra
JARVIS_APP_SECRETS_DIR=/run/jarvis-secrets/app
```

## First boot
```bash
sudo dnf install -y docker git && sudo systemctl enable --now docker
# install docker compose plugin per AWS/Docker docs
sudo git clone <your repo> /opt/jarvis && cd /opt/jarvis
echo "AWS_REGION=us-west-2" | sudo tee deploy/aws/region.env
sudo cp deploy/aws/jarvis.service /etc/systemd/system/ && sudo systemctl daemon-reload
sudo AWS_REGION=us-west-2 deploy/aws/fetch-secrets.sh
sudo docker compose up -d postgres rabbitmq
sudo docker compose run --rm ops jarvis db upgrade
sudo docker compose run --rm ops jarvis mq init
sudo systemctl enable --now jarvis
```

Moving the tunnel from your laptop to EC2: stop the local `cloudflared`; the same tunnel
credentials and hostname work from the new host, so Google keeps the same webhook URL.

## Backups
`pg_dump` nightly to an S3 bucket with SSE-KMS and a lifecycle rule (24-month retention),
in addition to EBS snapshots. Restore-test once before relying on it.
