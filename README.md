# Box Elephant

An open-source agent platform: register, run, observe, evaluate and improve agents.

## Development

```bash
docker compose -f deploy/compose.dev.yaml up -d
cd server
export BE_DATABASE_URL=postgresql+asyncpg://box_elephant:box_elephant@localhost:5432/box_elephant
export BE_REDIS_URL=redis://localhost:6379/0
export BE_SECRET_KEY=dev-secret-key-change-me-0123456789  # at least 32 characters
uv run box-elephant serve
```

## Tests

Tests start their own PostgreSQL and Redis containers via Testcontainers (Docker required).

```bash
cd server
uv run pytest
```

## License

Apache-2.0
