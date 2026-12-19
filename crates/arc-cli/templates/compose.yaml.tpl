# Development PostgreSQL for {{project-name}}. Start it with `make db-up`.
# The credentials match .env.example; do not use them in production.
services:
  postgres:
    image: postgres:16-alpine
    container_name: {{crate-name}}-postgres
    environment:
      POSTGRES_USER: arc
      POSTGRES_PASSWORD: arc
      POSTGRES_DB: {{crate-name}}
    ports:
      - "127.0.0.1:5433:5432"
    volumes:
      - {{crate-name}}-postgres:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U arc -d {{crate-name}}"]
      interval: 2s
      timeout: 5s
      retries: 30

volumes:
  {{crate-name}}-postgres:
    name: {{crate-name}}-postgres
