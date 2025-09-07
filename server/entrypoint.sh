#!/bin/sh
set -e

# Wait for Postgres to be ready
echo "⏳ Waiting for PostgreSQL..."
until pg_isready -h "$POSTGRES_HOST" -p 5432 -U postgres; do
  sleep 2
done
echo "✅ PostgreSQL is ready."

# Run any initialization SQL scripts (if present)
if [ -d "/docker-entrypoint-initdb.d" ]; then
  for f in /docker-entrypoint-initdb.d/*.sql; do
    if [ -f "$f" ]; then
      echo "📥 Running init script: $f"
      PGPASSWORD=$POSTGRES_PASSWORD psql -h "$POSTGRES_HOST" -U postgres -d "$POSTGRES_DB" -f "$f"
    fi
  done
fi

# Start the Node.js server
echo "🚀 Starting server..."
exec node src/server.js
