#!/bin/sh
# Start PostgreSQL in the background
/usr/local/bin/docker-entrypoint.sh postgres &

# Wait for PostgreSQL to be ready
echo "Waiting for PostgreSQL to start..."
while ! pg_isready -h localhost -p 5432 -q -U postgres; do
  sleep 1
done
echo "PostgreSQL started."

# Start the Node.js application
echo "Starting Load Balancer..."
exec node src/loadBalancer.js