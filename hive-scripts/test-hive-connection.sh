#!/bin/bash
echo "Testing Hive Connection..."

# Wait for Hive metastore to be ready
echo "Waiting for Hive metastore to be ready..."
while ! nc -z hive-metastore 9083; do
  sleep 1
done
echo "Hive metastore is ready!"

# Test connection to Hive server
echo "Testing connection to Hive server..."
while ! nc -z hive-server 10000; do
  sleep 1
done
echo "Hive server is ready!"

# Run a simple Hive query
echo "Running test query..."
beeline -u jdbc:hive2://hive-server:10000 -n root -p root -e "SHOW DATABASES;"

echo "Hive connection test completed."