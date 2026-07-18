#!/bin/bash

API_URL="http://localhost:8080/api/v1/payments"

echo "Sending legitimate payment..."
curl -X POST -H "Content-Type: application/json" \
     -d '{"accountId": "user123", "amount": 150.0, "currency": "USD", "ipAddress": "192.168.1.1"}' \
     $API_URL
echo -e "\n"
sleep 1

echo "Sending high amount payment (Fraud Rule 1)..."
curl -X POST -H "Content-Type: application/json" \
     -d '{"accountId": "user456", "amount": 25000.0, "currency": "USD", "ipAddress": "192.168.1.2"}' \
     $API_URL
echo -e "\n"
sleep 1

echo "Sending high velocity payments (Fraud Rule 2)..."
for i in {1..6}
do
   curl -X POST -H "Content-Type: application/json" \
        -d "{\"accountId\": \"user789\", \"amount\": 50.0, \"currency\": \"USD\", \"ipAddress\": \"192.168.1.3\"}" \
        $API_URL
   echo -e "\n"
done

echo "Done sending test data. Check PostgreSQL database for alerts:"
echo "psql -h localhost -U fraud_user -d fraud_db -c 'SELECT * FROM fraud_alerts;'"
