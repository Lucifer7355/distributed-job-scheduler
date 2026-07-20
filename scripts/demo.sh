# Create an immediate echo job
curl -s -X POST http://localhost:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"name":"demo-echo","handler":"echo","payload":"hello from DJS","type":"ONCE","priority":"HIGH"}'

echo ""
echo "--- cluster ---"
curl -s http://localhost:8080/api/v1/cluster/status
echo ""
