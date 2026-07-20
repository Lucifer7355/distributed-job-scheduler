# Demo script for Windows PowerShell
# Prerequisites: docker compose up -d && mvn spring-boot:run

$base = "http://localhost:8080/api/v1"

Write-Host "Creating echo job..."
Invoke-RestMethod -Method POST -Uri "$base/jobs" -ContentType "application/json" -Body (@{
  name = "demo-echo"
  handler = "echo"
  payload = "hello from DJS"
  type = "ONCE"
  priority = "HIGH"
} | ConvertTo-Json)

Start-Sleep -Seconds 2
Write-Host "`nCluster status:"
Invoke-RestMethod -Uri "$base/cluster/status" | ConvertTo-Json -Depth 5
