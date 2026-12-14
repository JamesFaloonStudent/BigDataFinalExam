icurl -X POST \
  -H "Content-Type: application/json" \
  --data-binary @apibody.json \
  http://localhost:8086/apis/registry/v3/groups/my-group/artifacts
