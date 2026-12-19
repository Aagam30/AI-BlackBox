"""Run once in a Fabric notebook in the target workspace after creating Silver and Gold."""
import base64
import json

import sempy.fabric as fabric

workspace = fabric.get_workspace_id()
client = fabric.FabricRestClient()
root = f"/v1/workspaces/{workspace}"
name = "pl_ai_blackbox_refresh"
notebooks = {item["displayName"]: item["id"]
             for item in client.get(root + "/items?type=Notebook").json()["value"]}
steps = [("Validate Silver", "03_silver_validate_and_merge"),
         ("Build and test Gold", "04_gold_usage_and_cost")]
activities = []
for label, notebook in steps:
    dependencies = []
    if activities:
        dependencies.append({"activity": activities[-1]["name"], "dependencyConditions": ["Succeeded"]})
    activities.append({
        "name": label, "type": "TridentNotebook", "dependsOn": dependencies,
        "policy": {"timeout": "0.00:20:00", "retry": 1, "retryIntervalInSeconds": 30},
        "typeProperties": {"workspaceId": workspace, "notebookId": notebooks[notebook]},
    })
content = {"properties": {"activities": activities}}
encoded = base64.b64encode(json.dumps(content).encode()).decode()
body = {"displayName": name, "type": "DataPipeline", "definition": {"parts": [
    {"path": "pipeline-content.json", "payload": encoded, "payloadType": "InlineBase64"}]}}
existing = [p for p in client.get(root + "/items?type=DataPipeline").json()["value"]
            if p["displayName"] == name]
if not existing:
    response = client.post(root + "/items", json=body)
    response.raise_for_status()
    print("Pipeline create status", response.status_code)
else:
    print("Pipeline already exists", existing[0]["id"])
