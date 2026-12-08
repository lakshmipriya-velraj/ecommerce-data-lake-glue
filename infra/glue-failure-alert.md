#EventBridgePattern

{
  "source": ["aws.glue"],
  "detail-type": ["Glue Job State Change"],
  "detail": {
    "jobName": ["olist-lake-build"],
    "state": ["FAILED", "TIMEOUT", "ERROR"]
  }
}

#InputTransformers

#InputPath

{"job": "$.detail.jobName", "state": "$.detail.state", "runId": "$.detail.jobRunId", "message": "$.detail.message"}

#Template

"Glue job <job> ended in state <state>. Run ID: <runId>. Details: <message>"
