#!/usr/bin/env bash
# Start the Glue workflow (raw crawler -> ETL -> curated crawler -> aggregation -> aggregated crawler)
# and wait until it finishes.
#
# Usage: scripts/run_pipeline.sh        (STACK_NAME defaults to serverless-data-lake)
set -euo pipefail

STACK_NAME="${STACK_NAME:-serverless-data-lake}"
REGION_ARGS=()
[ -n "${AWS_REGION:-}" ] && REGION_ARGS=(--region "$AWS_REGION")

command -v aws >/dev/null || { echo "The AWS CLI is required"; exit 1; }

WORKFLOW=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" "${REGION_ARGS[@]}" \
  --query "Stacks[0].Outputs[?OutputKey=='WorkflowName'].OutputValue" --output text)

RUN_ID=$(aws glue start-workflow-run --name "$WORKFLOW" "${REGION_ARGS[@]}" --query RunId --output text)
echo "Started workflow $WORKFLOW (run $RUN_ID)"

while true; do
  read -r STATUS SUCCEEDED FAILED TOTAL < <(aws glue get-workflow-run \
    --name "$WORKFLOW" --run-id "$RUN_ID" "${REGION_ARGS[@]}" \
    --query "[Run.Status, Run.Statistics.SucceededActions, Run.Statistics.FailedActions, Run.Statistics.TotalActions]" \
    --output text)
  echo "  $STATUS: $SUCCEEDED/$TOTAL actions succeeded, $FAILED failed"
  case "$STATUS" in
    COMPLETED) echo "Pipeline finished. Open Athena and select the workgroup from the stack outputs."; exit 0 ;;
    ERROR|STOPPED) echo "Workflow ended with status $STATUS. See the Glue console (Workflows > $WORKFLOW) and the job logs in CloudWatch."; exit 1 ;;
  esac
  sleep 20
done
