#!/usr/bin/env bash
# Run an Athena query from the command line and print the result.
#
# Usage: scripts/run_query.sh "SELECT * FROM agg_daily_sales LIMIT 10"
#        scripts/run_query.sh -f athena/queries/01_daily_revenue.sql
set -euo pipefail

STACK_NAME="${STACK_NAME:-serverless-data-lake}"
REGION_ARGS=()
[ -n "${AWS_REGION:-}" ] && REGION_ARGS=(--region "$AWS_REGION")

if [ "${1:-}" = "-f" ]; then
  [ -f "${2:-}" ] || { echo "File not found: ${2:-}"; exit 1; }
  SQL=$(cat "$2")
else
  SQL="${1:?Usage: $0 \"SQL\" | -f file.sql}"
fi

output() {
  aws cloudformation describe-stacks --stack-name "$STACK_NAME" "${REGION_ARGS[@]}" \
    --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text
}
WORKGROUP=$(output AthenaWorkGroupName)
DATABASE=$(output GlueDatabaseName)

QID=$(aws athena start-query-execution --query-string "$SQL" --work-group "$WORKGROUP" \
  --query-execution-context "Database=$DATABASE" "${REGION_ARGS[@]}" --query QueryExecutionId --output text)

while true; do
  STATE=$(aws athena get-query-execution --query-execution-id "$QID" "${REGION_ARGS[@]}" \
    --query QueryExecution.Status.State --output text)
  case "$STATE" in
    SUCCEEDED) break ;;
    FAILED|CANCELLED)
      aws athena get-query-execution --query-execution-id "$QID" "${REGION_ARGS[@]}" \
        --query QueryExecution.Status.StateChangeReason --output text
      exit 1 ;;
  esac
  sleep 1
done

aws athena get-query-results --query-execution-id "$QID" "${REGION_ARGS[@]}" --output text \
  --query "ResultSet.Rows[*].Data[*].VarCharValue"
aws athena get-query-execution --query-execution-id "$QID" "${REGION_ARGS[@]}" --output text \
  --query "QueryExecution.Statistics.[DataScannedInBytes,EngineExecutionTimeInMillis]" \
  | awk '{printf "\nScanned %.2f MB in %d ms\n", $1/1048576, $2}'
