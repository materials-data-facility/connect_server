#!/usr/bin/env bash
# Update the staging backend (stack mdf-connect-v2-staging) from this checkout.
#
#   ./staging.sh status    what is live and what would ship (read-only)
#   ./staging.sh plan      build, then list the AWS changes without applying them
#   ./staging.sh deploy    build, show the changes, ask, apply, verify
#   ./staging.sh verify    smoke-test the staging API (read-only)
#
# There are no keys to find. AWS access comes from the `mdf-deploy` profile
# (set MDF_AWS_PROFILE to use another), and deploy.sh reads the Globus,
# DataCite and OpenAI secrets from SSM. This script only ever touches staging.
# For the website, see scripts/staging.sh in the mdf-frontend checkout.
set -euo pipefail
cd "$(dirname "$0")"

export AWS_PROFILE="${MDF_AWS_PROFILE:-mdf-deploy}"
export AWS_REGION="us-east-1" AWS_DEFAULT_REGION="us-east-1" AWS_PAGER=""
ACCOUNT="557062710055"
STACK="mdf-connect-v2-staging"
API_URL="https://3xicgt0g7l.execute-api.us-east-1.amazonaws.com/staging"
QUEUE_URL="https://sqs.us-east-1.amazonaws.com/$ACCOUNT"
REPO="materials-data-facility/connect_server"
# Local bookmark: the commit this machine last deployed to staging.
DEPLOYED_REF="refs/mdf/staging-deployed"
# What CI tests. Keep in step with `paths` in .github/workflows/test-v2.yml.
CI_PATHS=(v2 template.yaml samconfig.toml requirements.txt ../.github/workflows/test-v2.yml)

say()  { printf '\n\033[1m%s\033[0m\n' "$*"; }
ok()   { printf '  \033[32mok\033[0m    %s\n' "$*"; }
note() { printf '  \033[33mnote\033[0m  %s\n' "$*"; }
die()  { printf '\n\033[31mStopped:\033[0m %s\n' "$*" >&2; exit 1; }

require_aws() {
  local account
  account=$(aws sts get-caller-identity --query Account --output text 2>/dev/null) ||
    die "AWS profile '$AWS_PROFILE' is not signed in. Run: aws login --profile $AWS_PROFILE"
  [[ "$account" == "$ACCOUNT" ]] || die "profile '$AWS_PROFILE' is account $account, not $ACCOUNT."
}

queue_depth() {
  aws sqs get-queue-attributes --queue-url "$QUEUE_URL/$1" \
    --attribute-names ApproximateNumberOfMessages \
    --query 'Attributes.ApproximateNumberOfMessages' --output text
}

last_updated() {
  aws cloudformation describe-stacks --stack-name "$STACK" --query 'Stacks[0].LastUpdatedTime' --output text
}

latest_changeset() {
  aws cloudformation list-change-sets --stack-name "$STACK" \
    --query "sort_by(Summaries[?Status=='CREATE_COMPLETE'],&CreationTime)[-1].ChangeSetId" --output text |
    sed 's/^None$//'
}

# CI skips commits that leave the backend alone, so HEAD may have no run of its
# own. Use the newest run whose backend code is identical to HEAD's.
ci_result() {
  local sha result
  while read -r sha result; do
    git merge-base --is-ancestor "$sha" HEAD 2>/dev/null || continue
    git diff --quiet "$sha" HEAD -- "${CI_PATHS[@]}" || continue
    echo "$result (${sha:0:7})"
    return 0
  done < <(gh run list --repo "$REPO" --branch "$(git branch --show-current)" --workflow test-v2.yml \
    --limit 30 --json headSha,status,conclusion \
    --jq '.[] | "\(.headSha) \(if .status == "completed" then .conclusion else .status end)"')
  echo "none"
}

status() {
  require_aws
  say "Live on staging"
  aws cloudformation describe-stacks --stack-name "$STACK" \
    --query 'Stacks[0].[StackStatus,LastUpdatedTime]' --output text | sed 's/^/  /'
  echo "  health: $(curl -s -m 25 "$API_URL/health" || echo 'no answer')"
  echo "  jobs waiting: $(queue_depth mdf-async-jobs-staging), failed jobs: $(queue_depth mdf-async-jobs-dlq-staging)"
  say "This checkout"
  echo "  $(git branch --show-current): $(git log -1 --format='%h %cs %s')"
  echo "  CI for this backend code: $(ci_result)"
  if git rev-parse -q --verify "$DEPLOYED_REF" >/dev/null; then
    echo "  last deployed from this machine: $(git log -1 --format='%h %cs %s' "$DEPLOYED_REF")"
    local pending
    pending=$(git --no-pager log --oneline "$DEPLOYED_REF..HEAD" -- .)
    if [[ -n "$pending" ]]; then
      echo "  backend commits not deployed:"
      echo "$pending" | sed 's/^/    /'
    else
      echo "  no backend commits waiting"
    fi
  else
    note "no record of the last deployed commit; it is saved after the next deploy"
  fi
}

preflight() {
  require_aws
  command -v sam >/dev/null || die "'sam' is not installed. Run: brew install aws-sam-cli"
  gh auth status >/dev/null 2>&1 || die "not signed in to GitHub. Run: gh auth login"
  local branch sha ci
  branch=$(git branch --show-current)
  sha=$(git rev-parse HEAD)
  case "$branch" in
    "") die "check out a branch first." ;;
    prod|dev|main) die "do not deploy from '$branch'; use a v2 branch." ;;
  esac
  [[ -z "$(git status --porcelain --untracked-files=no -- .)" ]] || die "commit your changes under aws/ first."
  git fetch -q origin
  [[ "$(git rev-parse -q --verify "origin/$branch" || true)" == "$sha" ]] ||
    die "$branch has commits that are not on GitHub. Run: git push origin $branch"
  ci=$(ci_result)
  [[ "$ci" == success* ]] || die "CI for this backend code is '$ci', not 'success'."
  ok "$branch (${sha:0:7}) is pushed and CI passed"
  require_cdn_access
}

# The stack's outputs read the card CDN's address. Without this permission AWS
# applies the update, fails at the end and rolls everything back.
require_cdn_access() {
  local id
  id=$(aws cloudformation describe-stack-resource --stack-name "$STACK" \
    --logical-resource-id PublicCardsCacheDistribution \
    --query 'StackResourceDetail.PhysicalResourceId' --output text 2>/dev/null) || return 0
  aws cloudfront get-distribution --id "$id" >/dev/null 2>&1 ||
    die "'$AWS_PROFILE' cannot read CloudFront distribution $id. It needs cloudfront:GetDistribution."
  ok "the deploy login can read the card CDN"
}

plan() {
  preflight
  local before after
  before=$(latest_changeset)
  # Without this flag deploy.sh applies changes unasked when there is no terminal.
  MDF_CHANGESET_ONLY=1 MDF_NON_INTERACTIVE=1 ./deploy.sh staging
  after=$(latest_changeset)
  if [[ -z "$after" || "$after" == "$before" ]]; then
    say "Staging is already up to date."
    return 0
  fi
  say "Changes AWS would make (Replacement 'True' deletes and recreates)"
  aws cloudformation describe-change-set --change-set-name "$after" \
    --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType,Replacement]' --output table
  note "nothing was applied. To apply: ./staging.sh deploy"
}

deploy() {
  [[ -t 0 && -t 1 ]] || die "run this in a terminal, so the changes can be reviewed first."
  # deploy.sh skips its review step when CI or MDF_NON_INTERACTIVE is set.
  unset CI MDF_NON_INTERACTIVE MDF_CHANGESET_ONLY
  preflight
  local before after
  before=$(last_updated)
  say "Building. You will be asked before anything is applied."
  ./deploy.sh staging || die "deploy.sh stopped (declined or failed). See its output above, then: ./staging.sh status"
  after=$(last_updated)
  if [[ "$before" == "$after" ]]; then
    note "the stack did not change."
    return 0
  fi
  git update-ref "$DEPLOYED_REF" HEAD
  verify
}

FAILED=0
check() { # description, command...
  local label="$1"
  shift
  if "$@" >/dev/null 2>&1; then
    ok "$label"
  else
    printf '  \033[31mFAIL\033[0m  %s\n' "$label"
    FAILED=1
  fi
}
status_is() { [[ "$(curl -s -m 30 -o /dev/null -w '%{http_code}' "$2")" == "$1" ]]; }

verify() {
  require_aws
  local id
  say "Checking $API_URL"
  check "health" status_is 200 "$API_URL/health"
  id=$(curl -fsS -m 30 "$API_URL/search?limit=1" |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["results"][0]["source_id"])' || true)
  check "search returns datasets" test -n "$id"
  if [[ -n "$id" ]]; then
    check "dataset card" status_is 200 "$API_URL/card/$id?track=false"
    check "citation" status_is 200 "$API_URL/citation/$id"
    check "versions" status_is 200 "$API_URL/versions/$id"
  fi
  check "curation needs sign-in" status_is 401 "$API_URL/curation/pending"
  check "no failed background jobs" test "$(queue_depth mdf-async-jobs-dlq-staging)" = 0
  [[ $FAILED == 0 ]] || die "some checks failed."
  say "All checks passed."
}

case "${1:-help}" in
  status|plan|deploy|verify) "$1" ;;
  *) sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//' ;;
esac
