#!/bin/sh
# Says which run has made the last artifact with this name that a job on main can go on with, and nothing if there is none.
#
#   last_artifact.sh <name>       with GITHUB_REPOSITORY, and GH_TOKEN for a token that can read the actions
#
# Anybody can have an artifact with any name in a pull request. So it has to come from main of this repository.
set -eu
gh api --method GET "repos/$GITHUB_REPOSITORY/actions/artifacts" -f name="$1" -F per_page=100 --jq '
    .artifacts | map(select((.expired | not) and .workflow_run.head_branch == "main"
        and .workflow_run.head_repository_id == .workflow_run.repository_id))
    | sort_by(.created_at) | last | .workflow_run.id // ""'
