#!/bin/bash
# bash-tap tests for miniwdl's Podman task runtime. Passwordless `sudo podman` must be available.
set -o pipefail

cd "$(dirname $0)/.."
SOURCE_DIR="$(pwd)"

BASH_TAP_ROOT="tests/bash-tap"
source tests/bash-tap/bash-tap-bootstrap

export PYTHONPATH="$SOURCE_DIR:$PYTHONPATH"
miniwdl="python3 -m WDL"

if [[ -z $TMPDIR ]]; then
    TMPDIR=/tmp
fi
DN=$(mktemp -d "${TMPDIR}/miniwdl_runner_tests_XXXXXX")
DN=$(realpath "$DN")
cd $DN
echo "$DN"

plan tests 5

export MINIWDL__SCHEDULER__CONTAINER_BACKEND=podman

$miniwdl run_self_test --dir "$DN"
is "$?" "0" "run_self_test"

$miniwdl run $SOURCE_DIR/tests/task_env_inputs.wdl --dir "$DN"
is "$?" "0" "env input escaping"

git clone --depth=1 https://github.com/broadinstitute/viral-pipelines.git
cd viral-pipelines

$miniwdl run pipes/WDL/workflows/assemble_denovo.wdl \
    --path pipes/WDL/tasks --dir "$DN/assemble_denovo/." --verbose \
    -i test/input/WDL/test_inputs-assemble_denovo-local.json
is "$?" "0" "assemble_denovo success"

is "$(find "$DN/assemble_denovo" | xargs -n 1 stat -c %u | sort | uniq)" "$(id -u)" \
    "assemble_denovo artifacts all owned by $(whoami)"

# Aborting (fail_fast) must stop a running container promptly, not wait for its
# command to finish (issue #984): one scatter shard fails after a few seconds
# while the other sleeps for two minutes; miniwdl should exit well before that.
cat > "$DN/abort.wdl" <<'EOF'
version 1.2
workflow abort {
    scatter (seconds in [3, 120]) {
        call sleeper { input: seconds = seconds }
    }
}
task sleeper {
    input {
        Int seconds
    }
    command <<<
        sleep ~{seconds}
        if [ ~{seconds} -lt 60 ]; then exit 1; fi
    >>>
    output {}
}
EOF
cd "$DN"
abort_start=$(date +%s)
$miniwdl run "$DN/abort.wdl" --dir "$DN/abort_run" --verbose
abort_status="$?"
abort_elapsed=$(( $(date +%s) - abort_start ))
echo "abort exit status $abort_status after ${abort_elapsed}s"
abort_prompt=1
if [[ $abort_status -ne 0 && $abort_elapsed -lt 60 ]]; then
    abort_prompt=0
fi
is "$abort_prompt" "0" "fail_fast abort stops running podman container promptly"
