# TriQueue Workflow Recipes

## 1. GPU Job Script with `# tri_*` Headers

Save on shared storage (e.g. `/shared/work/train.sh`):

```bash
#!/usr/bin/env bash
# tri_name: resnet-train
# tri_cpu: 4
# tri_mem: 16G
# tri_gpu: 1
# tri_timeout: 14400
# tri_output: logs/train-%j.out
# tri_error: logs/train-%j.err

set -Eeuo pipefail
echo "Running task $TRI_TASK_ID on $(hostname) with GPUs=$CUDA_VISIBLE_DEVICES"
python3 train.py --epochs 50
```

Submit directly (headers are parsed only when submitting the script path itself):

```bash
tri sub --request-id "resnet-train-run1" --json -- /shared/work/train.sh
```

CLI flags override `# tri_*` headers (for example, add `-g 2` or `--mail-type end,fail`).

## 2. Multi-Step DAG Pipeline (`--after`)

Chain preprocessing -> training -> evaluation without blocking the agent:

```bash
prep_id=$(tri sub -n prep -c 4 -m 8G --chdir /shared/exp --json -- python3 prep.py | jq -r '.task.id')
train_id=$(tri sub -n train -c 8 -m 32G -g 1 --after "$prep_id" --chdir /shared/exp --json -- python3 train.py | jq -r '.task.id')
eval_id=$(tri sub -n eval -c 2 -m 8G --after "$train_id" --chdir /shared/exp --json -- python3 eval.py | jq -r '.task.id')
```

If `prep` fails or is cancelled, `train` and `eval` automatically transition to `blocked`.

## 3. High-I/O Scratch Workflow (`--scratch-cwd`)

Keep temporary files off NFS by running in node-local scratch and copying results back:

```bash
#!/usr/bin/env bash
# tri_name: preprocess
# tri_cpu: 4
# tri_mem: 8G
# tri_scratch: true

set -Eeuo pipefail
cp "$TRI_JOB_CWD/raw.tar.gz" "$TRI_SCRATCH/"
tar -xzf "$TRI_SCRATCH/raw.tar.gz" -C "$TRI_SCRATCH"
python3 "$TRI_JOB_CWD/process.py" "$TRI_SCRATCH" "$TRI_SCRATCH/out.parquet"
cp "$TRI_SCRATCH/out.parquet" "$TRI_JOB_CWD/out.parquet"
```

## 4. Idempotent Submission & Lookup

When an agent or workflow runner might retry after a timeout or disconnect:

```bash
tri sub \
  --external-id "pipeline-42-step-train" \
  --request-id "pipeline-42-step-train-v1" \
  -c 4 -m 16G -g 1 \
  --chdir /shared/exp \
  --json -- python3 train.py

# Later lookup without tracking the numeric ID:
tri show --external-id "pipeline-42-step-train" --json
```

Repeating the same `--request-id` or `--external-id` with the exact same spec returns
`{ "task": ..., "created": false, "deduplicated": true }`.

## 5. Passing Secrets Safely

```bash
# Good: delivered via private 0600 file on the compute node, redacted from other users
tri sub --env "HF_TOKEN=$HF_TOKEN" --chdir /shared/exp --json -- python3 download.py

# Bad: visible in `tri show` and process listings
# tri sub -- python3 download.py --token "$HF_TOKEN"
```

## 6. Short GPU Smoke Test + Failure Triage

```bash
task_id=$(tri sub -n smoke -c 1 -m 1G -g 1 --timeout 60 --json -- python3 -c "import torch; print(torch.cuda.is_available())" | jq -r '.task.id')
if ! tri wait "$task_id" --json; then
  tri show "$task_id" --history --events --json
  tri log "$task_id"
  tri log "$task_id" --stderr
fi
```
