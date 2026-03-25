# Long Task — Template

## Task ID
`<TASK_ID>`

## Objective
- What “done” means in one sentence.

## Command(s)
```bash
# Exact command(s) to run:
<cmd>
```

## Job Queue
- Enqueue:
  - `openclaw-job enqueue --name "<TASK_ID>" --cwd "<dir>" --command "<cmd>"`
- jobId: `<JOB_ID>`

## Verification Gates
```bash
# Prove it worked (file exists/size, health endpoint, tests, etc.)
<verify cmd>
```

## Monitoring
- Status: `openclaw-job status <JOB_ID>`
- Logs: `openclaw-job tail <JOB_ID> -n 120`

## Escalation Triggers
- No log growth for >30 minutes
- Repeated failures / non-zero exit codes
- Disk <20GB or other resource risk
