# OOMKilled

## Symptoms
- Pod restarts and reason is `OOMKilled`
- Container memory usage approaches or exceeds its limit
- `kubectl describe pod` shows an exit code of 137

## Investigation
1. Inspect container status and resource usage:
   `kubectl describe pod <pod> -n <namespace>`
   `kubectl top pod <pod> -n <namespace>`
2. Review application memory growth and garbage collection logs.
3. Compare usage with requests and limits in the workload manifest.

## Remediation
- Correct a memory leak or excessive allocation in the application.
- Set accurate memory requests and limits after measuring stable usage.
- Restart or redeploy only after the resource configuration is corrected.
