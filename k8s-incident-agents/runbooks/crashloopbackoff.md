# CrashLoopBackOff

## Symptoms
- Pod repeatedly restarts
- Status is `CrashLoopBackOff`
- Container exits shortly after starting

## Investigation
1. Run `kubectl get pod <pod> -n <namespace>`.
2. Inspect events and configuration:
   `kubectl describe pod <pod> -n <namespace>`.
3. Check the current logs and previous container logs:
   `kubectl logs <pod> -n <namespace>`
   `kubectl logs <pod> -n <namespace> --previous`

## Common Causes
- Application startup failure
- Missing environment variable or ConfigMap
- Invalid command or arguments
- Port or file permission issue

## Remediation
Fix the root cause in the application or configuration, update the deployment, and verify restart counts return to zero.
