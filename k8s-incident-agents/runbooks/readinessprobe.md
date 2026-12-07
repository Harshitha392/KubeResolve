# Readiness Probe Failures

## Symptoms
- Pod status is Running but endpoints are not ready.
- Events contain `Readiness probe failed`.

## Investigation
1. Run `kubectl describe pod <pod> -n <namespace>`.
2. Inspect the readiness probe command, HTTP path, port, initial delay, timeout, and failure threshold.
3. Check application startup logs and test the probe target locally in the container.

## Remediation
- Fix application health logic or probe configuration.
- Increase startup tolerance when the application needs more initialization time.
- Redeploy and verify readiness transitions.
