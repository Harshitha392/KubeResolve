# Missing ConfigMap or Secret

## Symptoms
- Pod cannot start.
- Events mention a missing ConfigMap or Secret.
- Logs mention configuration or environment variables not found.

## Investigation
1. Run `kubectl describe pod <pod> -n <namespace>`.
2. Verify referenced ConfigMap and Secret names and namespaces.
3. Inspect workload volume and environment variable configuration.

## Remediation
- Create or restore the missing configuration object.
- Correct workload references and key names.
- Restart or redeploy the workload, then verify it becomes ready.
