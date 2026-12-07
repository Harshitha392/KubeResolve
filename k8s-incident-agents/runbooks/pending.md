# Pending Pods

## Symptoms
- Pod remains in `Pending` state.
- Events mention `Unschedulable`, insufficient CPU, insufficient memory, or scheduling constraints.

## Investigation
1. Run `kubectl describe pod <pod> -n <namespace>`.
2. Review scheduler events and node capacity.
3. Check node selectors, taints, tolerations, affinity rules, PVC availability, and resource requests.

## Remediation
- Correct missing capacity or scheduling constraints.
- Adjust requests only after validating workload resource needs.
- Resolve unattached or unbound volumes and verify the pod reaches `Running`.
