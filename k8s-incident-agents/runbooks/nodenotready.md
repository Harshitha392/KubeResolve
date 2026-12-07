# Node NotReady

## Symptoms
- Node status is `NotReady`.
- Pods are evicted, pending rescheduling, or report node-related events.

## Investigation
1. Run `kubectl get nodes` and `kubectl describe node <node>`.
2. Check kubelet, container runtime, network, disk pressure, memory pressure, and PID pressure.
3. Inspect control-plane and node logs using the cluster operating procedures.

## Remediation
- Resolve node pressure or networking/runtime failures.
- Restart or repair the node through the approved infrastructure workflow.
- Verify node Ready status and workload rescheduling.
