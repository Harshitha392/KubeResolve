# ImagePullBackOff

## Symptoms
- Pod status is `ErrImagePull` or `ImagePullBackOff`
- Container image cannot be pulled from the registry

## Investigation
1. Describe the pod:
   `kubectl describe pod <pod> -n <namespace>`
2. Verify image name, tag, registry, and image pull secrets.
3. Test registry connectivity and credentials from an authorized environment.

## Common Causes
- Typo in image name or tag
- Private registry authentication failure
- Missing or misconfigured `imagePullSecrets`
- Registry unavailable or rate-limited

## Remediation
Correct the image reference or credentials and update the workload. Verify the pod reaches `Running` and the image pull events stop.
