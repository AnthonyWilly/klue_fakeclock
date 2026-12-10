"""Pod annotations read by the klue-usage-from-annotation ClusterResourceUsage.

Keep the keys in sync with
kwok-karpenter-install/configuration-files/usage-from-annotation.yaml.
"""

CONTAINER = "klue.io/usage-container"
CPU = "klue.io/usage-cpu"
MEMORY = "klue.io/usage-memory"


def usage_patch(container, cpu, memory):
    """Patch that sets the static usage of one container of a pod."""
    return {"metadata": {"annotations": {CONTAINER: container, CPU: cpu, MEMORY: memory}}}


def clear_patch():
    """Patch that removes the usage annotations; KWOK then reports zero."""
    return {"metadata": {"annotations": {CONTAINER: None, CPU: None, MEMORY: None}}}
