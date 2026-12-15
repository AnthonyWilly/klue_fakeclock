import copy
import threading

from workload.usage.heuristics.homogeneous_spread import HomogeneousSpreadHeuristic
from workload.usage.heuristics.inverse_cdf_sampling import InverseCDFSamplingHeuristic

class UsageAssignmentEngine:
    """
    Engine responsible for assigning real pod usage to emulated pods.
    The UsageManager is responsible for discovering Kubernetes pods and applying
    the resulting usage. This engine only decides the assignment.

    This module keeps a stable mapping between real pods and emulated pods for
    each workload, as well as the last decided assignment.

    On every reconciliation, the engine:
    - removes stale mappings;
    - maps newly observed real pods to available emulated pods;
    - detects whether there are more real pods or more emulated pods;
    - delegates compression/expansion behavior to the configured heuristics;
    """


    def __init__(self):
        # (namespace, workload_name) -> {
        #   "mapping": {
        #       (namespace, real_pod_name): (namespace, emulated_pod_name)
        #   },
        #   "last_assignment": {
        #       (namespace, emulated_pod_name): {"cpu": float, "memory": float}
        #   }
        # }
        self.state = {}
        # Callers serialize each workload; this guards the shared dictionary
        # when different workloads are resolved concurrently.
        self.state_lock = threading.Lock()

        # Heuristics are configured separately per resource.
        # This allows CPU and memory to use different strategies in the future,
        # even though both currently use the same compression and expansion heuristic.
        self.compression_heuristic_cpu = HomogeneousSpreadHeuristic()
        self.compression_heuristic_mem = HomogeneousSpreadHeuristic()
        self.expansion_heuristic_cpu = InverseCDFSamplingHeuristic()
        self.expansion_heuristic_mem = InverseCDFSamplingHeuristic()

    def resolve(self, workload_key, real_pods_usage, emulated_pods_limit, emulated_pods):
        """
        Args:
            workload_key:
                (namespace, workload_name)

            real_pods_usage and emulated_pods_limit:
                {
                    (namespace, pod_name): {
                        "cpu": float,
                        "memory": float
                    }
                }

            emulated_pods:
                {
                    (namespace, emulated_pod_name),
                    ...
                }

        Returns:
            {
                (namespace, emulated_pod_name): {
                    "cpu": float,
                    "memory": float
                }
            }
        """

        with self.state_lock:
            workload_state = self.state.setdefault(workload_key, {"mapping": {}, "last_assignment": {}})
        return self._resolve_state(workload_state, real_pods_usage, emulated_pods_limit, emulated_pods)

    def _resolve_state(self, workload_state, real_pods_usage, emulated_pods_limit, emulated_pods):
        """Resolve one action against ``workload_state``, updating it in place."""
        real_pods = set(real_pods_usage.keys())

        # ----------------------------
        # ===== Updating mapping =====
        # ----------------------------
        # Remove mappings whose real pod or emulated pod no longer exists.
        new_mapping = {
            real_pod: emulated_pod
            for real_pod, emulated_pod in workload_state["mapping"].items()
            if real_pod in real_pods and emulated_pod in emulated_pods
        }

        workload_state["mapping"] = new_mapping

        # mapping for newly observed pods.
        unmapped_real_pods = sorted(real_pods - set(new_mapping.keys()))
        mapped_emulated_pods = set(new_mapping.values())
        unmapped_emulated_pods = sorted(emulated_pods - mapped_emulated_pods)

        n = min(len(unmapped_real_pods), len(unmapped_emulated_pods))
        for real_pod, emulated_pod in zip(unmapped_real_pods, unmapped_emulated_pods):
            new_mapping[real_pod] = emulated_pod
        
        # calling scaling down / scaling up accordingly
        remaining_real_pods = unmapped_real_pods[n:]
        remaining_emulated_pods = unmapped_emulated_pods[n:]

        if remaining_real_pods:
            cpu_assignment = self.compression_heuristic_cpu.generate_assignment(
                real_pods_usage=real_pods_usage,
                emulated_pods_limit=emulated_pods_limit,
                mapping=new_mapping,
                remaining_real_pods=remaining_real_pods,
                resource="cpu",
            )

            mem_assignment = self.compression_heuristic_mem.generate_assignment(
                real_pods_usage=real_pods_usage,
                emulated_pods_limit=emulated_pods_limit,
                mapping=new_mapping,
                remaining_real_pods=remaining_real_pods,
                resource="memory",
            )

        elif remaining_emulated_pods:
            cpu_assignment = self.expansion_heuristic_cpu.generate_assignment(
                real_pods_usage=real_pods_usage,
                emulated_pods=emulated_pods,
                mapping=new_mapping,
                remaining_emulated_pods=remaining_emulated_pods,
                resource="cpu",
            )

            mem_assignment = self.expansion_heuristic_mem.generate_assignment(
                real_pods_usage=real_pods_usage,
                emulated_pods=emulated_pods,
                mapping=new_mapping,
                remaining_emulated_pods=remaining_emulated_pods,
                resource="memory",
            )

        else:
            cpu_assignment = self.apply_mapping(new_mapping, real_pods_usage, resource="cpu")
            mem_assignment = self.apply_mapping(new_mapping, real_pods_usage, resource="memory")
        
        # merge resource-specific assignments into the final pod assignment.
        assignment = {
            key: {
                "cpu": cpu_assignment[key],
                "memory": mem_assignment[key],
            }
            for key in cpu_assignment
        }

        workload_state["last_assignment"] = assignment

        return assignment

    @staticmethod
    def _mapping_digest(workload_state):
        return hash(frozenset(workload_state["mapping"].items()))

    def mapping_digest(self, workload_key):
        """Digest of the current real -> emulated mapping of a workload.

        Digests are only comparable within one process.
        """
        with self.state_lock:
            workload_state = self.state.get(workload_key)
        return self._mapping_digest(workload_state or {"mapping": {}})

    def project(self, workload_key, start, step, last, actions_by_step, emulated_pods_limit, emulated_pods):
        """Project the assignment of a workload from step ``start`` to ``last``.

        The projection starts from a copy of the current state, which must
        already hold the real resolution of ``start``, and never changes
        ``self.state``. Emulated pods and their limits stay fixed. For every
        multiple of ``step`` after ``start`` up to ``last``, the actions of
        ``actions_by_step[timestamp]`` (real pod usage maps, in trace order)
        are resolved in order exactly as ``resolve`` would; a step without
        action keeps the previous assignment.

        Returns ``(series, digests)``: ``series`` maps each emulated pod to
        its ``(timestamp, cpu, memory)`` for every step from ``start`` to
        ``last``, without gaps (a pod missing from a step's assignment gets
        zero there); ``digests`` holds the mapping digest of each step.
        """
        with self.state_lock:
            workload_state = copy.deepcopy(self.state.get(workload_key) or {"mapping": {}, "last_assignment": {}})
        timestamps = range(start, last + 1, step)
        assignments, digests = [], []
        assignment = workload_state["last_assignment"]
        for timestamp in timestamps:
            if timestamp != start:
                for real_pods_usage in actions_by_step.get(timestamp, ()):
                    assignment = self._resolve_state(
                        workload_state, real_pods_usage, emulated_pods_limit, emulated_pods)
            assignments.append(assignment)
            digests.append(self._mapping_digest(workload_state))
        pods = sorted({pod for assignment in assignments for pod in assignment})
        zero = {"cpu": 0, "memory": 0}
        series = {
            pod: tuple((timestamp, usage["cpu"], usage["memory"])
                       for timestamp, usage in zip(timestamps, (a.get(pod, zero) for a in assignments)))
            for pod in pods
        }
        return series, tuple(digests)

    def apply_mapping(self, mapping, real_pods_usage, resource, remaining_emulated_pods=None):
        """
        Build the initial assignment from the stable real -> emulated pod mapping.

        Mapped emulated pods initially receive the exact usage of their mapped
        real pod.

        Remaining emulated pods initially receive 0.
        """
        resource_assignment = {}

        for real_pod, emulated_pod in mapping.items():
            usage = real_pods_usage[real_pod][resource]
            resource_assignment[emulated_pod] = usage
        
        if remaining_emulated_pods:
            for emulated_pod in remaining_emulated_pods:
                resource_assignment[emulated_pod] = 0

        return resource_assignment

    def cleanup_workload(self, workload_key):
        """
        Remove all engine state for a workload.

        This should be called when the workload disappears from the emulation,
        for example when its Deployment is deleted.
        """
        with self.state_lock:
            self.state.pop(workload_key, None)