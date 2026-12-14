"""
K8SAPI is a utility class for interacting with the Kubernetes API. It provides
methods for managing nodes, namespaces, pods, deployments, stateful sets, and
custom resources, allowing for streamlined Kubernetes resource operations.
"""
from kubernetes import client, config

class TimedApiClient(client.ApiClient):
    """Supply a real request timeout, including generated calls passing None."""
    def __init__(self, configuration, timeout):
        super().__init__(configuration=configuration)
        self.request_timeout = timeout

    def call_api(self, *args, **kwargs):
        if kwargs.get('_request_timeout') is None:
            kwargs['_request_timeout'] = self.request_timeout
        return super().call_api(*args, **kwargs)


class K8SAPI:
    def __init__(self, timeout=120, pool_size=None):
        configuration = client.Configuration()
        config.load_kube_config(client_configuration=configuration)
        if pool_size is not None:
            # Concurrent callers beyond the pool size would open and discard
            # a connection per request.
            configuration.connection_pool_maxsize = max(configuration.connection_pool_maxsize, pool_size)
        api_client = TimedApiClient(configuration, timeout)
        self.v1 = client.CoreV1Api(api_client)
        self.apps_v1 = client.AppsV1Api(api_client)
        self.custom_api = client.CustomObjectsApi(api_client)
        self.autoscaling_v2 = client.AutoscalingV2Api(api_client)

    def log(self, message):
        print(f"[K8SAPI] {message}")

    # Nodes
    def create_node(self, body, **kwargs):
        return self.v1.create_node(body=body, **kwargs)

    def list_node(self, **kwargs):
        return self.v1.list_node(**kwargs)
    
    def read_node(self, name, **kwargs):
        return self.v1.read_node(name=name, **kwargs)

    def patch_node(self, name, body, **kwargs):
        return self.v1.patch_node(name=name, body=body, **kwargs)

    # Namespaces
    def list_namespace(self, **kwargs):
        return self.v1.list_namespace(**kwargs)
    
    def read_namespace(self, name, **kwargs):
        return self.v1.read_namespace(name=name, **kwargs)

    def create_namespace(self, body, **kwargs):
        return self.v1.create_namespace(body=body, **kwargs)

    # Pods
    def list_pod_for_all_namespaces(self, **kwargs):
        return self.v1.list_pod_for_all_namespaces(**kwargs)
    
    def list_namespaced_pod(self, namespace, label_selector=None, **kwargs):
        return self.v1.list_namespaced_pod(
            namespace=namespace,
            label_selector=label_selector, **kwargs
        )

    def patch_namespaced_pod(self, name, namespace, body, **kwargs):
        return self.v1.patch_namespaced_pod(name=name, namespace=namespace, body=body, **kwargs)

    # Deployments
    def read_namespaced_deployment(self, name, namespace, **kwargs):
        return self.apps_v1.read_namespaced_deployment(name=name, namespace=namespace, **kwargs)

    def create_namespaced_deployment(self, namespace, body, **kwargs):
        return self.apps_v1.create_namespaced_deployment(namespace=namespace, body=body, **kwargs)

    def patch_namespaced_deployment(self, name, namespace, body, **kwargs):
        return self.apps_v1.patch_namespaced_deployment(name=name, namespace=namespace, body=body, **kwargs)

    def patch_namespaced_deployment_scale(self, name, namespace, body, **kwargs):
        return self.apps_v1.patch_namespaced_deployment_scale(name=name, namespace=namespace, body=body, **kwargs)

    def delete_namespaced_deployment(self, name, namespace, **kwargs):
        return self.apps_v1.delete_namespaced_deployment(name=name, namespace=namespace, **kwargs)
    
    def delete_namespaced_stateful_set(self, name, namespace, **kwargs):
        return self.apps_v1.delete_namespaced_stateful_set(name=name, namespace=namespace, **kwargs)

    # StatefulSets
    def patch_namespaced_stateful_set_scale(self, name, namespace, body, **kwargs):
        return self.apps_v1.patch_namespaced_stateful_set_scale(name=name, namespace=namespace, body=body, **kwargs)

    # HPA
    def read_namespaced_horizontal_pod_autoscaler(self, name, namespace, **kwargs):
        return self.autoscaling_v2.read_namespaced_horizontal_pod_autoscaler(name=name, namespace=namespace, **kwargs)

    def create_namespaced_horizontal_pod_autoscaler(self, namespace, body, **kwargs):
        return self.autoscaling_v2.create_namespaced_horizontal_pod_autoscaler(namespace=namespace, body=body, **kwargs)

    def patch_namespaced_horizontal_pod_autoscaler(self, name, namespace, body, **kwargs):
        return self.autoscaling_v2.patch_namespaced_horizontal_pod_autoscaler(name=name, namespace=namespace, body=body, **kwargs)

    def delete_namespaced_horizontal_pod_autoscaler(self, name, namespace, **kwargs):
        return self.autoscaling_v2.delete_namespaced_horizontal_pod_autoscaler(name=name, namespace=namespace, **kwargs)

    # Custom Objects (Karpenter e outros CRDs)
    def create_cluster_custom_object(self, group, version, plural, body, **kwargs):
        return self.custom_api.create_cluster_custom_object(group=group, version=version, plural=plural, body=body, **kwargs)
    
    def get_cluster_custom_object(self, group, version, plural, name, **kwargs):
        return self.custom_api.get_cluster_custom_object(group=group, version=version, plural=plural, name=name, **kwargs)

    def list_cluster_custom_object(self, group, version, plural, **kwargs):
        return self.custom_api.list_cluster_custom_object(group=group, version=version, plural=plural, **kwargs)

    def patch_cluster_custom_object(self, group, version, plural, name, body, **kwargs):
        return self.custom_api.patch_cluster_custom_object(group=group, version=version, plural=plural, name=name, body=body, **kwargs)

    # Custom Objects Namespaced (ServiceMonitor, PrometheusRule, etc.)
    def create_namespaced_custom_object(self, group, version, namespace, plural, body, **kwargs):
        return self.custom_api.create_namespaced_custom_object(group=group, version=version, namespace=namespace, plural=plural, body=body, **kwargs)

    def get_namespaced_custom_object(self, group, version, namespace, plural, name, **kwargs):
        return self.custom_api.get_namespaced_custom_object(group=group, version=version, namespace=namespace, plural=plural, name=name, **kwargs)

    def list_namespaced_custom_object(self, group, version, namespace, plural, **kwargs):
        return self.custom_api.list_namespaced_custom_object(group=group, version=version, namespace=namespace, plural=plural, **kwargs)

    def patch_namespaced_custom_object(self, group, version, namespace, plural, name, body, **kwargs):
        return self.custom_api.patch_namespaced_custom_object(group=group, version=version, namespace=namespace, plural=plural, name=name, body=body, **kwargs)

    def delete_namespaced_custom_object(self, group, version, namespace, plural, name, **kwargs):
        return self.custom_api.delete_namespaced_custom_object(group=group, version=version, namespace=namespace, plural=plural, name=name, **kwargs)

    # Infrastructure creation and deletion
    def create_infrastructure_object(self, body, group=None, version=None, plural=None, **kwargs):
        kind = body.get("kind", "")

        if kind == "Node":
            return self.create_node(body=body, **kwargs)

        if not all([group, version, plural]):
            self.log("[ERROR] For CRDs, the parameters group, version, and plural are mandatory.")
            raise ValueError()

        return self.create_cluster_custom_object(
            group=group,
            version=version,
            plural=plural,
            body=body,
            **kwargs
        )

    def patch_infrastructure_object(self, body, group=None, version=None, plural=None, name=None, **kwargs):
        kind = body.get("kind", "")
        name = body.get("metadata", {}).get("name", name)

        if kind == "Node":
            return self.patch_node(name=name, body=body, **kwargs)

        if not all([group, version, plural]):
            self.log("[ERROR] For CRDs, the parameters group, version, and plural are mandatory.")
            raise ValueError()

        return self.patch_cluster_custom_object(
            group=group,
            version=version,
            plural=plural,
            name=name,
            body=body,
            **kwargs
        )

    def delete_infrastructure_object(self, name):
        return self.v1.delete_node(name=name)
    
    def delete_cluster_custom_object(self, group, version, plural, name, **kwargs):
        return self.custom_api.delete_cluster_custom_object(group=group, version=version, plural=plural, name=name, **kwargs)