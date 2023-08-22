# Steps

1. Get the multicluster-controlplane kubeconfig
    ```
    kubectl -n multicluster-controlplane get secrets multicluster-controlplane-kubeconfig -ojsonpath='{.data.kubeconfig}' | base64 -d > multicluster-controlplane.kubeconfig
    ```

2. Prepare the runtime environment for work hub controller in the multicluster-controlplane
    - create a namespace `multicluster-controlplane` in the multicluster-controlplane
      ```
      kubectl --kubeconfig <the path of multicluster-controlplane.kubeconfig> create namespace multicluster-controlplane
      ```
    - add a `requestheader-client-ca-file` to the configmap `kube-system/extension-apiserver-authentication` in the multicluster-controlplane
      * find a `requestheader-client-ca-file` from a cluster comfigmap
        ```
        kubectl -n kube-system get cm extension-apiserver-authentication -ojsonpath='{.data.requestheader-client-ca-file}' > requestheader-client-ca-file.ca
        ```
      * add the `requestheader-client-ca-file.ca` to the multicluster-controlplane configmap `kube-system/extension-apiserver-authentication`
        ```
        kubectl --kubeconfig multicluster-controlplane.kubeconfig -n kube-system edit cm extension-apiserver-authentication

        apiVersion: v1
        data:
          client-ca-file: |
            ...
          requestheader-client-ca-file: |
            <add the requestheader-client-ca-file>
        ```

2. Apply the `manifestworkreplicasets.crd.yaml` to the multicluster-controlplane
    ```
    kubectl --kubeconfig <the path of multicluster-controlplane.kubeconfig> apply -f manifestworkreplicasets.crd.yaml
    ```

3. Deploy the work hub controller on the cluster
    ```
    kubectl -n multicluster-controlplane apply -k .
    ```

4. Create your `ManifestWorkReplicaSet` in the multicluster-controlplane
