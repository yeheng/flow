# 在 Kubernetes 上部署多个工作区

> 状态：**当前代码实际语义**（2026-12-25）。为什么这样设计见 [ADR 0004](adr/0004-multi-tenant-distributed.md)；
> 单机部署、配置项和故障处置见 [OPS.md](OPS.md)。

一个团队用一个工作区。一个工作区就是一个命名空间、一个 `flow-journal-server`、一块卷和一个子域名，
工作区之间不共享进程、密钥和数据。某个工作区忙不过来，就给它加 Runner。

```
https://team-a.flow.example.com ─┐
https://team-b.flow.example.com ─┤ 网关（nginx，2 副本，所有工作区共用）
                                 ├─ flow-ws-team-a：flow-0 + 卷，runner-a-0 + 卷 …
                                 └─ flow-ws-team-b：flow-0 + 卷
```

清单在 `deploy/k8s`：`gateway`、`workspace`、`runner` 是公用部分，`frozen` 只在恢复时用，
`example` 是写法示例。下文的工作区目录都放在 `deploy/k8s/workspaces/<名称>`。

---

## 1. 前提

| 需要 | 原因 |
| --- | --- |
| Kubernetes 1.29 以上 | 卷用 `ReadWriteOncePod`，整个集群同一时刻只有一个 Pod 能挂 |
| 会执行 NetworkPolicy 的网络插件 | 工作区之间靠它隔离。插件不支持时不会报错，但等于没有隔离 |
| 加密的块存储，支持快照 | 密钥和解密用的主密钥都在卷里。SQLite 的 WAL 不支持 NFS 这类网络文件系统 |
| `*.flow.example.com` 的解析和证书 | 网关按域名第一段找工作区 |

每个工作区和每台 Runner 各占一块云盘。云主机能挂的盘数有限，规划节点数时先算这个，再算内存。

构建并推送两个镜像：

```sh
docker build -f deploy/Dockerfile --target flow -t registry.example.com/flow:1.0.0 .
docker build -f deploy/Dockerfile --target gateway -t registry.example.com/flow-gateway:1.0.0 .
```

`flow` 镜像里没有 git、python 之类的命令。agent 节点要用的话，在它上面再加一层。

## 2. 安装网关

在 `deploy/k8s/example/gateway` 里改好镜像地址，然后：

```sh
kubectl apply -k deploy/k8s/example/gateway
kubectl -n flow-gateway create secret tls gateway-tls --cert=tls.crt --key=tls.key
kubectl -n flow-gateway get service gateway      # 把 *.flow.example.com 解析到它的地址
```

证书续期后，更新这个 Secret，再执行 `kubectl -n flow-gateway rollout restart deploy/gateway`。
网关的访问日志按工作区记录，用量和审计以它为准。

## 3. 新建工作区

1. 把 `deploy/k8s/example/team-a` 复制成 `deploy/k8s/workspaces/<名称>`，里面的 `team-a` 全部换成新名称，
   改好镜像地址和 StorageClass。暂时不加 Runner 就删掉 `runner-a` 目录。
2. 应用，再生成管理令牌：

   ```sh
   kubectl apply -k deploy/k8s/workspaces/team-b
   kubectl -n flow-ws-team-b create secret generic flow-token --from-literal=token="$(openssl rand -hex 32)"
   kubectl -n flow-ws-team-b rollout status statefulset/flow
   ```

   必须用 `--from-literal`。`--from-file` 会把文件末尾的换行也算进令牌，之后怎么填都不对。
3. 打开 `https://team-b.flow.example.com`，在「设置 → 服务与连接」里填令牌。

名称就是域名第一段，定了不要改，工作区删掉后也不要给别人用：Runner 的凭据和发出去的链接都认这个域名。

工作区默认只能访问公网，够不着内网、云元数据和别的工作区。要调内网服务，就在它的目录里加一条策略，
并写进 `kustomization.yaml` 的 `resources`：

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: allow-erp}
spec:
  podSelector: {}
  policyTypes: [Egress]
  egress:
    - to: [{ipBlock: {cidr: 10.20.3.0/24}}]
      ports: [{port: 443}]
```

## 4. 成员和外部系统

管理令牌等于全部权限，只留给平台管理员。成员各用各的 key，写在工作区的 `config.yaml` 里：

```sh
key=$(openssl rand -hex 32); echo "$key"; printf %s "$key" | sha256sum
```

| scope | 能做什么 |
| --- | --- |
| `read` | 查看 |
| `write` | 改工作流、运行和取消 Run、管理密钥和触发器 |
| `approve` | 审批外部操作 |
| `admin` | 全部，还能装自定义节点、管 Runner、改配置。等于能在容器里执行任意代码 |

除了 `admin`，各档互不包含，要哪几样就写哪几样。改完之后：

```sh
kubectl apply -k deploy/k8s/workspaces/team-a
kubectl -n flow-ws-team-a annotate pod flow-0 flow/config-at="$(date +%s)" --overwrite
```

加了第二条约 1 秒生效，不加也会生效，最慢约 90 秒。不用重启。被移除的成员，已经打开的页面和订阅会同时断开。

外部系统触发工作流，用那个 webhook 自己的调用密钥（工作流的「触发器 → 调用合同」），不要给管理令牌。

换管理令牌：更新 Secret `flow-token`，再重启 `statefulset/flow`。成员的 key、webhook 密钥、Runner 和已发出的
`run_token` 都不受影响。

## 5. 加 Runner

Master 自己最多同时执行 16 个节点任务，默认 4 个。不够用，或者有长时间运行的 agent，就把整次 Run 交给 Runner。
交给 Runner 的 Run，开始和结束各多几秒，步骤之间没有额外延迟，所以很短的 Run 不值得交出去。

1. 把 `deploy/k8s/example/team-a/runner-a` 复制到工作区目录，改好名称、域名和镜像地址。
2. 签发邀请。节点名就是 Pod 名：

   ```sh
   export FLOW_RPC=wss://team-a.flow.example.com/rpc FLOW_JOURNAL_TOKEN=<管理令牌>
   flow-cli journal agents invite runner-a-0 --label pool:build --slots 4
   kubectl -n flow-ws-team-a create secret generic runner-enrollment --from-literal=token=<邀请令牌>
   kubectl apply -k deploy/k8s/workspaces/team-a/runner-a
   ```

   邀请令牌只显示一次。弄丢或过期了，用 `flow-cli journal agents rotate runner-a-0` 重发。
   不要移除后重新邀请：名称移除后不能再用。
3. 「Agent 节点」页面显示它在线后，删掉 Secret `runner-enrollment`。之后的凭据在 Runner 自己的卷里。
4. 工作流里写 `"runs_on": {"tags": ["pool:build"]}`，再允许这台 Runner 执行它：
   `flow-cli journal agents permission runner-a-0 <工作流 ID> --allow true`。

网关证书由私有 CA 签发时，给 Runner 和 CLI 设 `SSL_CERT_FILE`，指向包含这个 CA 的证书文件。

## 6. 升级、回退、节点维护

改 `kustomization.yaml` 里的 `newTag`，再 `kubectl apply -k`。先升一个工作区，看没问题再升其他的，同时在线的版本不要超过两个。
回退就是把 `newTag` 改回去，数据目录两边都能直接打开。Master 和 Runner 相差一个版本时，已经交出去的 Run 照常运行。

重启时，flow 先停止发出新的外部操作，等正在进行的结束后再退出，最多等 120 秒。这段时间仍能查看和操作，
之后有几秒连不上（演练中 1.5 到 3.5 秒），页面和 Runner 会自己重连。超过 120 秒还没结束的外部操作会转为人工裁决。
要等得更久，就在工作区目录里同时改 `FLOW_SHUTDOWN_GRACE_SECS` 和 `terminationGracePeriodSeconds`，后者至少多 30 秒。

节点维护用 `kubectl drain <节点> --ignore-daemonsets --delete-emptydir-data`，工作区会带着卷换到别的节点，效果和升级一样。

不要用 `kubectl delete pod --force`。它不等进程真的退出，就允许再起一个。

## 7. 节点突然失联

工作区会一直停着，Kubernetes 不会自动在别处再起一个。这是有意的：从外面分不清机器是死了还是网络断了，
两个 Master 同时在跑，外部操作就会重复。

1. 到云控制台或机房确认这台机器已经断电。`NotReady` 不能当作证据。
2. 打上污点，工作区会在别的节点接管原来的卷：

   ```sh
   kubectl taint node <节点> node.kubernetes.io/out-of-service=nodeshutdown:NoExecute
   ```

3. 查断电时结果不明的外部操作，按 [OPS.md §6.2](OPS.md#62-awaiting_resume-处置流程) 裁决：
   `flow-cli run list --status awaiting_resume`。
4. 机器修好并重启之后，去掉污点：

   ```sh
   kubectl taint node <节点> node.kubernetes.io/out-of-service-
   ```

节点失联 6 分钟后，控制器默认会强制卸卷。自建集群建议给 `kube-controller-manager` 加上
`--disable-force-detach-on-timeout` 关掉它。托管集群改不了也不会重复外呼：旧进程失去卷就写不了授权，没有授权就发不出外部操作。

## 8. 备份和恢复

定期给卷 `data-flow-0` 拍快照，不需要停机。不要只备份 `flow.sqlite`：Runner 的分配记录、密钥和节点包也在这块卷里，
必须是同一时刻的。快照之后的数据找不回来，所以间隔就是你能接受的丢失时长。

`VolumeSnapshotClass` 的 `deletionPolicy` 要设成 `Retain`，否则删命名空间时快照会一起消失。

### 8.1 从快照恢复

恢复出来的工作区停在过去，不知道快照之后发生过什么。直接启动，会把已经做过的外部操作再做一遍，
所以先冻结启动，核对完再放行。冻结期间只能查看和取消 Run：不派发、不触发定时任务、不接 Runner，`/invoke` 和 `/hooks` 返回 503。

1. 停下来，留住旧卷：

   ```sh
   N=flow-ws-team-a
   kubectl -n $N scale statefulset/flow --replicas=0
   kubectl -n $N wait --for=delete pod/flow-0 --timeout=180s
   PV=$(kubectl -n $N get pvc data-flow-0 -o jsonpath='{.spec.volumeName}')
   kubectl patch pv "$PV" -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
   kubectl -n $N delete pvc data-flow-0
   ```

2. 用快照建一块同名的新卷，用 `kubectl apply -f` 应用：

   ```yaml
   apiVersion: v1
   kind: PersistentVolumeClaim
   metadata: {name: data-flow-0, namespace: flow-ws-team-a}
   spec:
     accessModes: [ReadWriteOncePod]
     storageClassName: encrypted-block
     dataSource: {apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: <快照名>}
     resources: {requests: {storage: 20Gi}}
   ```

3. 在工作区的 `kustomization.yaml` 里加一行 `components: [../../frozen]`，执行 `kubectl apply -k`。
4. 逐个核对没结束的 Run（`flow-cli run list --status running`）：

   - 详情页标着 Runner 名称的不用管。放行后，Runner 会把快照之后的进度补上来。
   - 其余的，到对方系统查它在快照之后有没有继续往前走。走了就取消，没走就留着。
   - 快照之后才创建的 Run 这里看不到。它们做过什么，只能在对方系统里查。

5. 删掉 `components` 那一行，再执行一次 `kubectl apply -k`，工作区恢复运行。

调用方在快照之后发起的请求，如果用同一个 `Idempotency-Key` 重试，会再执行一次，因为那条记录已经丢了。
放行前先告诉它们。

### 8.2 搬家

换 StorageClass、可用区或集群，也是上面这几步：先停下来，再拍快照，用它建新卷，然后启动。
停机之后没有新的进展，所以不需要冻结。域名不变，Runner 会自己连回来。

## 9. Runner 的卷丢了

不能用原来的名称重建，也不要用 `agents rotate`。执行进度只存在丢掉的卷里，换一份新凭据接不上，
它手上的 Run 会一直停在运行中。

```sh
flow-cli journal agents remove runner-a-0 --force
```

它手上没跑完的 Run 会在 10 秒左右记为失败。到对方系统核对它们做到了哪一步，再决定要不要重跑。
然后按第 5 节换一个名称（例如 `runner-b`）重新加一台。

## 10. 下线工作区

删除命名空间会连卷一起删掉。先把它停下来，拍最后一份快照，确认快照可用，再执行：

```sh
kubectl delete -k deploy/k8s/workspaces/team-a
```

## 11. 资源和告警

| 项 | 规则 |
| --- | --- |
| Master 副本数 | 永远是 1。写权就是独占这块卷 |
| 内存上限 | `x_max` 的一半（向上取整）+ 1，单位 GiB。默认 `x_max = 4`，所以是 3 GiB。超限时整个容器被杀，Master 也在里面 |
| 卷 | 历史不回收，只增不减。写满后整个工作区停摆 |

至少要有这三条告警：

- 卷的剩余空间（kubelet 指标 `kubelet_volume_stats_available_bytes`）
- `flow-0` 超过 5 分钟不就绪
- 有 Run 处于 `awaiting_resume`

## 12. 还没验证的

以上步骤在 kind 集群（Kubernetes 1.31，两台工作节点，共享块设备）上演练过。真实云盘的卸载和挂载时间、CSI 快照、
节点 CPU 占满和卷写满还没有测。上线前，在目标集群把第 7 节和第 8 节各演练 3 次。
