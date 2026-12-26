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

发布和部署走两条流水线：

| 流水线 | 位置 | 做什么 |
| --- | --- | --- |
| 发布 | 本仓库 `.github/workflows/ci.yml` | 每次提交都编出镜像，在一次性的集群里真部署一遍（`deploy/smoke.sh`）。打 `v*` tag 时，把通过的镜像推到 GHCR，把部署清单 `flow-k8s-<版本>.tar.gz` 挂到 Release |
| 部署 | 你自己的**私有**部署仓库，模板是 `deploy/site` | 合并请求只检查，合入 `main` 就部署 |

部署仓库写着集群应该是什么样：

```
channels/stable、channels/canary   两个版本的部署清单，从 Release 下载后原样放进来
common/                            所有工作区共用的设置，例如 StorageClass
gateway/                           网关
workspaces/<名称>/                 一个工作区：用哪个版本、成员有谁
workspaces/<名称>/runner-*/        它的 Runner
```

改仓库就是改线上，不要再用 `kubectl` 改同样的东西，下一次部署会把它改回去。流水线没有删除权限，
只能在管理员开通的命名空间里操作；动卷和删除由集群管理员手工做，下文会写明。

---

## 1. 前提

| 需要 | 原因 |
| --- | --- |
| Kubernetes 1.29 以上 | 卷用 `ReadWriteOncePod`，整个集群同一时刻只有一个 Pod 能挂 |
| 会执行 NetworkPolicy 的网络插件 | 工作区之间靠它隔离。插件不支持时不会报错，但等于没有隔离 |
| 加密的块存储，支持快照 | 密钥和解密用的主密钥都在卷里。SQLite 的 WAL 不支持 NFS 这类网络文件系统 |
| `*.flow.example.com` 的解析和证书 | 网关按域名第一段找工作区 |

每个工作区和每台 Runner 各占一块云盘。云主机能挂的盘数有限，规划节点数时先算这个，再算内存。

## 2. 第一次安装

1. 发布一个版本。先确认 `Cargo.toml` 和 `web/src-tauri/tauri.conf.json` 里的版本号与 tag 一致，否则发布会被拦下：

   ```sh
   git tag v0.1.0 && git push origin v0.1.0
   ```

   镜像在 `ghcr.io/<owner>/flow` 和 `ghcr.io/<owner>/flow-gateway`。
   [第一次发布默认是私有的](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry)，
   到 GitHub 的 Packages 页改成公开，只需要改一次。

   `flow` 镜像里没有 git、python 之类的命令。agent 节点要用的话，在它上面再加一层，然后在 `common` 里换成自己的镜像。

2. 用模板建部署仓库，放进这个版本的清单。成员名单和内部配置都在里面，所以仓库要设成私有：

   ```sh
   cp -R deploy/site ../flow-site && cd ../flow-site && git init -b main
   for c in stable canary; do
     mkdir -p channels/$c
     curl -fL https://github.com/<owner>/flow/releases/download/v0.1.0/flow-k8s-0.1.0.tar.gz |
       tar xz --strip-components=1 -C channels/$c
   done
   ```

   再改两处：`common/kustomization.yaml` 里的 StorageClass（工作区建好后不能再改），以及按第 3 节把
   `workspaces/team-a` 换成第一个工作区。

3. 集群管理员准备流水线用的账号，给它开通网关和第一个工作区的命名空间，再放入网关证书：

   ```sh
   kubectl apply -f deployer.yaml
   ./bind-workspace.sh --gateway <第一个工作区的名称> | kubectl apply -f -
   kubectl -n flow-gateway create secret tls gateway-tls --cert=tls.crt --key=tls.key
   ```

4. 在部署仓库的「Settings → Environments」里建 `production`，限定只有 `main` 能用，再存入集群凭据：

   ```sh
   ./deployer-kubeconfig.sh | gh secret set KUBECONFIG --env production
   ```

   这个账号只能在管理员用 `bind-workspace.sh` 开通的命名空间里操作，没有删除权限，也不能通过 API 读 Secret。
   凭据泄露时，对方拿到的是这些工作区，不是整个集群。私有仓库的 Environments 要付费套餐才有，
   没有就只能存成仓库 Secret，那样能推分支的人都拿得到它。

5. 推送 `main`。流水线跑完后，把 `*.flow.example.com` 解析到网关的地址：

   ```sh
   kubectl -n flow-gateway get service gateway
   ```

不用 GitHub Actions 也可以。流水线做的事都在 `channels/stable/rollout.sh` 里：合并前跑 `rollout.sh --check`
（要有 docker），合并后跑 `rollout.sh`，它会部署到 `kubectl` 当前指向的集群。

证书续期后，更新 Secret `gateway-tls`，再执行 `kubectl -n flow-gateway rollout restart deploy/gateway`。
网关的访问日志按工作区记录，用量和审计以它为准。

## 3. 新建工作区

1. 把 `workspaces/team-a` 复制成 `workspaces/<名称>`，里面的 `team-a` 全部换成新名称。暂时不加 Runner 就删掉 `runner-a`。
2. 提合并请求。忘了改名、配置写错，都会在检查里报出来。
3. 管理员给流水线开通这个命名空间，然后合并。合并前没开通，部署会失败并停下：

   ```sh
   ./bind-workspace.sh team-b | kubectl apply -f -
   ```

4. 部署完后，管理员取出管理令牌。它在第一次部署时由流水线在集群里生成，不经过仓库：

   ```sh
   kubectl -n flow-ws-team-b get secret flow-token -o jsonpath='{.data.token}' | base64 -d
   ```

5. 打开 `https://team-b.flow.example.com`，在「设置 → 服务与连接」里填令牌。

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

要加别的种类的资源，先在 `deployer.yaml` 里给流水线相应的权限，由管理员重新应用一次。

## 4. 成员和外部系统

管理令牌等于全部权限，只留给平台管理员。成员各用各的 key，写在工作区的 `flow.toml` 里：

```sh
key=$(openssl rand -hex 32); echo "$key"; printf %s "$key" | sha256sum
```

```toml
[[api_keys]]
id = "user:alice"
token_hash = "<上面输出的 64 位十六进制>"
scopes = ["read", "write", "approve"]
expires_at = "2027-12-31T00:00:00Z"   # 可以不写
```

| scope | 能做什么 |
| --- | --- |
| `read` | 查看 |
| `write` | 改工作流、运行和取消 Run、管理密钥和触发器 |
| `approve` | 审批外部操作 |
| `admin` | 全部，还能装自定义节点、管 Runner（含查看 Runner 列表和待批操作）、改配置。等于能在容器里执行任意代码 |

除了 `admin`，各档互不包含，要哪几样就写哪几样。改动合并并部署后几秒内生效，不用重启。被移除的成员，
已经打开的页面和订阅会同时断开。

`flow.toml` 的其他分区改完要重启才生效：`kubectl -n flow-ws-team-a rollout restart statefulset/flow`。
页面上的「设置」改不了这些配置，因为文件是只读挂进去的，保存时会提示写入失败。

外部系统触发工作流，用那个 webhook 自己的调用密钥（工作流的「触发器 → 调用合同」），不要给管理令牌。

换管理令牌：

```sh
kubectl -n flow-ws-team-a patch secret flow-token -p "{\"stringData\":{\"token\":\"$(openssl rand -hex 32)\"}}"
kubectl -n flow-ws-team-a rollout restart statefulset/flow
```

成员的 key、webhook 密钥、Runner 和已发出的 `run_token` 都不受影响。

## 5. 加 Runner

Master 自己最多同时执行 16 个节点任务，默认 4 个。不够用，或者有长时间运行的 agent，就把整次 Run 交给 Runner。
交给 Runner 的 Run，开始和结束各多几秒，步骤之间没有额外延迟，所以很短的 Run 不值得交出去。

1. 签发邀请，把令牌放进集群。节点名就是 Pod 名：

   ```sh
   export FLOW_RPC=wss://team-a.flow.example.com/rpc FLOW_JOURNAL_TOKEN=<管理令牌>
   flow-cli journal agents invite runner-a-0 --label pool:build --slots 4
   kubectl -n flow-ws-team-a create secret generic runner-enrollment --from-literal=token=<邀请令牌>
   ```

   必须用 `--from-literal`。`--from-file` 会把文件末尾的换行也算进令牌，怎么都注册不上。
   邀请令牌只显示一次。弄丢或过期了，用 `flow-cli journal agents rotate runner-a-0` 重发。
   不要移除后重新邀请：名称移除后不能再用。
2. 把模板里的 `workspaces/team-a/runner-a` 复制到工作区目录，改好工作区名称和域名，合并。
3. 「Agent 节点」页面显示它在线后，删掉 Secret `runner-enrollment`。之后的凭据在 Runner 自己的卷里。
4. 工作流里写 `"runs_on": {"tags": ["pool:build"]}`，再允许这台 Runner 执行它：
   `flow-cli journal agents permission runner-a-0 <工作流 ID> --allow true`。

网关证书由私有 CA 签发时，给 Runner 和 CLI 设 `SSL_CERT_FILE`，指向包含这个 CA 的证书文件。

不再需要某台 Runner 时，先 `flow-cli journal agents drain runner-a-0`，等它手上的 Run 跑完，再
`flow-cli journal agents remove runner-a-0`。然后删掉它的目录并合并，最后由管理员删除集群里剩下的部分：

```sh
kubectl -n flow-ws-team-a delete statefulset/runner-a pvc/data-runner-a-0
```

## 6. 升级、回退、节点维护

留一个不要紧的工作区一直跟 canary：把它 `kustomization.yaml` 里的 `channels/stable` 换成 `channels/canary`。

1. 新版本先放进 canary，合并后只有它会升级：

   ```sh
   v=0.2.0
   rm -rf channels/canary && mkdir channels/canary
   curl -fL https://github.com/<owner>/flow/releases/download/v$v/flow-k8s-$v.tar.gz |
     tar xz --strip-components=1 -C channels/canary
   ```

2. 看没问题，再放进 stable，合并。其余工作区先升，网关最后升：

   ```sh
   rm -rf channels/stable && cp -R channels/canary channels/stable
   ```

每次部署都先处理 canary。原来正常的工作区这次起不来，流水线就停下，后面的都不动。部署前就没就绪的工作区不会挡住别人，
但会在最后列出来，流水线也以失败结束。

回退就是还原那次合并，不用去集群里删 Pod。数据目录两边都能直接打开。Master 和 Runner 相差一个版本时，
已经交出去的 Run 照常运行。

重启时，flow 先停止发出新的外部操作，等正在进行的结束后再退出，最多等 120 秒。这段时间仍能查看和操作，
之后有几秒连不上（在 kind 集群里测得 1.5 到 3.5 秒），页面和 Runner 会自己重连。超过 120 秒还没结束的外部操作会转为人工裁决。
要等得更久，就在工作区目录或 `common` 里同时改 `FLOW_SHUTDOWN_GRACE_SECS` 和 `terminationGracePeriodSeconds`，
后者至少多 30 秒。流水线对每个工作区最多等 5 分钟，不够就在部署仓库的 `deploy.yml` 里设 `FLOW_ROLLOUT_TIMEOUT`。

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
   `flow-cli run list --status awaiting_resume --limit 500`。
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

停下、冻结和放行都改仓库。不要用 `kubectl scale`，否则别人合并一次，工作区就会在你换卷的中途被拉起来。

1. 在工作区的 `kustomization.yaml` 里加上标了「新加」的两处，合并。canary 工作区写 `channels/canary/frozen`：

   ```yaml
   components:
     - ../../common
     - ../../channels/stable/frozen     # 新加
   replicas: [{name: flow, count: 0}]   # 新加
   ```

2. 等它停下，留住旧卷：

   ```sh
   N=flow-ws-team-a
   kubectl -n $N wait --for=delete pod/flow-0 --timeout=180s
   PV=$(kubectl -n $N get pvc data-flow-0 -o jsonpath='{.spec.volumeName}')
   kubectl patch pv "$PV" -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
   kubectl -n $N delete pvc data-flow-0
   ```

3. 用快照建一块同名的新卷，用 `kubectl apply -f` 应用：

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

4. 删掉 `replicas` 那一行，合并。工作区冻结启动。
5. 逐个核对没结束的 Run（`flow-cli run list --status running --limit 500`，一次最多列 500 条）：

   - 包括已分配和仍在排队的 Runner 任务。确认旧 Master 已停止，核对 Runner 记录、离线许可和下游操作。无法排除重复执行时取消根 Run。
   - 快照之后才创建的 Run 这里看不到。它们做过什么，只能在对方系统里查。

6. 删掉 `frozen` 那一行并合并。本地 Run 恢复执行，Runner 任务仍等待核对。按 [恢复步骤](OPS.md#64-从备份或快照恢复之后) 查看 `restore_holds` 并逐条放行。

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
然后按第 5 节换一个名称（例如 `runner-b`）重新加一台，并删掉旧的目录、StatefulSet 和 PVC。

## 10. 下线工作区

1. 从仓库里删掉它的目录，合并。集群里的工作区还在运行，流水线只会提示仓库里已经没有它。
2. 停下来，拍最后一份快照，确认快照可用：

   ```sh
   kubectl -n flow-ws-team-a scale statefulset/flow --replicas=0
   ```

3. 删除命名空间，卷和第 3 步建的绑定会一起删掉：

   ```sh
   kubectl delete namespace flow-ws-team-a
   ```

## 11. 资源和告警

| 项 | 规则 |
| --- | --- |
| Master 副本数 | 永远是 1。写权就是独占这块卷 |
| 内存上限 | `x_max` 的一半（向上取整）+ 1，单位 GiB。默认 `x_max = 4`，所以是 3 GiB。超限时整个容器被杀，Master 也在里面 |
| 卷 | 历史不回收，只增不减。写满后整个工作区停摆。扩容直接改 PVC `data-flow-0` 的大小，清单里的初始大小建好后就不能改了 |

至少要有这三条告警：

- 卷的剩余空间（kubelet 指标 `kubelet_volume_stats_available_bytes`）
- `flow-0` 超过 5 分钟不就绪
- 有 Run 处于 `awaiting_resume`

## 12. 验证到哪一步

CI 每次提交都用 `deploy/smoke.sh` 在 kind 集群里走一遍：部署两个工作区、经网关访问、令牌不通用、增删成员不重启、
加 Runner、工作区之间网络不通、坏版本停在 canary 并能退回、停下后冻结启动再放行。

开发时手工验证过、CI 里没有的：节点维护、节点失联、换卷恢复、Runner 丢盘。用的是两台工作节点加共享块设备的 kind 集群。

还没有测过：真实云盘的卸载和挂载时间、CSI 快照、节点 CPU 占满、卷写满。
