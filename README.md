# Flow

在自己的电脑上编排和运行工作流。桌面版自带执行器和本地数据库，打开就能用，无需账号、Docker 或单独启动服务。

## 安装桌面版

在 [Releases](https://github.com/yeheng/flow/releases) 选择与你的电脑匹配的压缩包。文件名中的版本号会随发布变化。

| 电脑 | 文件名结尾 | 解压后 |
| --- | --- | --- |
| Mac，Apple 芯片 | `macos-aarch64.zip` | 把 Flow 拖入「应用程序」并打开 |
| Mac，Intel 芯片 | `macos-x86_64.zip` | 把 Flow 拖入「应用程序」并打开 |
| Windows x64 | `windows-x86_64-portable.zip` | 保留整个文件夹，双击 `Flow.exe`，需要 WebView2 |
| Linux x64 | `linux-x86_64.zip` | 允许执行 `.AppImage` 后打开，或在 Debian / Ubuntu 安装 `.deb` |

## 第一次运行

打开 Flow，在空白工作区点击 **运行示例**。Flow 会保存、发布并运行一个订单计算流程。输入是每件 12 元、共 3 件，输出应为 **36 元**。整个示例可以离线运行。

点击结果页顶部的「示例 · 计算订单金额」进入画布。也可以从「工作流」新建或导入自己的流程。

**数据与升级**　数据默认保存在用户主目录的 `.flow` 文件夹。升级前完全退出 Flow，备份这个文件夹，再替换应用或整个便携版目录。备份中包含密钥，请妥善保管。

**防止丢失修改**　画布、Raw JSON 或执行器、Harness 配置有未保存的修改时，桌面版退出前会提醒。选择「返回编辑」即可继续。看到「本地已暂存」后，重新打开同一环境下的工作流可以选择「恢复到 JSON」核对内容。暂存只保留在本机，清理应用缓存数据可能丢失，请及时保存。

**草稿与正式版**　修改画布后，点击「试运行」可保存并执行当前草稿。试运行需要管理员权限，脚本、网络请求和写入都真实生效。定时任务和 Webhook 继续使用已发布的版本。提交后连接中断时，先查询回执或重新连接，避免重复执行。

**本机自动化**　先发布工作流，再到「触发器」选择时间。默认只补最近一次，也可以跳过已错过的分钟或最多补最近三次。补跑可能并行执行，涉及付款、发送消息等操作时请谨慎选择。最小化后调度继续。桌面版在数据根目录的 `desktop-http.port` 记录本机端口，发生冲突会提示本次临时地址。为 Webhook 设置调用密钥后再从本机调用。

退出应用后，定时任务和 Webhook 也会停止。需要全天运行时，参阅[单机服务部署](docs/OPS.md)。另有[多工作区部署](docs/KUBERNETES.md)和[源码开发说明](web/README.md)。

## 发布前测试

在画布点击 **模拟运行**，保存当前修改并选择同一工作流已结束的历史运行。Flow 会创建一条回归记录，复用历史输入、时钟、随机种子和外部结果，不会发布草稿或重新发起业务请求。缺少外部响应、请求指纹改变或没有对应的人工输入时，查看报告中的“证据不足”。只有已保存的根版本可以作为草稿，子流程使用已发布版本。没有历史时，可先使用下面的单节点调试。**试运行**仍会进行真实调用。

双击节点，打开 **调试当前节点**。可直接测试未保存的脚本和条件表达式。选择历史运行可复用该节点的实际输入，也可手动填写工作流输入及以节点 ID 为键的前驱输出。点击 **固定输出** 后，在直接下游的手工输入里选择 **填入固定的前驱输出**。固定的是经过脱敏的副本，切换工作流或环境后清除，不参与发布、定时任务和历史回归。

调试 HTTP、模型和其他外部节点时可填模拟输出。能构造请求且指纹匹配时可复用历史结果。模拟值仅供检查下游逻辑，不能证明新提示词、脚本或外部服务能正常工作。调试需要本地执行器。单节点调试和草稿回归均限管理员，请仅使用可信脚本和数据。

## 使用 flow-cli

保持桌面版运行，在 **设置 → 执行器 → 本机命令行** 点击 **启用命令行**。开关默认关闭，仅本次启动有效。启用期间，能读取数据目录中 `desktop-cli.json` 的本机程序可修改、发布、删除和运行工作流。请勿分享该文件，用完可随时关闭。

桌面包内的 `flow-cli` 与 Flow 主程序在同一目录。以下示例假设它已在 `PATH` 中，也可直接使用对应路径。

| 平台 | 命令路径 |
| --- | --- |
| macOS | `/Applications/Flow.app/Contents/MacOS/flow-cli` |
| Windows 便携版 | 在解压目录运行 `.\flow-cli.exe` |
| Linux | 安装 deb 后使用 `/usr/bin/flow-cli`，AppImage 可用 `--appimage-extract` 解出 `squashfs-root/usr/bin/flow-cli` |
| 源码 | 在仓库根目录执行 `cargo build --locked -p flow-cli`，使用 `target/debug/flow-cli` |

运行过上面的订单示例后，可在可写目录中导出、校验，再换个名字导入并运行。最后一条命令应输出金额 36。

```sh
flow-cli --desktop list
flow-cli --desktop export '示例 · 计算订单金额' -o order.workflow.json
flow-cli --desktop validate order.workflow.json
flow-cli --desktop import order.workflow.json --name order-copy
flow-cli --desktop run order-copy --input '{"单价":12,"数量":3}'
```

- `validate` 不写入数据。`import` 接受导出的 JSON 或裸定义，**默认按名称新建或更新并发布**。只保存草稿用 `--no-publish`，已有发布不会撤销。
- `export` 默认取最新保存的版本，可能包含草稿。用 `--version 1` 指定版本，省略 `-o` 输出到终端，指定文件将覆盖同名文件。
- `run` 默认运行最新已发布版本。用 `workflow versions order-copy` 查看版本，`run order-copy --preview --version 2` 试运行已保存的草稿，脚本和外部调用会真实执行。工作流重名时请用 ID，与子命令同名时用 `run start 名称`。
- 输入可用 `--input @input.json` 或 `--input -` 读取标准输入。长任务用 `run order-copy --detach` 获取运行 ID，再用 `run wait 运行ID` 等待或 `run get 运行ID` 查看。默认等待 120 秒，超时不会取消运行。脚本可加 `--json`。

若使用了 `FLOW_DESKTOP_DATA_DIR` 或 `FLOW_HOME`，请让终端与桌面版指向同一目录。连接独立服务时，省略 `--desktop`，设置 `FLOW_RPC` 和 `FLOW_JOURNAL_TOKEN`。原有 `workflow import`、`workflow export` 和 `run start` 仍可用，`journal` 管理命令仅限独立服务。

## 使用 Playwright 浏览器节点

桌面版自带 Node.js、Playwright 和 Chromium（含无头模式）。首次使用自动在本地校验并解压，无需联网或配置环境变量。Full 版还包含 Firefox 和 WebKit。

1. 在画布添加「Playwright 浏览器」并双击节点。核对脚本入口后授权 `pw-exec`。**脚本可用当前账号读写文件、联网和启动程序，只运行可信脚本。**
2. 可点击「检查 chromium」验证离线页面，也可以直接运行。确认允许当前工作流自动调用这个入口，点击「填入离线示例」。如需读取网页，可在空脚本下展开「用网址生成读取步骤」，输入网址和可选的元素选择器。
3. 将开始、Playwright 和结束节点依次连接，保存并运行。节点输出中的 `result.title` 应为 `Flow OK`。

已安装的同名节点包优先。服务端、Agent 和旧版桌面仍可使用[独立安装包和示例工作流](custom-nodes/playwright/README.md)。

## 使用自定义节点

进入 **设置 → 自定义节点与服务**，顶部列出已启用的节点名称。选择「安装节点包」，选中包含 `custom-node.toml` 的文件夹，再审核权限。启用后可直接在画布使用。仅提供常驻服务的包可在下方选择并启动。

开发者在仓库根目录执行 `cargo flow-node new hello-flow` 和 `cargo flow-node build hello-flow`，即可获得示例工作流和当前平台的安装目录。详见[开发、部署与管理](docs/features/custom-node-services.md)。
