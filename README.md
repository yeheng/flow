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

退出应用后，定时任务和 Webhook 也会停止。需要全天运行时，参阅[单机服务部署](docs/OPS.md)。另有[多工作区部署](docs/KUBERNETES.md)和[源码开发说明](web/README.md)。

## 使用 Playwright 浏览器节点

1. 安装 Node.js 20 或更高版本。在同一版 Release 中下载匹配系统和芯片的 `Flow-Playwright-<版本>-<平台>.zip`，完整解压。在含 `setup.cjs` 的文件夹打开终端或 PowerShell，运行 `node setup.cjs`。首次使用会按需下载 Chromium。
2. 自检通过后，打开 **设置 → 自定义节点与服务 → 安装节点包**，选择输出的 `playwright` 子目录。核对来源和 Node 路径后授权 `pw-exec`。脚本拥有当前用户的系统访问权限，只运行可信脚本。
3. 在 **工作流 → 导入** 选择生成的 `chromium.workflow.json`。运行后应看到 `result.title` 为 `Flow OK`。

如果所用版本没有独立包，在源码仓库根目录运行 `node custom-nodes/playwright/build.cjs` 完成第 1 步，需要 Rust 和 npm。详见[其他浏览器、服务部署和排错](custom-nodes/playwright/README.md)。

## 使用自定义节点

进入 **设置 → 自定义节点与服务**，顶部列出已启用的节点名称。选择「安装节点包」，选中包含 `custom-node.toml` 的文件夹，再审核权限。启用后可直接在画布使用。仅提供常驻服务的包可在下方选择并启动。

开发者在仓库根目录执行 `cargo flow-node new hello-flow` 和 `cargo flow-node build hello-flow`，即可获得示例工作流和当前平台的安装目录。详见[开发、部署与管理](docs/features/custom-node-services.md)。
