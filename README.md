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

桌面版自带 Node.js、Playwright 和 Chromium（含无头模式）。首次使用自动在本地校验并解压，无需联网或配置环境变量。Full 版还包含 Firefox 和 WebKit。

1. 在画布添加「Playwright 浏览器」并双击节点。核对脚本入口后授权 `pw-exec`。**脚本可用当前账号读写文件、联网和启动程序，只运行可信脚本。**
2. 可点击「检查 chromium」验证离线页面，也可以直接运行。确认允许当前工作流自动调用这个入口，点击「填入离线示例」。
3. 将开始、Playwright 和结束节点依次连接，保存并运行。节点输出中的 `result.title` 应为 `Flow OK`。

已安装的同名节点包优先。服务端、Agent 和旧版桌面仍可使用[独立安装包和示例工作流](custom-nodes/playwright/README.md)。

## 使用自定义节点

进入 **设置 → 自定义节点与服务**，顶部列出已启用的节点名称。选择「安装节点包」，选中包含 `custom-node.toml` 的文件夹，再审核权限。启用后可直接在画布使用。仅提供常驻服务的包可在下方选择并启动。

开发者在仓库根目录执行 `cargo flow-node new hello-flow` 和 `cargo flow-node build hello-flow`，即可获得示例工作流和当前平台的安装目录。详见[开发、部署与管理](docs/features/custom-node-services.md)。
