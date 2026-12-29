# 在 Flow 中运行 Playwright

## 桌面版

桌面版随应用安装 Playwright 节点和 Node.js。请先把应用放在固定位置，Windows 便携版保留整个目录。打开 **设置 → 自定义节点与服务**，确认 Playwright 显示「随应用安装」。已安装的同名目录包优先，升级不会替换它。要切换到内置版，先备份并卸载目录包，再核对现有工作流的执行权限。

1. 双击画布上的 Playwright 节点。核对入口和内容哈希，确认授权当前节点包执行脚本。**脚本可用当前账号读写文件、联网和启动程序，权限审核不会隔离脚本。**
2. 默认使用内置 Chromium，支持有头和无头模式。Full 版还可以选择 Firefox 或 WebKit。可点击「检查 chromium」自检，运行工作流无需先做自检。
3. 点击「允许此工作流自动调用上述脚本入口」添加精确的执行权限。手动审批、节点限制和计划模式仍按原配置生效。脚本为空时可点击「填入离线示例」。连接开始和结束节点，保存并运行，检查 `result.title` 是否为 `Flow OK`。

桌面内置节点首次使用时将随包归档校验并展开到 `~/.flow/browsers/<内容摘要>`，不使用系统 Node、外部 Playwright 缓存或下载源。请预留解压空间。缓存损坏时退出 Flow，移除错误中提示的摘要目录，再运行即可离线恢复。退出所有版本后也可以删除旧版摘要目录。Linux 仍需系统动态库，有头模式需要图形桌面。应用升级或移动后，若节点内容或解释器路径发生变化，需要重新审核并核对工作流权限。Linux AppImage 挂载路径可能变化，长期使用建议安装到固定路径的 deb 包。

### 桌面构建与验证

使用与目标系统和 CPU 一致的构建机，在 `web` 目录执行 `npm ci` 和 `npm run build:desktop`。默认 `standard` 同时包含 Chromium 和 Headless Shell。构建前设置 `FLOW_BROWSER_PROFILE=full` 可加入 Firefox、WebKit。标签发布读取同名仓库变量，手动 Release 可选 `browser_profile` 和 `verify_only`。每次构建选择一种规格。

构建机需要访问 Node.js、npm 和 Playwright 下载源。浏览器缓存按 target、规格和锁文件隔离。归档保留浏览器目录结构、许可文件和内部链接，依赖系统 tar（Windows 使用 System32 中的 tar.exe）。摘要清单位于受节点授权哈希覆盖的 runtime 目录。每次启动校验解压内容，首次解压还会校验归档。绝对路径的 `FLOW_HOME` 可覆盖默认的 `~/.flow`。独立安装包仍采用下文的安装方式。

## 独立安装包（服务端、Agent 和旧版桌面）

1. 在执行工作流的电脑上安装 Node.js 20 或更高版本。下载与 Flow 同版本、对应系统的 `Flow-Playwright-<版本>-<平台>.zip`。Mac Apple 芯片选 `macos-aarch64`，Intel 选 `macos-x86_64`，Windows x64 选 `windows-x86_64`，Linux x64 选 `linux-x86_64`。
2. 完整解压到可写目录，在含 `setup.cjs` 的目录打开终端或 PowerShell，运行 `node setup.cjs`。脚本会检查本机浏览器，必要时下载 Chromium，并用节点程序打开离线页面。包内已有锁定版本的 Playwright，无需另装 npm 依赖。
3. 在 **设置 → 自定义节点与服务 → 安装节点包** 选择打印的 `playwright` 子目录。确认路径、来源和权限后授权 `pw-exec`。示例不需要勾选可选能力。
4. 在 **工作流 → 导入** 选择与 `setup.cjs` 同级的 `chromium.workflow.json`，运行后检查节点 `pw` 的 `result.title`，预期为 `Flow OK`。复制示例并修改脚本即可开始使用。

**只安装可信包和运行可信脚本。** 安装脚本会启动包内程序。节点中的 JavaScript 以执行账号身份运行，可读写文件、联网和启动进程。权限审核无法隔离脚本中的系统操作。

### 其他浏览器和重复安装

在解压目录运行 `node setup.cjs firefox` 或 `node setup.cjs webkit`，分别生成 `firefox.workflow.json` 和 `webkit.workflow.json`。同一个节点支持三种浏览器。使用同一 Node 路径时，补装浏览器无需替换节点包。再次准备会保留已编辑的示例和已存在的清单。请勿在 Flow 管理的安装目录里执行 npm 安装或手动改文件。

### 从源码准备

需要 Rust、Node.js 20+ 和 npm。在 Flow 仓库根目录运行以下命令，macOS、Windows PowerShell 和 Linux 用法相同。

```sh
node custom-nodes/playwright/build.cjs
```

这条命令只编译 Playwright 节点，将锁定的依赖装入新的 `dist/Flow-Playwright-*/` 目录并执行准备和自检。通过后直接继续第 3 步。下载中断时可在打印的目录里重试 `node setup.cjs`。可用 `cargo flow-node check "<生成的 playwright 目录>"` 另行验证受管安装约束。

### 服务和远程 Agent

- 用实际执行账号运行准备命令。Web 安装页需要主控可读的包目录。也可在已配置连接的 CLI 执行以下命令，先核对安装回执中的 `content_hash`，用它替换 `HASH`。

```sh
flow-cli journal custom-nodes install --source "/srv/staging/playwright"
flow-cli journal custom-nodes grant playwright --hash HASH --capability pw-exec
flow-cli workflow import chromium.workflow.json
flow-cli run start "Playwright 示例 · chromium"
```

- 默认使用当前账号的浏览器缓存。自定义缓存时，把 `PLAYWRIGHT_BROWSERS_PATH` 设为包目录以外的绝对路径，准备命令和服务或 Agent 进程采用同一设置。更改服务环境后重启服务。
- 每台执行机都要有对应的 Node 和浏览器。共享同一份节点包的执行机需要兼容的系统架构、相同的 Node 绝对路径和相同的包内容。将生成的目录交给主控安装或发布。
- Linux 缺系统库时，在支持的发行版上由管理员审核并运行 `node playwright/runtime/node_modules/playwright/cli.js install-deps chromium`，再用执行账号重试。没有桌面的服务保留默认无头模式。
- 仅检查环境时，在解压目录运行 `./playwright/bin/flow-playwright-node --check chromium`，PowerShell 用 `.\playwright\bin\flow-playwright-node.exe --check chromium`。此命令不会下载浏览器。无网部署需预先准备对应平台和版本的缓存。

## 排错

| 现象 | 处理 |
| --- | --- |
| 找不到 node 或 Node 路径变了 | 确认 `node -v`，重新打开终端。路径变更后在新目录解压准备，替换节点包、重新审核，并同步更新旧工作流中的 executable |
| 终端能运行，服务提示找不到浏览器 | 检查服务账号、缓存目录与访问权限。以执行账号运行 `node setup.cjs chromium` |
| 下载超时 | 在准备命令的环境里设置可用的 HTTPS_PROXY 或可信的 PLAYWRIGHT_DOWNLOAD_HOST，再重试 |
| 找不到清单、入口或拒绝执行 | 确认已完整解压、使用正确平台包、自检通过并选中含 custom-node.toml 的子目录。核对系统执行权限 |
| 浏览器有头模式失败 | 需要图形桌面和完整浏览器。仅有无头壳时在解压目录运行 `node playwright/runtime/node_modules/playwright/cli.js install chromium` |

## 节点参数

| 参数 | 类型 | 必填 | 缺省 | 说明 |
| --- | --- | --- | --- | --- |
| `script` | code(js) | 是 | — | JS 函数体，见下方契约 |
| `browser` | enum | 否 | `chromium` | `chromium` / `firefox` / `webkit` |
| `headless` | boolean | 否 | `true` | 有头模式需要完整浏览器 |
| `timeout_ms` | number | 否 | `60000` | 1000..600000；宿主与节点均会限制执行时长 |

### 脚本契约

脚本是一段**带 `return` 的 JS 函数体**（async），拿到四个全局：

- `page` / `context` / `browser`：Playwright 的 `Page` / `BrowserContext` / `Browser`
- `console`：被捕获进 logs（`log/info/warn/error/debug`），页面 `console.*` 与未捕获异常同样进 logs

```js
// 脚本示例：打开页面取标题与正文首段
await page.goto('https://example.com');
return {
  title: await page.title(),
  first: await (await page.locator('p').first().textContent()),
};
```

返回值必须是可 JSON 序列化的（`undefined` → `null`，BigInt → 字符串）；
循环引用报错不静默丢数据。独立包的工作目录是节点包根目录，桌面内置版使用应用资源目录。写文件请指定有权限的绝对路径。

### 输出（下游引用）

节点输出形如：

```jsonc
nodes.pw = {
  "status": "success",          // 或 "failed"（failed 时节点失败，阻断下游）
  "browser": "chromium",
  "headless": true,
  "duration_ms": 1823,
  "logs": [{"level": "log", "text": "..."}],   // 最多 200 条，超限截断
  "result": { "title": "Example Domain" }      // 脚本 return 值
}
```

下游 script 节点直接 `nodes.pw.result.title`。

## 工作流权限

新建工作流时，复制生成示例中的 `definition.permissions`。需要执行模式、`action = "exec"`、与节点包清单完全相同的 Node 绝对路径和 `argv_exact = ["runtime/wrapper.js"]`。Windows 使用 `C:/Program Files/nodejs/node.exe` 这样的正斜杠路径。旧版脚本直接部署的包仍从 PATH 查找 node。

## 已知约束（读一遍再写脚本）

1. **模板展开**　Flow 会先展开脚本里的 `${...}`，包括 JS 模板字面量。不要把不可信输入直接插入脚本。需要字面量时可用 `'$' + '{x}'` 拼接。
2. **输出**　节点输出上限为 8 MiB。优先截日志，结果本身超限会报 `-32021`。
3. **超时**　节点在 Unix 尝试终止进程组，Windows 只终止 Node，浏览器子进程可能残留。宿主也可能先超时。macOS 的 Firefox 使用独立临时目录，强制终止时可能来不及清理。
4. **日志**　用 `console.log` 记录调试信息。直接调用 `process.stdout.write` 会干扰节点读取结果。

## 契约速查（错误码）

| code | 场景 |
| --- | --- |
| `-32020` | 脚本失败 / 浏览器崩溃 / wrapper 未回信封且非退出码 3（不确定类） |
| `-32021` | 输出超过 8 MiB 捕获上限 |
| `-32022` | 参数畸形（spawn 前拦截；正常由发布期 manifest 表单先拦，运行期不可达） |
| `-32023` | 节点侧超时 |
| `-32024` | 环境缺失（确定类，直接失败）：Node 无法启动、runtime 缺失或浏览器启动失败 |

脚本失败时节点按 Uncertain 收口（副作用状态未知，run 挂起等裁决）；
错误详情（自定义节点包名 + 脚本错误 + 堆栈 + 捕获的 console）会透传进 run
错误与执行器日志，排障直接看 run 详情。
