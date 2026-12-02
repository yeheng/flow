# 常驻 Echo 服务示例

先构建服务进程，再组装一份可安装的包。下列命令从仓库根目录运行：

```sh
cargo build --offline -p flow-custom-node-sdk --example resident_echo
package_dir=$(mktemp -d)
cp -R examples/resident-echo/. "$package_dir/"
mkdir "$package_dir/bin"
cp target/debug/examples/resident_echo "$package_dir/bin/"
flow-cli journal custom-nodes install --source "$package_dir"
```

在「设置 → 自定义节点与服务 → 常驻服务」启动 `resident-echo`，打开服务界面发送消息。
关闭界面后服务继续运行。停止服务会回收进程并撤销页面地址。

示例提供 `echo` 方法。测试环境另外开放 `relay` 和 `host` 验证宿主路由及节点绑定。
[常驻服务协议与权限](../../docs/features/custom-node-services.md)
