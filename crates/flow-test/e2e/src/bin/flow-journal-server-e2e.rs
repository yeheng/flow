//! 兼容旧 CI 下载产物的服务入口。
//! 端到端用例通过 flow-test-support 启动产品二进制 flow-journal-server。

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    // 配置全部来自环境变量（harness 透传）：FLOW_JOURNAL_ADDR /
    // FLOW_JOURNAL_HTTP_ADDR / FLOW_JOURNAL_DATA_DIR / FLOW_JOURNAL_TOKEN /
    // 执行模式族 / FLOW_SCHEDULER。
    let loaded = flow_config::Config::load(None)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(flow_rpc::serve_journal_product(loaded.config, loaded.path))
}
