//! 谁能调用这个工作区：管理令牌，或配置文件里的 `[[api_keys]]`（09 §9）。
//!
//! RPC、订阅和下载共用这一份判断，增删一个成员只有一个生效点。

use std::sync::Arc;

use flow_dto::permission::Principal;
use jsonrpsee::types::ErrorObjectOwned;

use crate::{journal_triggers::equal, journal_v2::PERMISSION_ERROR, AppState};

/// 鉴权通过的调用者。
pub struct Caller {
    pub principal: Principal,
    /// 是否允许改变工作流权限块（LocalAdmin 或 admin-scope API key；09 §9）。
    pub permission_admin: bool,
    /// 出示的令牌的 SHA-256。订阅存续期间要反复核对，留摘要就不用留明文。
    pub credential: String,
}

pub struct Access {
    /// 管理令牌的 SHA-256。
    admin: String,
    /// API key 取自它的配置副本；没有产品装配就没有 API key。
    product: Option<Arc<AppState>>,
}

impl Access {
    /// # Errors
    /// 管理令牌不足 32 字节，或配置里有不合法的 API key：服务起不来，好过带着弱凭据开放。
    pub fn new(token: &str, product: Option<Arc<AppState>>) -> Result<Self, String> {
        if token.len() < 32 {
            return Err("FLOW_JOURNAL_TOKEN must contain at least 32 bytes".into());
        }
        let access = Self {
            admin: digest(token),
            product,
        };
        if let Some(config) = access.config() {
            for key in &config.current().api_keys {
                key.validate()?;
            }
        }
        Ok(access)
    }

    fn config(&self) -> Option<&crate::ConfigState> {
        self.product.as_ref()?.config.as_ref()
    }

    /// 核对令牌摘要，并裁决它够不够 `scope` 这一级（管理令牌恒通过）。
    ///
    /// # Errors
    /// 认不出来返回 `-32001`；认得但级别不够或已过期，返回 `-32020`。
    pub fn authorize(&self, credential: &str, scope: &str) -> Result<Caller, ErrorObjectOwned> {
        let caller = |principal, permission_admin| Caller {
            principal,
            permission_admin,
            credential: credential.to_owned(),
        };
        if equal(credential, &self.admin) {
            return Ok(caller(Principal::LocalAdmin, true));
        }
        let config = self.config().map(|config| config.current());
        let key = config.as_ref().and_then(|config| {
            let mut keys = config.api_keys.iter();
            keys.find(|key| equal(credential, &key.token_hash))
        });
        let Some(key) = key else {
            return Err(ErrorObjectOwned::owned(-32001, "unauthorized", None::<()>));
        };
        let now = chrono::Utc::now();
        if !key.has_scope(scope, now) {
            return Err(ErrorObjectOwned::owned(
                PERMISSION_ERROR,
                format!("api key {} lacks '{scope}' scope", key.id),
                None::<()>,
            ));
        }
        let principal = Principal::ApiKey { id: key.id.clone() };
        Ok(caller(principal, key.has_scope("admin", now)))
    }
}

/// 令牌的比对形态，与 `[[api_keys]].token_hash` 同一口径。
pub fn digest(token: &str) -> String {
    flow_facts::codec::digest(token.as_bytes())
}

/// 方法要求的最低 scope：读面 read；审批 write 级（Once）+ approve；其余写 write；
/// 权限管理（grant/keys）admin。配置能指定执行器程序，改配置等于能在本机跑任意程序，
/// 因此同属 admin。
pub fn required_scope(method: &str) -> &'static str {
    match method {
        "run.approve" | "run.deny" => "approve",
        "node.debug"
        | "node.debug_cancel"
        | "run.regress_draft"
        | "config.update"
        | "permissions.grant"
        | "custom_nodes.set_enabled"
        | "custom_nodes.install"
        | "custom_nodes.uninstall"
        | "custom_nodes.deployment" => "admin",
        m if m.starts_with("agents.") => "admin",
        "run.subscribe" => "read",
        m if flow_rpc_contract::is_read_method(m) => "read",
        _ => "write",
    }
}
