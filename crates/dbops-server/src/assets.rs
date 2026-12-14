//! 内嵌前端资源（rust-embed）：单文件 index.html，零构建链路。
use rust_embed::{Embed, RustEmbed};

#[derive(Embed)]
#[folder = "assets/"]
pub struct Assets;
